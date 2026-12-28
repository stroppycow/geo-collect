"""Local HTTP application for human arbitration of contour candidates."""

from __future__ import annotations

import getpass
import gzip
import json
import logging
from datetime import datetime
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from threading import Lock
from typing import Any
from urllib.parse import parse_qs, unquote, urlparse

from ..contours.model import DEFAULT_RULES_VERSION, normalise_decision
from ..utils.duckdb import init_duckdb_connection
from .categories import (
    CATEGORY_DEFINITIONS,
    CATEGORY_IDS,
    ensure_item_category,
)
from .data import (
    load_candidate_details,
    load_candidate_ids_for_entity,
    prepare_annotation_data,
)
from .graph import build_component_payload
from .sidecar import merge_decisions, read_payload, update_sidecar

logger = logging.getLogger(__name__)
STATIC_DIR = Path(__file__).resolve().parent / "static"
MAX_ENTITY_CANDIDATES = 25

# The legacy listing is intentionally compact.  Case and component endpoints
# fetch complete geometries only for the entities selected by the reviewer.
CLIENT_ITEM_FIELDS = (
    "item_id",
    "entity_uri",
    "cog_row_hash",
    "candidate_id",
    "candidate_hash",
    "stale_binding",
    "conflicting_hashes",
    "reasons",
    "proposals",
    "entity",
    "entity_type",
    "category",
    "category_label",
    "historical",
    "location_typology",
    "alertes",
    "can_accept",
    "period_compatible",
    "decision",
    "note",
    "decided_at",
    "reviewer",
)
CLIENT_CANDIDATE_FIELDS = (
    "source",
    "source_id",
    "source_period",
    "source_start_date",
    "source_end_date",
    "area_km2",
    "geometry_type",
    "crs",
    "status",
    "approximation",
    "derivation",
    "match_method",
    "geometry_hash",
    "geometry_present",
    "geometry_valid",
    "source_snapshot",
    "source_hash",
)
CASE_CANDIDATE_FIELDS = (
    "candidate_id",
    "entity_key",
    "entity_uri",
    "cog_row_hash",
    "candidate_hash",
    "review_reason",
)


def _client_candidate(
    candidate: dict[str, Any], *, include_geometry: bool = False
) -> dict[str, Any]:
    fields = CLIENT_CANDIDATE_FIELDS + CASE_CANDIDATE_FIELDS if include_geometry else CLIENT_CANDIDATE_FIELDS
    result = {field: candidate.get(field) for field in fields}
    if include_geometry:
        result["geometry"] = candidate.get("geometry")
        result["geometry_loaded"] = candidate.get("geometry_loaded") is True
        result["geometry_simplified"] = candidate.get("geometry_simplified") is True
    return result


def _client_item(item: dict[str, Any]) -> dict[str, Any]:
    result = {field: item.get(field) for field in CLIENT_ITEM_FIELDS}
    entity = result.get("entity")
    if isinstance(entity, dict):
        result["entity_type"] = result.get("entity_type") or entity.get("entity_type")
        result["entity"] = {
            key: value for key, value in entity.items() if key != "entity_type"
        }
    result["proposals"] = [
        {key: value for key, value in proposal.items() if key != "graph_path"}
        for proposal in item.get("proposals", [])
    ]
    candidate = item.get("candidate")
    result["candidate"] = (
        None if candidate is None else _client_candidate(candidate)
    )
    if result["candidate"] is not None:
        result["candidate"]["geometry_loaded"] = False
    return result


def _case_item(item: dict[str, Any]) -> dict[str, Any]:
    result = _client_item(item)
    result["entity_key"] = item.get("entity_key")
    result["review_keys"] = item.get("review_keys") or []
    candidate = item.get("candidate")
    if candidate is not None:
        result["candidate"] = _client_candidate(candidate, include_geometry=True)
    return result


class AnnotationApplication:
    """Application state shared by the HTTP handler threads."""

    def __init__(
        self,
        data: dict[str, Any],
        *,
        review_file: str | Path,
        rules_version: str = DEFAULT_RULES_VERSION,
        reviewer: str | None = None,
    ) -> None:
        self.data = data
        self.review_file = Path(review_file)
        self.rules_version = rules_version
        self.reviewer = reviewer or _default_reviewer()
        for item in data["items"]:
            ensure_item_category(item)
        self.items = {item["item_id"]: item for item in data["items"]}
        self._items_by_candidate_id = {
            item["candidate_id"]: item
            for item in data["items"]
            if item.get("candidate_id")
        }
        self._review_items_by_entity: dict[str, list[str]] = {}
        for item in data["items"]:
            entity_key = item.get("entity_key")
            if entity_key:
                self._review_items_by_entity.setdefault(entity_key, []).append(
                    item["item_id"]
                )
        for item_ids in self._review_items_by_entity.values():
            item_ids.sort()
        self._merged_cache: list[dict[str, Any]] | None = None
        self._merged_signature: tuple[int, int] | None = None
        self._geometry_cache: dict[str, dict[str, Any]] = {}
        self.lock = Lock()

    def _sidecar_signature(self) -> tuple[int, int]:
        try:
            stat = self.review_file.stat()
        except FileNotFoundError:
            return (0, 0)
        return (stat.st_mtime_ns, stat.st_size)

    def _merged_items(self) -> list[dict[str, Any]]:
        """Return merged decisions; caller must hold ``self.lock``."""

        signature = self._sidecar_signature()
        if self._merged_cache is None or signature != self._merged_signature:
            payload = read_payload(self.review_file, rules_version=self.rules_version)
            self._merged_cache = merge_decisions(
                self.data["items"], payload, rules_version=self.rules_version
            )
            self._merged_signature = signature
        return self._merged_cache

    def _counts(self, items: list[dict[str, Any]]) -> dict[str, Any]:
        counts = dict(self.data.get("counts", {}))
        counts["accepted"] = sum(item.get("decision") == "accept" for item in items)
        counts["rejected"] = sum(item.get("decision") == "reject" for item in items)
        counts["undecided"] = sum(item.get("decision") is None for item in items)
        return counts

    def _category_summaries(self, items: list[dict[str, Any]]) -> list[dict[str, Any]]:
        grouped: dict[str, list[dict[str, Any]]] = {key: [] for key, _ in CATEGORY_DEFINITIONS}
        for item in items:
            grouped.setdefault(item.get("category") or "autres", []).append(item)
        summaries = []
        for category, label in CATEGORY_DEFINITIONS:
            subset = grouped.get(category, [])
            summaries.append(
                {
                    "id": category,
                    "label": label,
                    "items": len(subset),
                    "entities": len(
                        {
                            item.get("entity_key") or item.get("entity_uri")
                            for item in subset
                            if item.get("entity_key") or item.get("entity_uri")
                        }
                    ),
                    "candidates": len(
                        {
                            item.get("candidate_id")
                            for item in subset
                            if item.get("candidate_id")
                        }
                    ),
                    "undecided": sum(item.get("decision") is None for item in subset),
                    "accepted": sum(item.get("decision") == "accept" for item in subset),
                    "rejected": sum(item.get("decision") == "reject" for item in subset),
                    "historical": sum(bool(item.get("historical")) for item in subset),
                    "with_geometry": sum(
                        bool((item.get("candidate") or {}).get("geometry_present"))
                        for item in subset
                    ),
                }
            )
        return summaries

    def entities(self) -> dict[str, Any]:
        """Legacy all-items endpoint, retained for API compatibility."""

        with self.lock:
            items = self._merged_items()
            return {
                "items": [_client_item(item) for item in items],
                "counts": self._counts(items),
                "categories": self._category_summaries(items),
                "rules_version": self.rules_version,
            }

    def categories(self) -> dict[str, Any]:
        """Return clickable navigation volumes using live sidecar decisions."""

        with self.lock:
            items = self._merged_items()
            return {
                "categories": self._category_summaries(items),
                "counts": self._counts(items),
                "rules_version": self.rules_version,
            }

    @staticmethod
    def _filter_items(
        items: list[dict[str, Any]],
        *,
        status: str = "all",
        source: str = "all",
        category: str = "all",
        query: str = "",
    ) -> list[dict[str, Any]]:
        if status not in {"all", "undecided", "accept", "reject", "alerts", "invalid"}:
            raise ValueError(f"Statut de filtre inconnu : {status}")
        if category != "all" and category not in CATEGORY_IDS:
            raise ValueError(f"Catégorie de filtre inconnue : {category}")
        normalized_query = query.strip().casefold()
        result = []
        for item in items:
            candidate = item.get("candidate") or {}
            entity = item.get("entity") or {}
            if status == "accept" and item.get("decision") != "accept":
                continue
            if status == "reject" and item.get("decision") != "reject":
                continue
            if status == "undecided" and item.get("decision") is not None:
                continue
            if status == "alerts" and not (item.get("alertes") or []):
                continue
            if status == "invalid" and item.get("can_accept"):
                continue
            if source != "all" and candidate.get("source") != source:
                continue
            if category != "all" and item.get("category") != category:
                continue
            if normalized_query:
                haystack = " ".join(
                    _text(value)
                    for value in (
                        entity.get("label"),
                        entity.get("insee_code"),
                        entity.get("iso3"),
                        item.get("entity_key"),
                        item.get("entity_uri"),
                        item.get("candidate_id"),
                        candidate.get("source"),
                        candidate.get("source_id"),
                        *(item.get("reasons") or []),
                        *(item.get("alertes") or []),
                        item.get("note"),
                    )
                ).casefold()
                if normalized_query not in haystack:
                    continue
            result.append(item)
        return result

    def _candidate_path(self) -> Path | None:
        value = self.data.get("candidate_file") or self.data.get("counts", {}).get(
            "candidate_file"
        )
        return Path(value) if value else None

    def _load_details(self, candidate_ids: list[str]) -> None:
        """Load and cache complete candidate details under the application lock."""

        missing = list(dict.fromkeys(candidate_ids))
        missing = [candidate_id for candidate_id in missing if candidate_id not in self._geometry_cache]
        if not missing:
            return
        candidate_path = self._candidate_path()
        if candidate_path is None or not candidate_path.is_file():
            # Small manually constructed datasets and old callers may not have
            # a Parquet path.  Reuse their in-memory geometry instead of failing.
            for candidate_id in missing:
                item = self._items_by_candidate_id.get(candidate_id)
                if item is not None and item.get("candidate") is not None:
                    detail = dict(item["candidate"])
                    detail["geometry_loaded"] = True
                    self._geometry_cache[candidate_id] = detail
            return

        connection = init_duckdb_connection(allow_extension_install=False)
        connection.execute("SET geometry_always_xy = true")
        try:
            details = load_candidate_details(connection, candidate_path, missing)
        finally:
            connection.close()
        self._geometry_cache.update(details)
        for item in self.data["items"]:
            candidate_id = item.get("candidate_id")
            if candidate_id in details:
                item["candidate"] = details[candidate_id]
        # A missing row is cached as unavailable too, avoiding a query on every
        # navigation request while retaining the original binding metadata.
        for candidate_id in missing:
            if candidate_id not in self._geometry_cache:
                item = self._items_by_candidate_id.get(candidate_id)
                if item is not None and item.get("candidate") is not None:
                    detail = dict(item["candidate"])
                    detail["geometry_loaded"] = True
                    self._geometry_cache[candidate_id] = detail

    def _ensure_item_geometry(self, item: dict[str, Any]) -> None:
        candidate = item.get("candidate")
        if not candidate or not item.get("candidate_id"):
            return
        candidate_id = item["candidate_id"]
        if (
            candidate.get("geometry_loaded") is True
            and candidate.get("geometry_simplified") is not True
        ) or candidate.get("geometry") is not None and candidate.get("geometry_simplified") is not True:
            candidate["geometry_loaded"] = True
            self._geometry_cache[candidate_id] = candidate
            return
        if candidate.get("geometry_present") is False or candidate.get("geometry_valid") is False:
            detail = dict(candidate)
            detail["geometry"] = None
            detail["geometry_loaded"] = True
            detail["geometry_simplified"] = False
            detail["area_km2"] = None
            self._geometry_cache[candidate_id] = detail
            item["candidate"] = detail
            return
        self._load_details([candidate_id])
        detail = self._geometry_cache.get(candidate_id)
        if detail is not None:
            item["candidate"] = detail

    def case(
        self,
        item_id: str | None = None,
        *,
        status: str = "all",
        source: str = "all",
        category: str = "all",
        query: str = "",
    ) -> dict[str, Any]:
        """Return exactly one case and its lightweight navigation context."""

        with self.lock:
            items = self._merged_items()
            filtered = self._filter_items(
                items, status=status, source=source, category=category, query=query
            )
            selected: dict[str, Any] | None = None
            navigation_items = filtered
            outside_filters = False
            if item_id is not None:
                selected = next(
                    (item for item in items if item["item_id"] == item_id), None
                )
                if selected is None:
                    raise KeyError(item_id)
                outside_filters = selected["item_id"] not in {
                    item["item_id"] for item in filtered
                }
            elif filtered:
                selected = filtered[0]

            if selected is not None:
                self._ensure_item_geometry(selected)
                if outside_filters:
                    # A direct link can open a case outside the active filters,
                    # but it must not silently replace those filters with the
                    # whole queue.  Keep the matching count and disable
                    # previous/next until the reviewer changes the filters.
                    navigation = {
                        "previous_id": None,
                        "next_id": None,
                        "position": 0,
                        "total": len(filtered),
                        "outside_filters": True,
                    }
                else:
                    index = next(
                        index
                        for index, item in enumerate(navigation_items)
                        if item["item_id"] == selected["item_id"]
                    )
                    navigation = {
                        "previous_id": navigation_items[index - 1]["item_id"] if index > 0 else None,
                        "next_id": navigation_items[index + 1]["item_id"] if index + 1 < len(navigation_items) else None,
                        "position": index + 1,
                        "total": len(navigation_items),
                        "outside_filters": False,
                    }
            else:
                navigation = {
                    "previous_id": None,
                    "next_id": None,
                    "position": 0,
                    "total": 0,
                    "outside_filters": False,
                }
            counts = self._counts(items)
            counts["matching"] = len(filtered)
            sources: set[str] = set()
            for item in items:
                candidate_source = (item.get("candidate") or {}).get("source")
                if candidate_source:
                    sources.add(_text(candidate_source))
            return {
                "item": _case_item(selected) if selected is not None else None,
                "navigation": navigation,
                "counts": counts,
                "sources": sorted(sources),
                "categories": self._category_summaries(items),
                "filters": {
                    "status": status,
                    "source": source,
                    "category": category,
                    "query": query,
                },
                "rules_version": self.rules_version,
            }

    def component(self, item_id: str, *, mode: str = "qualified") -> dict[str, Any]:
        with self.lock:
            item = self.items.get(item_id)
            if item is None:
                raise KeyError(item_id)
            return build_component_payload(
                self.data.get("graph") or {},
                mode=mode,
                entity_key=item.get("entity_key") or "",
                review_items_by_entity=self._review_items_by_entity,
            )

    def geometry(self, item_id: str) -> dict[str, Any]:
        with self.lock:
            item = self.items.get(item_id)
            if item is None:
                raise KeyError(item_id)
            self._ensure_item_geometry(item)
            candidate = item.get("candidate")
            geometry = candidate.get("geometry") if candidate else None
        return {"item_id": item_id, "geometry": geometry}

    def entity_geometries(self, entity_key: str) -> dict[str, Any]:
        """Return full GeoJSON for the candidates of one graph node."""

        with self.lock:
            candidate_path = self._candidate_path()
            if candidate_path is not None and candidate_path.is_file():
                connection = init_duckdb_connection(allow_extension_install=False)
                try:
                    candidate_ids = load_candidate_ids_for_entity(
                        connection, candidate_path, entity_key
                    )
                finally:
                    connection.close()
            else:
                candidate_ids = sorted(
                    item["candidate_id"]
                    for item in self.data["items"]
                    if item.get("entity_key") == entity_key and item.get("candidate_id")
                )
            total = len(candidate_ids)
            candidate_ids = candidate_ids[:MAX_ENTITY_CANDIDATES]
            self._load_details(candidate_ids)
            candidates = [
                self._geometry_cache[candidate_id]
                for candidate_id in candidate_ids
                if candidate_id in self._geometry_cache
            ]
            return {
                "entity_key": entity_key,
                "candidates": [
                    _client_candidate(candidate, include_geometry=True)
                    for candidate in candidates
                ],
                "total_candidates": total,
                "returned_candidates": len(candidates),
                "truncated": total > len(candidate_ids),
                "geometry_simplified": False,
            }

    def decide(
        self,
        item_id: str,
        *,
        decision: str | None,
        note: str = "",
    ) -> dict[str, Any]:
        with self.lock:
            item = self.items.get(item_id)
            if item is None:
                raise KeyError(item_id)
            clear = decision is None or (
                isinstance(decision, str) and decision.strip().lower() in {"", "null"}
            )
            normalised = None
            if not clear:
                normalised = normalise_decision({"decision": decision})
                if normalised is None:
                    raise ValueError(f"Décision inconnue : {decision!r}")
                if normalised == "accept" and not item.get("can_accept"):
                    raise ValueError(
                        "Acceptation impossible : géométrie invalide/absente, "
                        "proposition incomplète, provenance incomplete ou liaison obsolète."
                    )
            update_sidecar(
                self.review_file,
                item,
                decision=normalised if not clear else None,
                note=note,
                reviewer=self.reviewer,
                rules_version=self.rules_version,
            )
            self._merged_cache = None
            self._merged_signature = None
        return {"ok": True, "item_id": item_id, "decision": normalised}


def _default_reviewer() -> str:
    try:
        return getpass.getuser() or "annotation-cli"
    except (OSError, KeyError):
        return "annotation-cli"


def _text(value: Any) -> str:
    return "" if value is None else str(value)


class AnnotationHTTPServer(ThreadingHTTPServer):
    daemon_threads = True
    allow_reuse_address = True

    def __init__(self, address: tuple[str, int], application: AnnotationApplication) -> None:
        self.application = application
        super().__init__(address, AnnotationRequestHandler)


class AnnotationRequestHandler(BaseHTTPRequestHandler):
    server_version = "ContourAnnotation/1.0"

    @property
    def application(self) -> AnnotationApplication:
        return self.server.application  # type: ignore[attr-defined]

    @staticmethod
    def _route(path: str) -> str:
        """Normalize direct and SSP-style prefixed routes."""

        parts = path.split("/")
        if len(parts) >= 3 and parts[1] == "proxy" and parts[2].isdigit():
            path = "/" + "/".join(parts[3:])
        if len(path) > 1:
            path = path.rstrip("/")
        return path or "/"

    @staticmethod
    def _query_value(query: dict[str, list[str]], name: str, default: str = "") -> str:
        return query.get(name, [default])[0]

    def log_message(self, format: str, *args: Any) -> None:
        logger.info("annotation HTTP %s - %s", self.client_address[0], format % args)

    def _send_bytes(self, code: int, body: bytes, content_type: str) -> None:
        compress = len(body) > 1024 and "gzip" in self.headers.get("Accept-Encoding", "").lower()
        if compress:
            body = gzip.compress(body)
        self.send_response(code)
        self.send_header("Content-Type", content_type)
        if compress:
            self.send_header("Content-Encoding", "gzip")
            self.send_header("Vary", "Accept-Encoding")
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.write(body)

    def _send_json(self, code: int, payload: Any) -> None:
        body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
        self._send_bytes(code, body, "application/json; charset=utf-8")

    def _send_error(self, code: int, message: str) -> None:
        self._send_json(code, {"error": message})

    def _send_file(self, relative: str) -> None:
        root = STATIC_DIR.resolve()
        try:
            path = (root / relative).resolve()
            path.relative_to(root)
        except (ValueError, OSError):
            self._send_error(404, "fichier inconnu")
            return
        if not path.is_file():
            self._send_error(404, "fichier inconnu")
            return
        content_types = {
            ".html": "text/html; charset=utf-8",
            ".js": "application/javascript; charset=utf-8",
            ".css": "text/css; charset=utf-8",
            ".json": "application/json; charset=utf-8",
            ".geojson": "application/geo+json; charset=utf-8",
            ".svg": "image/svg+xml",
            ".png": "image/png",
        }
        self._send_bytes(
            200,
            path.read_bytes(),
            content_types.get(path.suffix, "application/octet-stream"),
        )

    def _payload(self) -> dict[str, Any]:
        try:
            length = int(self.headers.get("Content-Length") or 0)
        except ValueError as error:
            raise ValueError("Content-Length invalide") from error
        if length <= 0 or length > 1_000_000:
            raise ValueError("Corps JSON absent ou trop volumineux")
        raw = self.rfile.read(length)
        try:
            payload = json.loads(raw)
        except json.JSONDecodeError as error:
            raise ValueError("Corps JSON invalide") from error
        if not isinstance(payload, dict):
            raise TypeError("Le corps JSON doit être un objet")
        return payload

    def do_GET(self) -> None:
        try:
            parsed = urlparse(self.path)
            raw_path = parsed.path
            proxy_parts = raw_path.split("/")
            if (
                len(proxy_parts) == 3
                and proxy_parts[1] == "proxy"
                and proxy_parts[2].isdigit()
            ):
                self.send_response(302)
                self.send_header("Location", raw_path + "/")
                self.send_header("Content-Length", "0")
                self.end_headers()
                return
            path = self._route(raw_path)
            query = parse_qs(parsed.query)
            if path == "/":
                self._send_file("index.html")
            elif path == "/ping":
                self._send_bytes(
                    200,
                    f"pong — {datetime.now().isoformat(timespec='seconds')}".encode(),
                    "text/plain; charset=utf-8",
                )
            elif path.startswith("/static/"):
                self._send_file(path[len("/static/") :])
            elif path == "/api/case/next":
                self._send_json(
                    200,
                    self.application.case(
                        status=self._query_value(query, "status", "all"),
                        source=self._query_value(query, "source", "all"),
                        category=self._query_value(query, "category", "all"),
                        query=self._query_value(query, "q"),
                    ),
                )
            elif path.startswith("/api/case/"):
                item_id = unquote(path[len("/api/case/") :])
                self._send_json(
                    200,
                    self.application.case(
                        item_id,
                        status=self._query_value(query, "status", "all"),
                        source=self._query_value(query, "source", "all"),
                        category=self._query_value(query, "category", "all"),
                        query=self._query_value(query, "q"),
                    ),
                )
            elif path.startswith("/api/cases/") and path.endswith("/component"):
                item_id = unquote(
                    path[len("/api/cases/") : -len("/component")]
                )
                self._send_json(
                    200,
                    self.application.component(
                        item_id,
                        mode=self._query_value(query, "mode", "qualified"),
                    ),
                )
            elif path == "/api/categories":
                self._send_json(200, self.application.categories())
            elif path == "/api/entities":
                self._send_json(200, self.application.entities())
            elif path.startswith("/api/entities/") and path.endswith("/geometries"):
                entity_key = unquote(
                    path[len("/api/entities/") : -len("/geometries")]
                )
                self._send_json(200, self.application.entity_geometries(entity_key))
            elif path.startswith("/api/geometry/"):
                item_id = unquote(path[len("/api/geometry/") :])
                self._send_json(200, self.application.geometry(item_id))
            else:
                self._send_error(404, f"route inconnue : {path}")
        except KeyError:
            self._send_error(404, "élément de revue introuvable")
        except (ValueError, TypeError) as error:
            self._send_error(400, str(error))
        except Exception as error:
            logger.exception("Annotation GET failed")
            self._send_error(500, str(error))

    def do_POST(self) -> None:
        try:
            path = self._route(urlparse(self.path).path)
            if path != "/api/decision":
                self._send_error(404, f"route inconnue : {path}")
                return
            payload = self._payload()
            item_id = _text(payload.get("item_id") or payload.get("key"))
            if not item_id:
                raise ValueError("item_id est obligatoire")
            if "decision" not in payload:
                raise ValueError("decision est obligatoire (accept, reject ou null)")
            result = self.application.decide(
                item_id,
                decision=payload.get("decision"),
                note=_text(payload.get("note") or ""),
            )
            self._send_json(200, result)
        except KeyError:
            self._send_error(404, "élément de revue introuvable")
        except (ValueError, TypeError, FileNotFoundError) as error:
            self._send_error(400, str(error))
        except Exception as error:
            logger.exception("Annotation POST failed")
            self._send_error(500, str(error))


def create_annotation_server(
    data: dict[str, Any],
    *,
    review_file: str | Path,
    host: str = "127.0.0.1",
    port: int = 5004,
    rules_version: str = DEFAULT_RULES_VERSION,
    reviewer: str | None = None,
) -> AnnotationHTTPServer:
    application = AnnotationApplication(
        data,
        review_file=review_file,
        rules_version=rules_version,
        reviewer=reviewer,
    )
    read_payload(application.review_file, rules_version=rules_version)
    return AnnotationHTTPServer((host, port), application)


def run_annotation(
    working_directory: str | Path,
    *,
    review_file: str | Path | None = None,
    host: str = "127.0.0.1",
    port: int = 5004,
    rules_version: str = DEFAULT_RULES_VERSION,
    reviewer: str | None = None,
    prepare_only: bool = False,
) -> dict[str, Any] | None:
    """Prepare metadata and run the local one-case annotation server."""

    root = Path(working_directory).resolve()
    sidecar = Path(review_file) if review_file is not None else root / "18_processing" / "contour_review.json"
    read_payload(sidecar, rules_version=rules_version)
    data = prepare_annotation_data(
        root, rules_version=rules_version, load_geometries=False
    )
    if prepare_only:
        return data
    server = create_annotation_server(
        data,
        review_file=sidecar,
        host=host,
        port=port,
        rules_version=rules_version,
        reviewer=reviewer,
    )
    print(
        f"Annotation des contours : http://{host}:{server.server_address[1]}/\n"
        f"Sidecar : {sidecar}",
        flush=True,
    )
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()
    return None
