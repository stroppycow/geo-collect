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
from urllib.parse import unquote, urlparse

from ..contours.model import DEFAULT_RULES_VERSION, normalise_decision
from .data import prepare_annotation_data
from .sidecar import merge_decisions, read_payload, update_sidecar

logger = logging.getLogger(__name__)
STATIC_DIR = Path(__file__).resolve().parent / "static"

# The browser only needs a compact projection for the initial list.  Full
# simplified geometries are fetched on demand by /api/geometry/<item_id>.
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


def _client_item(item: dict[str, Any]) -> dict[str, Any]:
    result = {field: item.get(field) for field in CLIENT_ITEM_FIELDS}
    entity = result.get("entity")
    if isinstance(entity, dict):
        result["entity"] = {
            key: value for key, value in entity.items() if key != "entity_type"
        }
    result["proposals"] = [
        {key: value for key, value in proposal.items() if key != "graph_path"}
        for proposal in item.get("proposals", [])
    ]
    candidate = item.get("candidate")
    if candidate is None:
        result["candidate"] = None
    else:
        result["candidate"] = {
            field: candidate.get(field) for field in CLIENT_CANDIDATE_FIELDS
        }
        result["candidate"]["geometry_loaded"] = False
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
        self.items = {item["item_id"]: item for item in data["items"]}
        self.lock = Lock()

    def entities(self) -> dict[str, Any]:
        with self.lock:
            payload = read_payload(self.review_file, rules_version=self.rules_version)
            items = merge_decisions(
                self.data["items"], payload, rules_version=self.rules_version
            )
        counts = dict(self.data["counts"])
        counts["accepted"] = sum(item["decision"] == "accept" for item in items)
        counts["rejected"] = sum(item["decision"] == "reject" for item in items)
        counts["undecided"] = sum(item["decision"] is None for item in items)
        return {
            "items": [_client_item(item) for item in items],
            "counts": counts,
            "rules_version": self.rules_version,
        }

    def geometry(self, item_id: str) -> dict[str, Any]:
        with self.lock:
            item = self.items.get(item_id)
            if item is None:
                raise KeyError(item_id)
            candidate = item.get("candidate")
            geometry = candidate.get("geometry") if candidate else None
        return {"item_id": item_id, "geometry": geometry}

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
        return {"ok": True, "item_id": item_id, "decision": normalised}


def _default_reviewer() -> str:
    try:
        return getpass.getuser() or "annotation-cli"
    except (OSError, KeyError):
        return "annotation-cli"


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
            raw_path = urlparse(self.path).path
            proxy_parts = raw_path.split("/")
            if (
                len(proxy_parts) == 3
                and proxy_parts[1] == "proxy"
                and proxy_parts[2].isdigit()
            ):
                # Relative frontend assets need a trailing slash when the SSP
                # ingress exposes the application as /proxy/<port>.
                self.send_response(302)
                self.send_header("Location", raw_path + "/")
                self.send_header("Content-Length", "0")
                self.end_headers()
                return
            path = self._route(raw_path)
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
            elif path == "/api/entities":
                self._send_json(200, self.application.entities())
            elif path.startswith("/api/geometry/"):
                item_id = unquote(path[len("/api/geometry/") :])
                self._send_json(200, self.application.geometry(item_id))
            else:
                self._send_error(404, f"route inconnue : {path}")
        except KeyError:
            self._send_error(404, "élément de revue introuvable")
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


def _text(value: Any) -> str:
    return "" if value is None else str(value)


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
    # Fail early on a legacy or malformed sidecar instead of starting a UI
    # whose decisions cannot be written safely.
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
    """Prepare data and run the local annotation server."""

    root = Path(working_directory).resolve()
    sidecar = Path(review_file) if review_file is not None else root / "18_processing" / "contour_review.json"
    # Reject a legacy sidecar before doing the relatively expensive spatial
    # preparation; a missing sidecar is initialized on the first decision.
    read_payload(sidecar, rules_version=rules_version)
    data = prepare_annotation_data(root, rules_version=rules_version)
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
