"""Prepare a compact, read-only view of the current contour review queue."""

from __future__ import annotations

import csv
import json
import logging
from collections.abc import Iterable, Mapping
from pathlib import Path
from typing import Any

import duckdb

from ..contours.model import DEFAULT_RULES_VERSION, stable_hash
from ..contours.resolution import period_compatible
from ..contours.store import fetch_dictionary_rows
from ..utils.duckdb import init_duckdb_connection
from .categories import classify_entity, enrich_graph_categories
from .graph import load_annotation_graph

logger = logging.getLogger(__name__)

REGISTRY_CSV = {
    "insee_departements": "departements.csv",
    "insee_communes": "communes.csv",
    "insee_arrondissements_municipaux": "arrondissements_municipaux.csv",
    "insee_collectivites_outremer": "collectivites_outremer.csv",
    "insee_districts": "districts.csv",
    "insee_circonscriptions": "circonscriptions.csv",
    "insee_pays": "pays.csv",
    "insee_territoire": "territoires.csv",
}

CANDIDATE_COLUMNS = (
    "candidate_id",
    "entity_key",
    "entity_uri",
    "cog_row_hash",
    "entity_type",
    "source",
    "source_id",
    "source_period",
    "match_method",
    "match_score",
    "status",
    "geometry_hash",
    "derivation",
    "graph_path",
    "review_key",
    "source_snapshot",
    "source_hash",
    "candidate_hash",
    "review_reason",
    "approximation",
    "source_start_date",
    "source_end_date",
)

CANDIDATE_INDEX_COLUMNS = (
    "candidate_id",
    "entity_key",
    "entity_uri",
    "cog_row_hash",
    "candidate_hash",
    "source",
    "source_id",
)

# A department union names several hundred source communes in its derivation.
MAX_DERIVATION_TEXT = 4000

ALLOWED_GEOMETRY_TYPES = {"POINT", "POLYGON", "MULTIPOLYGON"}


def _sql_path(path: Path) -> str:
    return str(path.resolve()).replace("'", "''")


def _read_csv(path: Path) -> list[dict[str, str]]:
    with path.open(encoding="utf-8", newline="") as stream:
        return list(csv.DictReader(stream))


def _text(value: Any) -> str:
    return "" if value is None else str(value)


def _date_text(value: Any) -> str | None:
    if value is None or value == "":
        return None
    return str(value)[:10]


def _load_cog_metadata(working_directory: Path) -> dict[str, dict[str, Any]]:
    """Read small COG snapshots and the step-04 commune typology."""

    result: dict[str, dict[str, Any]] = {}
    location_typologies: dict[str, str] = {}
    for processing in ("04_processing", "05_processing"):
        path = working_directory / processing / "communes.csv"
        if not path.is_file():
            continue
        for row in _read_csv(path):
            uri = _text(row.get("uri"))
            if uri:
                location_typologies[uri] = _text(row.get("location_typology"))
        if location_typologies:
            break

    cleaned = working_directory / "01_processing" / "cleaned"
    for registry_key, filename in REGISTRY_CSV.items():
        path = cleaned / filename
        if not path.is_file():
            continue
        for row in _read_csv(path):
            uri = _text(row.get("uri"))
            if not uri:
                continue
            key = f"{registry_key}|{uri}"
            result[key] = {
                "insee_code": _text(row.get("insee_code")),
                "label": _text(row.get("label")) or uri,
                "start_date": _date_text(row.get("start_date")),
                "end_date": _date_text(row.get("end_date")),
                "entity_type": registry_key,
                "parent_uri": _text(row.get("parent_uri")) or None,
                "location_typology": location_typologies.get(uri) or None,
                "iso3": _text(
                    row.get("iso3166alpha3_code")
                    or row.get("iso3166alpha2_code")
                    or row.get("iso3")
                ),
            }
    return result


def _review_rows(working_directory: Path) -> tuple[Path, list[dict[str, str]]]:
    final = working_directory / "18_processing" / "review_queue.csv"
    intermediate = working_directory / "17_processing" / "review_queue.csv"
    path = final if final.is_file() else intermediate
    if not path.is_file():
        raise FileNotFoundError(
            f"File de revue introuvable : {final} (ou {intermediate}). "
            "Lance d'abord la collecte jusqu'à l'étape 18."
        )
    with path.open(encoding="utf-8", newline="") as stream:
        reader = csv.DictReader(stream)
        fieldnames = set(reader.fieldnames or [])
        rows = list(reader)
    required = {
        "entity_key",
        "entity_uri",
        "cog_row_hash",
        "candidate_id",
        "candidate_hash",
        "review_key",
        "reason",
    }
    missing = required - fieldnames
    if missing:
        raise ValueError(f"Colonnes absentes de {path} : {sorted(missing)}")
    return path, rows


def _candidate_path(working_directory: Path) -> Path:
    final = working_directory / "17_processing" / "contour_candidates.parquet"
    intermediate = working_directory / "16_processing" / "contour_candidates.parquet"
    path = final if final.is_file() else intermediate
    if not path.is_file():
        raise FileNotFoundError(
            f"Table des candidats introuvable : {final} (ou {intermediate})."
        )
    return path


def _parse_candidate_ids(value: Any) -> list[str]:
    if not value:
        return []
    if isinstance(value, (list, tuple)):
        return [_text(item) for item in value if _text(item)]
    text = _text(value).strip()
    if not text:
        return []
    try:
        parsed = json.loads(text)
    except json.JSONDecodeError:
        # Defensive fallback for old proposal exports using a Python-like list.
        return [part for part in text.replace("[", "").replace("]", "").replace("'", "").split(",") if part.strip()]
    if isinstance(parsed, list):
        return [_text(item) for item in parsed if _text(item)]
    return []


def _load_proposals(
    connection: duckdb.DuckDBPyConnection,
    working_directory: Path,
) -> dict[str, dict[str, Any]]:
    path = working_directory / "17_processing" / "historical_contour_proposals.parquet"
    if not path.is_file():
        return {}
    rows = fetch_dictionary_rows(
        connection,
        f"SELECT * FROM read_parquet('{_sql_path(path)}')",
    )
    result: dict[str, dict[str, Any]] = {}
    for row in rows:
        proposal_id = _text(row.get("proposal_id"))
        if not proposal_id:
            continue
        result[proposal_id] = {
            "proposal_id": proposal_id,
            "operation": _text(row.get("operation")) or None,
            "status": _text(row.get("status")) or None,
            "reason": _text(row.get("reason")) or None,
            "graph_path": _text(row.get("graph_path")) or None,
            "candidate_ids": _parse_candidate_ids(row.get("candidate_ids")),
        }
    return result


def _load_candidate_index(
    connection: duckdb.DuckDBPyConnection,
    candidate_path: Path,
) -> dict[str, dict[str, Any]]:
    """Load only the lightweight fields needed to resolve proposal links."""

    columns = ", ".join(f"c.{name}" for name in CANDIDATE_INDEX_COLUMNS)
    rows = fetch_dictionary_rows(
        connection,
        f"SELECT {columns} FROM read_parquet('{_sql_path(candidate_path)}') c",
    )
    result: dict[str, dict[str, Any]] = {}
    for row in rows:
        candidate = dict(row)
        candidate_id = _text(candidate.get("candidate_id"))
        if candidate_id:
            result[candidate_id] = candidate
    return result


def _candidate_matches_row(
    candidate: dict[str, Any], row: dict[str, str]
) -> bool:
    return all(
        bool(_text(row.get(field)))
        and _text(candidate.get(field)) == _text(row.get(field))
        for field in ("entity_key", "entity_uri", "cog_row_hash")
    )


def _proposal_for_candidate(
    candidate: dict[str, Any] | None,
    proposals: dict[str, dict[str, Any]],
) -> dict[str, Any] | None:
    if not candidate or _text(candidate.get("source")) != "cog_graph":
        return None
    parts = _text(candidate.get("source_id")).split(":", 2)
    if len(parts) < 2 or parts[0] != "graph":
        return None
    return proposals.get(parts[1])


def _item_identity(entity_key: str, candidate_id: str, review_key: str) -> str:
    if candidate_id:
        # Candidate IDs are deterministic and already include the geometry and
        # source identity.  The candidate hash remains a separate decision
        # binding field and is checked again when the decision is applied.
        return stable_hash({"entity_key": entity_key, "candidate_id": candidate_id})
    return stable_hash({"proposal_key": review_key, "entity_key": entity_key})


def _new_item(row: dict[str, str]) -> dict[str, Any]:
    return {
        "entity_key": row["entity_key"],
        "entity_uri": row["entity_uri"],
        "cog_row_hash": row["cog_row_hash"],
        "candidate_id": "",
        "candidate_hash": "",
        "review_keys": set(),
        "reasons": set(),
        "proposals": [],
        "conflicting_hashes": set(),
    }


def _add_item(
    items: dict[str, dict[str, Any]],
    row: dict[str, str],
    *,
    candidate_id: str | None = None,
    candidate_hash: str | None = None,
    proposal: dict[str, Any] | None = None,
) -> None:
    cid = row.get("candidate_id", "") if candidate_id is None else candidate_id
    ch = row.get("candidate_hash", "") if candidate_hash is None else candidate_hash
    review_key = row.get("review_key") or row.get("entity_key") or ""
    identity = _item_identity(row["entity_key"], cid, review_key)
    item = items.setdefault(identity, _new_item(row))
    item["candidate_id"] = cid
    for field in ("entity_uri", "cog_row_hash"):
        value = _text(row.get(field))
        if value and item[field] and item[field] != value:
            item["conflicting_hashes"].add(f"{field}:{item[field]}")
            item["conflicting_hashes"].add(f"{field}:{value}")
        elif value and not item[field]:
            item[field] = value
    if ch:
        if item["candidate_hash"] and item["candidate_hash"] != ch:
            item["conflicting_hashes"].add(item["candidate_hash"])
            item["conflicting_hashes"].add(ch)
        else:
            item["candidate_hash"] = ch
    item["review_keys"].add(review_key)
    if row.get("reason"):
        item["reasons"].add(row["reason"])
    if proposal is not None:
        summary = {
            "proposal_id": proposal["proposal_id"],
            "operation": proposal.get("operation"),
            "status": proposal.get("status"),
            "reason": proposal.get("reason"),
            "graph_path": proposal.get("graph_path"),
        }
        if summary not in item["proposals"]:
            item["proposals"].append(summary)


def _build_items(
    rows: list[dict[str, str]],
    proposals: dict[str, dict[str, Any]],
    candidate_index: dict[str, dict[str, Any]],
) -> dict[str, dict[str, Any]]:
    """Build one review item per exact candidate binding.

    Proposal ``candidate_ids`` may refer to direct source candidates attached
    to the target row (for example a validated partition), or to successors of
    an event-only proposal.  Graph proposals also create new ``cog_graph``
    candidates whose ``source_id`` is ``graph:<proposal_id>:<source_id>`` and
    whose entity/hash fields are those of the target row.  Only candidates
    with an exact target binding are exposed as arbitrable; source candidates
    belonging to another entity are ignored.
    """

    graph_by_proposal: dict[str, list[dict[str, Any]]] = {}
    for candidate in candidate_index.values():
        if _text(candidate.get("source")) != "cog_graph":
            continue
        parts = _text(candidate.get("source_id")).split(":", 2)
        if len(parts) >= 2 and parts[0] == "graph":
            graph_by_proposal.setdefault(parts[1], []).append(candidate)

    items: dict[str, dict[str, Any]] = {}
    for row in rows:
        if row.get("candidate_id"):
            candidate = candidate_index.get(row["candidate_id"])
            proposal = proposals.get(row.get("review_key", ""))
            if proposal is None and candidate is not None:
                if _candidate_matches_row(candidate, row):
                    proposal = _proposal_for_candidate(candidate, proposals)
            elif (
                proposal is not None
                and candidate is not None
                and not _candidate_matches_row(candidate, row)
            ):
                proposal = None
            _add_item(items, row, proposal=proposal)
            continue

        proposal = proposals.get(row.get("review_key", ""))
        candidate_ids: list[str] = []
        if proposal is not None:
            # Keep direct source candidates (including validated partitions)
            # and add graph candidates created by step 17.  A source candidate
            # for another entity is ignored.
            direct_ids = {
                candidate_id
                for candidate_id in proposal.get("candidate_ids", [])
                if candidate_id in candidate_index
                and _candidate_matches_row(candidate_index[candidate_id], row)
            }
            graph_ids = {
                _text(candidate["candidate_id"])
                for candidate in graph_by_proposal.get(proposal["proposal_id"], [])
                if _candidate_matches_row(candidate, row)
            }
            candidate_ids = sorted(direct_ids | graph_ids)
        if candidate_ids:
            for candidate_id in candidate_ids:
                candidate = candidate_index[candidate_id]
                _add_item(
                    items,
                    row,
                    candidate_id=candidate_id,
                    candidate_hash=_text(candidate.get("candidate_hash")) or "",
                    proposal=proposal,
                )
        else:
            # A proposal without an exactly bound candidate stays visible but
            # cannot be written as a pipeline decision.
            _add_item(items, row, candidate_id="", candidate_hash="", proposal=proposal)
    return items


CASE_NAMESPACE = "annotation-cog-case-v1"


def case_identity(entity_key: str) -> str:
    """Stable identifier of one COG entity case (one URI)."""

    return stable_hash({"namespace": CASE_NAMESPACE, "entity_key": entity_key})


def _case_sort_key(entity: Mapping[str, Any], entity_key: str) -> tuple[str, ...]:
    return (
        _text(entity.get("label")),
        _text(entity.get("insee_code")),
        _text(entity.get("start_date")),
        _text(entity_key),
    )


def _build_cases(items: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Group review items into one case per COG entity (``entity_key``/URI).

    A case collects every proposal bound to the same COG entity: arbitrable
    candidates (``proposal_ids``) and candidate-less historical proposals
    (``non_arbitrable_ids``).  Decisions stay bound to each candidate, so the
    case itself never carries a sidecar binding.
    """

    grouped: dict[str, list[dict[str, Any]]] = {}
    for item in items:
        grouped.setdefault(_text(item.get("entity_key")), []).append(item)

    cases: list[dict[str, Any]] = []
    for entity_key, members in grouped.items():
        first = members[0]
        entity = dict(first.get("entity") or {})
        proposal_ids: list[str] = []
        non_arbitrable_ids: list[str] = []
        historical_proposals: dict[str, dict[str, Any]] = {}
        reasons: set[str] = set()
        for item in members:
            item_id = _text(item.get("item_id"))
            if item.get("candidate_id"):
                proposal_ids.append(item_id)
            else:
                non_arbitrable_ids.append(item_id)
            for reason in item.get("reasons") or []:
                text = _text(reason)
                if text:
                    reasons.add(text)
            for proposal in item.get("proposals") or []:
                proposal_id = _text(proposal.get("proposal_id"))
                if not proposal_id or proposal_id in historical_proposals:
                    continue
                historical_proposals[proposal_id] = {
                    "proposal_id": proposal_id,
                    "operation": proposal.get("operation"),
                    "status": proposal.get("status"),
                    "reason": proposal.get("reason"),
                }
        cases.append(
            {
                "case_id": case_identity(entity_key),
                "entity_key": entity_key,
                "entity_uri": _text(first.get("entity_uri")),
                "entity": entity,
                "category": first.get("category"),
                "category_label": first.get("category_label"),
                "historical": bool(first.get("historical")),
                "historical_proposals": list(historical_proposals.values()),
                "proposal_ids": proposal_ids,
                "non_arbitrable_ids": non_arbitrable_ids,
                "reasons": sorted(reasons),
            }
        )
    cases.sort(key=lambda case: _case_sort_key(case.get("entity") or {}, case["entity_key"]))
    return cases


def summarise_derivation(text: str | None) -> dict[str, Any]:
    """Replace a structured derivation by its rule name and its key figures.

    The computed candidates store a JSON derivation naming every source
    contour: several hundred kilobytes for a department union.  The interface
    only needs the rule, the counts and the members that block the union; the
    complete text stays in the candidates file.
    """

    result: dict[str, Any] = {
        "derivation": text,
        "derivation_detail": None,
        "composition": None,
    }
    if not text or not text.startswith("{"):
        return result
    try:
        payload = json.loads(text)
    except json.JSONDecodeError:
        payload = None
    if not isinstance(payload, dict):
        result["derivation"] = text[:200]
        return result
    missing = payload.get("incomplete_members")
    result["derivation"] = _text(payload.get("rule")) or "cog_deduction"
    result["derivation_detail"] = text if len(text) <= MAX_DERIVATION_TEXT else None
    result["composition"] = {
        "source_count": len(payload.get("sources") or []),
        "member_count": payload.get("member_count"),
        "incomplete_members": missing if isinstance(missing, list) else [],
    }
    return result


def _candidate_query(
    relation: str, *, geometry_mode: str = "simplified"
) -> str:
    if geometry_mode not in {"none", "simplified", "full"}:
        raise ValueError(f"Mode de géométrie inconnu : {geometry_mode}")
    geometry = "CAST(c.geometry AS GEOMETRY('OGC:CRS84'))"
    valid = f"({geometry} IS NOT NULL AND ST_IsValid({geometry}) AND NOT ST_IsEmpty({geometry}))"
    columns = ", ".join(f"c.{name}" for name in CANDIDATE_COLUMNS)
    if geometry_mode == "none":
        geojson = "NULL"
        area = "NULL"
    elif geometry_mode == "simplified":
        geojson = f"CASE WHEN {valid} THEN ST_AsGeoJSON(ST_Simplify({geometry}, 0.01)) ELSE NULL END"
        area = f"CASE WHEN {valid} THEN ST_Area_Spheroid({geometry}) / 1000000.0 ELSE NULL END"
    else:
        # Detail views intentionally use the complete geometry.  Simplification
        # is only for the legacy all-items payload, never for a selected case.
        geojson = f"CASE WHEN {valid} THEN ST_AsGeoJSON({geometry}) ELSE NULL END"
        area = f"CASE WHEN {valid} THEN ST_Area_Spheroid({geometry}) / 1000000.0 ELSE NULL END"
    return f"""
        SELECT
            {columns},
            ST_GeometryType({geometry}) AS geometry_type,
            ST_CRS({geometry}) AS crs,
            ({geometry} IS NOT NULL) AS geometry_present,
            {valid} AS geometry_valid,
            {geojson} AS geometry_geojson,
            {area} AS area_km2
        FROM {relation} c
        JOIN annotation_candidate_ids i ON i.candidate_id = c.candidate_id
    """


def _load_candidates(
    connection: duckdb.DuckDBPyConnection,
    candidate_path: Path,
    candidate_ids: Iterable[str],
    *,
    geometry_mode: str = "simplified",
    relation: str | None = None,
) -> dict[str, dict[str, Any]]:
    ids = sorted(set(candidate_ids))
    if not ids:
        return {}
    connection.execute("DROP TABLE IF EXISTS annotation_candidate_ids")
    connection.execute("CREATE TEMP TABLE annotation_candidate_ids (candidate_id VARCHAR PRIMARY KEY)")
    connection.executemany(
        "INSERT INTO annotation_candidate_ids VALUES (?)",
        [(candidate_id,) for candidate_id in ids],
    )
    rows = fetch_dictionary_rows(
        connection,
        _candidate_query(
            relation or f"read_parquet('{_sql_path(candidate_path)}')",
            geometry_mode=geometry_mode,
        ),
    )
    result: dict[str, dict[str, Any]] = {}
    for row in rows:
        candidate = dict(row)
        geometry_json = candidate.pop("geometry_geojson", None)
        candidate["geometry"] = json.loads(geometry_json) if geometry_json else None
        candidate["geometry_loaded"] = geometry_mode != "none"
        candidate["geometry_simplified"] = geometry_mode == "simplified"
        area = candidate.pop("area_km2", None)
        candidate["area_km2"] = round(float(area), 3) if area is not None else None
        approximation = candidate.get("approximation")
        candidate["approximation"] = (
            None if approximation is None else bool(approximation)
        )
        candidate["source_start_date"] = _date_text(candidate.get("source_start_date"))
        candidate["source_end_date"] = _date_text(candidate.get("source_end_date"))
        for field in CANDIDATE_COLUMNS:
            if field not in {"match_score", "approximation", "source_start_date", "source_end_date"}:
                candidate[field] = _text(candidate.get(field)) or None
        candidate.update(summarise_derivation(candidate["derivation"]))
        result[_text(candidate["candidate_id"])] = candidate
    return result


def copy_review_candidates(
    connection: duckdb.DuckDBPyConnection,
    candidate_path: str | Path,
    candidate_ids: Iterable[str],
) -> str:
    """Copy the candidates under review to a table and return its name.

    Reading one geometry from the candidates file decodes the whole geometry
    column of its row group; from this table it takes a few milliseconds.
    """

    connection.execute("CREATE OR REPLACE TEMP TABLE review_ids (candidate_id VARCHAR)")
    ids = [(candidate_id,) for candidate_id in sorted(set(candidate_ids))]
    if ids:
        connection.executemany("INSERT INTO review_ids VALUES (?)", ids)
    connection.execute(
        "CREATE OR REPLACE TEMP TABLE review_candidates AS "
        f"SELECT * FROM read_parquet('{_sql_path(Path(candidate_path))}') "
        "WHERE candidate_id IN (SELECT candidate_id FROM review_ids)"
    )
    return "review_candidates"


def load_candidate_details(
    connection: duckdb.DuckDBPyConnection,
    candidate_path: str | Path,
    candidate_ids: Iterable[str],
    *,
    relation: str | None = None,
) -> dict[str, dict[str, Any]]:
    """Load complete, unsimplified GeoJSON and full-geometry area on demand."""

    return _load_candidates(
        connection,
        Path(candidate_path),
        candidate_ids,
        geometry_mode="full",
        relation=relation,
    )


def load_candidate_ids_for_entity(
    connection: duckdb.DuckDBPyConnection,
    candidate_path: str | Path,
    entity_key: str,
) -> list[str]:
    """Return candidate IDs attached to one COG entity, in stable order."""

    rows = fetch_dictionary_rows(
        connection,
        f"SELECT c.candidate_id FROM read_parquet('{_sql_path(Path(candidate_path))}') c "
        "WHERE c.entity_key = ? ORDER BY c.candidate_id",
        [entity_key],
    )
    return [_text(row["candidate_id"]) for row in rows if _text(row["candidate_id"])]


def _can_accept(item: dict[str, Any], candidate: dict[str, Any] | None) -> bool:
    """Mirror the resolver's geometry/provenance controls for the UI.

    Period compatibility is deliberately not an eligibility requirement: the
    resolver allows a bound human decision to override a partial or
    anachronistic period, and records that override in its quality report.
    """

    if not candidate or item.get("stale_binding") or item.get("conflicting_hashes"):
        return False
    if candidate.get("status") in {"incomplete", "invalid"}:
        return False
    if candidate.get("geometry_present") is not True:
        return False
    if candidate.get("geometry_valid") is not True or not candidate.get("geometry_hash"):
        return False
    if candidate.get("crs") not in {4326, "4326", "EPSG:4326", "OGC:CRS84"}:
        return False
    if candidate.get("geometry_type") not in ALLOWED_GEOMETRY_TYPES:
        return False
    required = (
        "candidate_hash",
        "entity_uri",
        "cog_row_hash",
        "source",
        "source_id",
        "source_snapshot",
        "source_hash",
        "source_period",
        "geometry_hash",
    )
    if any(candidate.get(field) in (None, "") for field in required):
        return False
    if candidate.get("approximation") is None:
        return False
    if not (candidate.get("derivation") or candidate.get("match_method")):
        return False
    return all(item.get(field) for field in ("entity_uri", "cog_row_hash", "candidate_id", "candidate_hash"))


def _alerts(item: dict[str, Any], candidate: dict[str, Any] | None) -> list[str]:
    alerts: set[str] = set()
    if item.get("stale_binding") or item.get("conflicting_hashes"):
        alerts.add("liaison_obsolete")
    if not item.get("candidate_id"):
        alerts.add("proposition_sans_candidat")
    elif candidate is None:
        alerts.add("candidat_manquant")
    else:
        if not candidate.get("geometry_present"):
            alerts.add("geometrie_absente")
        if candidate.get("geometry_valid") is False:
            alerts.add("geometrie_invalide")
        if candidate.get("geometry_type") == "POINT":
            alerts.add("geom_ponctuelle")
        if candidate.get("approximation"):
            alerts.add("approximation_documentee")
        if candidate.get("status") in {"incomplete", "invalid"}:
            alerts.add("candidat_incomplet")
    return sorted(alerts)


def prepare_annotation_data(
    working_directory: str | Path,
    *,
    rules_version: str = DEFAULT_RULES_VERSION,
    connection: duckdb.DuckDBPyConnection | None = None,
    load_geometries: bool = True,
) -> dict[str, Any]:
    """Build the in-memory dataset served by the annotation application.

    No source artifact is modified.  By default, the legacy payload contains
    simplified display geometries and full-geometry areas.  The annotation
    server uses ``load_geometries=False``: it keeps the lightweight spatial
    checks needed for acceptance, then loads complete GeoJSON only for the
    selected case or graph node.
    """

    root = Path(working_directory).resolve()
    review_path, rows = _review_rows(root)
    candidate_path = _candidate_path(root)
    metadata = _load_cog_metadata(root)
    graph = load_annotation_graph(root, REGISTRY_CSV)
    enrich_graph_categories(graph, metadata)
    owns_connection = connection is None
    con = connection or init_duckdb_connection(allow_extension_install=False)
    con.execute("SET geometry_always_xy = true")
    try:
        proposals = _load_proposals(con, root)
        candidate_index = _load_candidate_index(con, candidate_path)
        items = _build_items(rows, proposals, candidate_index)
        candidate_ids = {
            item["candidate_id"] for item in items.values() if item["candidate_id"]
        }
        candidates = _load_candidates(
            con,
            candidate_path,
            candidate_ids,
            geometry_mode="simplified" if load_geometries else "none",
        )
    finally:
        if owns_connection:
            con.close()

    finalized: list[dict[str, Any]] = []
    for identity, internal in items.items():
        candidate = candidates.get(internal["candidate_id"]) if internal["candidate_id"] else None
        item = {
            "item_id": identity,
            "entity_key": internal["entity_key"],
            "entity_uri": internal["entity_uri"],
            "cog_row_hash": internal["cog_row_hash"],
            "candidate_id": internal["candidate_id"],
            "candidate_hash": internal["candidate_hash"],
            "stale_binding": bool(
                internal.get("stale_binding") or internal.get("conflicting_hashes")
            ),
            "conflicting_hashes": sorted(internal.get("conflicting_hashes", set())),
            "review_keys": sorted(internal["review_keys"]),
            "reasons": sorted(internal["reasons"]),
            "proposals": internal["proposals"],
            "candidate": candidate,
            "entity": metadata.get(
                internal["entity_key"],
                {
                    "insee_code": internal["entity_key"].split("|", 1)[0],
                    "label": internal["entity_uri"],
                    "start_date": None,
                    "end_date": None,
                    "entity_type": internal["entity_key"].split("|", 1)[0],
                    "iso3": "",
                },
            ),
        }
        classification = classify_entity(item["entity"], candidate)
        item.update(classification)
        item["entity"] = {
            **item["entity"],
            "category": classification["category"],
            "category_label": classification["category_label"],
            "historical": classification["historical"],
            "location_typology": classification["location_typology"],
        }
        if candidate is not None:
            if item["candidate_hash"] and item["candidate_hash"] != candidate["candidate_hash"]:
                item["stale_binding"] = True
            else:
                item["candidate_hash"] = candidate["candidate_hash"]
            if any(
                candidate.get(field) != item.get(field)
                for field in ("entity_key", "entity_uri", "cog_row_hash")
            ):
                item["stale_binding"] = True
            item["period_compatible"] = period_compatible(item["entity"], candidate)
        elif internal["candidate_id"]:
            item["stale_binding"] = True
            item["period_compatible"] = False
        else:
            item["period_compatible"] = False
        item["alertes"] = _alerts(item, candidate)
        item["can_accept"] = _can_accept(item, candidate)
        finalized.append(item)

    finalized.sort(
        key=lambda item: (
            *_case_sort_key(item.get("entity") or {}, item["entity_key"]),
            _text(item["candidate_id"]),
            item["item_id"],
        )
    )
    cases = _build_cases(finalized)
    case_id_by_item = {
        item_id: case["case_id"]
        for case in cases
        for item_id in [*case["proposal_ids"], *case["non_arbitrable_ids"]]
    }
    for item in finalized:
        item["case_id"] = case_id_by_item[item["item_id"]]
    counts = {
        "items": len(finalized),
        "entities": len({item["entity_key"] for item in finalized}),
        "cases": len(cases),
        "cases_arbitrable": sum(1 for case in cases if case["proposal_ids"]),
        "cases_non_arbitrable": sum(1 for case in cases if not case["proposal_ids"]),
        "candidates": len({item["candidate_id"] for item in finalized if item["candidate_id"]}),
        "with_geometry": sum(
            1
            for item in finalized
            if item["candidate"] and item["candidate"].get("geometry_present")
        ),
        "without_geometry": sum(
            1
            for item in finalized
            if not item["candidate"] or not item["candidate"].get("geometry_present")
        ),
        "acceptable": sum(item["can_accept"] for item in finalized),
        "candidate_less": sum(not item["candidate_id"] for item in finalized),
        "historical": sum(bool(item.get("historical")) for item in finalized),
        "review_file": str(review_path),
        "candidate_file": str(candidate_path),
    }
    logger.info(
        "Annotation data prepared: %d cases, %d items, %d candidates (%d with geometry)",
        len(cases), len(finalized), counts["candidates"], counts["with_geometry"],
    )
    return {
        "rules_version": rules_version,
        "items": finalized,
        "cases": cases,
        "counts": counts,
        "working_directory": str(root),
        "candidate_file": str(candidate_path),
        "graph": graph,
    }
