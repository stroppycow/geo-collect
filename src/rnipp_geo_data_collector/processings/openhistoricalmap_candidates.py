"""Step 09 — acquire OpenHistoricalMap candidates without resolving them."""

from __future__ import annotations

import logging
from collections import defaultdict
from datetime import date
from typing import Any

import duckdb
from rapidfuzz import fuzz

from ..acquisition.config import AcquisitionConfig
from ..contours.entities import load_entity_catalog, source_file_hashes
from ..contours.model import make_candidate, stable_hash
from ..contours.reports import write_csv_atomic
from ..contours.store import (
    create_candidate_table,
    insert_candidates,
    register_candidate_parquet,
    write_candidate_parquet,
)
from ..metadata import InfoCurrentStoredData
from ..utils.labels import normalize_label
from .osm_candidates import (
    _base_candidate,
    _extract_elements,
    _load_or_fetch_response,
    _placeholder,
    _target_identity,
    assemble_relation_candidate,
)
from .osm_geometry_merge import (
    _new_session,
    build_overpass_element_query,
    build_overpass_name_query,
    build_overpass_query,
)

logger = logging.getLogger(__name__)

OHM_CANDIDATES_REGISTRY_KEY = "contour_candidates_ohm"
OHM_SOURCE = "openhistoricalmap"


def _parse_date(value: Any) -> date | None:
    if value is None:
        return None
    text = str(value).strip()
    if not text:
        return None
    try:
        return date.fromisoformat(text[:10])
    except ValueError:
        return None


def _source_period(relation: dict[str, Any]) -> tuple[str, date | None, date | None]:
    tags = relation.get("tags", {})
    start = None
    end = None
    for key in ("start_date", "valid_from", "begin", "inception", "historic:start_date"):
        start = start or _parse_date(tags.get(key))
    for key in ("end_date", "valid_to", "end", "dissolved", "abolished", "historic:end_date"):
        end = end or _parse_date(tags.get(key))
    if start is None and end is None:
        return "unknown", None, None
    return (
        f"{start.isoformat() if start else '..'}/{end.isoformat() if end else '..'}",
        start,
        end,
    )


def _historical_targets() -> list[dict[str, Any]]:
    # Kept as a function to make the target-selection rule explicit and easy
    # to test: only historical chain rows are OHM acquisition targets here.
    return []


OHM_EXCLUDED_REGISTRY_KEYS = frozenset({"insee_communes"})


def _targets(catalog: Any) -> list[dict[str, Any]]:
    """Select historical OHM targets without French commune searches.

    OHM is most useful for former foreign countries and territories.  French
    communes are handled by the Admin Express exact/difference chain and, only
    when that chain is incomplete, by the OSM-seeded Voronoi fallback.
    """

    return [
        dict(row)
        for row in catalog.rows
        if row["end_date"] is not None
        and row["registry_key"] not in OHM_EXCLUDED_REGISTRY_KEYS
    ]


def _unassigned_candidate(relation: dict[str, Any], response_hash: str) -> dict[str, Any]:
    relation_id = relation.get("id")
    period, start, end = _source_period(relation)
    return make_candidate(
        {
            "entity_uri": None,
            "source_entity_key": f"relation/{relation_id}",
            "entity_type": "unknown",
            "cog_row_hash": None,
            "source": OHM_SOURCE,
            "source_id": f"relation/{relation_id}",
            "source_period": period,
            "match_method": "ohm_unmatched_relation",
            "match_score": 0.0,
            "status": "needs_review",
            "geometry": None,
            "derivation": "ohm_unmatched_relation",
            "review_key": f"ohm:relation/{relation_id}",
            "entity_key": None,
            "source_snapshot": response_hash,
            "source_hash": response_hash,
            "review_reason": "OHM relation could not be matched to a unique COG target",
            "approximation": False,
            "component_id": f"relation/{relation_id}",
            "source_start_date": start,
            "source_end_date": end,
        }
    )


def _relation_period_text(relation: dict[str, Any]) -> str:
    return _source_period(relation)[0]


def _add_relation_candidates(
    candidates: dict[str, dict[str, Any]],
    targets: list[dict[str, Any]],
    relations: dict[int, dict[str, Any]],
    nodes: dict[int, tuple[float, float]],
    ways: dict[int, list[int]],
    response_hash: str,
    *,
    match_method: str,
    name_based: bool = False,
    threshold: float = 85.0,
) -> set[str]:
    """Add every possible target/relation pair; never choose a first result."""

    matched_targets: set[str] = set()
    for target in targets:
        scored: list[tuple[float, dict[str, Any]]] = []
        for relation_id, relation in relations.items():
            if name_based:
                score = fuzz.ratio(
                    normalize_label(target["label"]),
                    normalize_label(str(relation.get("tags", {}).get("name", ""))),
                )
                if score < threshold:
                    continue
            else:
                if relation.get("tags", {}).get("ref:INSEE") != target["insee_code"]:
                    continue
                score = 1.0
            scored.append((score, relation))
        if not scored:
            continue
        matched_targets.add(target["entity_key"])
        for score, relation in sorted(scored, key=lambda item: (item[1].get("id", 0), -item[0])):
            relation_id = relation.get("id")
            period, start, end = _source_period(relation)
            assembly = assemble_relation_candidate(relation, nodes, ways)
            issues = list(assembly.issues)
            if period == "unknown":
                issues.append("OHM source period is unknown")
            candidate = _base_candidate(
                target,
                source_id=f"relation/{relation_id}",
                match_method=match_method,
                match_score=float(score),
                geometry=assembly.wkt if not assembly.issues else None,
                response_hash=response_hash,
                status="incomplete" if assembly.issues or assembly.wkt is None else "proposed",
                review_reason="; ".join(issues) or None,
                component_id=f"relation/{relation_id}",
                source=OHM_SOURCE,
                source_period=period,
                source_start_date=start,
                source_end_date=end,
                derivation="ohm_relation",
            )
            candidates[candidate["candidate_id"]] = candidate
    return matched_targets


def _fetch(
    *,
    session: Any,
    config: Any,
    query: str,
    target_identities: list[dict[str, Any]],
    cog_version: Any,
    raw_dir: Any,
    offline_raw_dir: Any,
    offline: bool,
    request_kind: str,
) -> tuple[dict[str, Any] | None, str | None, str | None]:
    # The shared fetcher returns an endpoint-error flag and a fallback flag
    # for the frugal Overpass policy.  OHM keeps its legacy single-source
    # behaviour (transparent transport retries, plain RuntimeError failures,
    # negative caching) and ignores both flags: no QLever fallback applies.
    payload, response_hash, error, _endpoint_error, _from_qlever = (
        _load_or_fetch_response(
            session=session,
            config=config,
            query=query,
            target_identities=target_identities,
            cog_version=cog_version,
            raw_dir=raw_dir,
            offline_raw_dir=offline_raw_dir,
            offline=offline,
            cache_first=False,
            request_kind=request_kind,
            source=OHM_SOURCE,
        )
    )
    return payload, response_hash, error


def acquire_ohm_candidates(
    duckdb_connection: duckdb.DuckDBPyConnection,
    acquisition_config: AcquisitionConfig,
    current_stored_data: InfoCurrentStoredData,
    output_dir: Any,
    *,
    offline: bool = False,
    offline_raw_dir: Any = None,
    cog_version: Any = None,
) -> Any:
    """Acquire OHM candidates by stable IDs and bounded COG-derived searches."""

    from pathlib import Path

    output_dir = Path(output_dir)
    output_dir.mkdir(parents=True, exist_ok=True)
    raw_dir = output_dir / "raw"
    raw_dir.mkdir(parents=True, exist_ok=True)
    catalog = load_entity_catalog(duckdb_connection, current_stored_data, include_identities=True)
    targets = _targets(catalog)
    if cog_version is None:
        cog_version = stable_hash(source_file_hashes(catalog))
    config = acquisition_config.openhistoricalmap
    session = _new_session(config) if not offline else None
    candidates: dict[str, dict[str, Any]] = {}
    matched_targets: set[str] = set()
    report_rows: list[dict[str, Any]] = []

    # Stable source identifiers are queried independently of entity mappings.
    # The response is then matched to all compatible COG rows, so a shared OHM
    # relation is represented by multiple candidates rather than discarded.
    for relation_id in sorted(set(config.relation_ids)):
        query = build_overpass_element_query("relation", relation_id, config.query_timeout)
        identity = [{"relation_id": relation_id}]
        payload, response_hash, error = _fetch(
            session=session,
            config=config,
            query=query,
            target_identities=identity,
            cog_version=cog_version,
            raw_dir=raw_dir,
            offline_raw_dir=offline_raw_dir,
            offline=offline,
            request_kind="stable_relation",
        )
        if payload is None:
            report_rows.append({"request": f"relation/{relation_id}", "candidates": 0, "reason": error})
            continue
        nodes, ways, relations = _extract_elements(payload)
        relation = relations.get(relation_id)
        if relation is None:
            report_rows.append({"request": f"relation/{relation_id}", "candidates": 0, "reason": "relation absent"})
            continue
        before = len(candidates)
        _add_relation_candidates(
            candidates,
            targets,
            {relation_id: relation},
            nodes,
            ways,
            response_hash or "unknown",
            match_method="ohm_stable_id",
        )
        if len(candidates) == before:
            candidates[_unassigned_candidate(relation, response_hash or "unknown")["candidate_id"]] = _unassigned_candidate(
                relation, response_hash or "unknown"
            )
        report_rows.append({"request": f"relation/{relation_id}", "candidates": len(candidates) - before, "reason": None})

    # INSEE-code searches are grouped and bounded.  They are proposals only:
    # code equality is explicitly not sufficient for historical filiation.
    by_registry_prefix: dict[tuple[str, str], list[dict[str, Any]]] = defaultdict(list)
    for target in targets:
        by_registry_prefix[(target["registry_key"], target["insee_code"][:3])].append(target)
    for (registry_key, prefix), group in sorted(by_registry_prefix.items()):
        group = sorted(group, key=lambda row: row["entity_key"])
        for start in range(0, len(group), config.search_batch_size):
            batch = group[start : start + config.search_batch_size]
            codes = sorted({row["insee_code"] for row in batch})
            query = build_overpass_query(codes, config.query_timeout)
            identities = [_target_identity(row) for row in batch]
            payload, response_hash, error = _fetch(
                session=session,
                config=config,
                query=query,
                target_identities=identities,
                cog_version=cog_version,
                raw_dir=raw_dir,
                offline_raw_dir=offline_raw_dir,
                offline=offline,
                request_kind="ref:insee",
            )
            if payload is None:
                report_rows.append({"request": f"{registry_key}:{prefix}:{start}", "candidates": 0, "reason": error})
                continue
            nodes, ways, relations = _extract_elements(payload)
            before = len(candidates)
            matched = _add_relation_candidates(
                candidates,
                batch,
                relations,
                nodes,
                ways,
                response_hash or "unknown",
                match_method="ohm_code_search",
            )
            matched_targets.update(matched)
            report_rows.append({"request": f"{registry_key}:{prefix}:{start}", "candidates": len(candidates) - before, "reason": None})

    # Bounded name searches are a fallback for rows not matched by stable IDs
    # or codes.  Fuzzy candidates always remain subject to human review.
    matched_targets.update(
        row["entity_key"]
        for row in targets
        if any(candidate.get("entity_key") == row["entity_key"] for candidate in candidates.values())
    )
    by_registry: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for target in targets:
        if target["entity_key"] not in matched_targets:
            by_registry[target["registry_key"]].append(target)
    for registry_key, group in sorted(by_registry.items()):
        group = sorted(group, key=lambda row: row["entity_key"])
        for start in range(0, len(group), config.search_batch_size):
            batch = group[start : start + config.search_batch_size]
            query = build_overpass_name_query([row["label"] for row in batch], config.query_timeout)
            identities = [_target_identity(row) for row in batch]
            payload, response_hash, error = _fetch(
                session=session,
                config=config,
                query=query,
                target_identities=identities,
                cog_version=cog_version,
                raw_dir=raw_dir,
                offline_raw_dir=offline_raw_dir,
                offline=offline,
                request_kind="name",
            )
            if payload is None:
                report_rows.append({"request": f"{registry_key}:name:{start}", "candidates": 0, "reason": error})
                continue
            nodes, ways, relations = _extract_elements(payload)
            before = len(candidates)
            matched = _add_relation_candidates(
                candidates,
                batch,
                relations,
                nodes,
                ways,
                response_hash or "unknown",
                match_method="ohm_name_fuzzy",
                name_based=True,
                threshold=config.name_match_threshold,
            )
            matched_targets.update(matched)
            report_rows.append({"request": f"{registry_key}:name:{start}", "candidates": len(candidates) - before, "reason": None})

    # Preserve every target without a candidate as an incomplete proposal.
    for target in targets:
        if target["entity_key"] in matched_targets:
            continue
        candidate = _placeholder(
            target,
            None,
            "No OHM candidate acquired",
            source=OHM_SOURCE,
            source_period="unknown",
        )
        candidates[candidate["candidate_id"]] = candidate

    ordered = [candidates[key] for key in sorted(candidates)]
    create_candidate_table(duckdb_connection, "ohm_candidates")
    insert_candidates(duckdb_connection, ordered, "ohm_candidates")
    output_path = write_candidate_parquet(
        duckdb_connection, output_dir / "contour_candidates_ohm.parquet", "ohm_candidates"
    )
    register_candidate_parquet(current_stored_data, OHM_CANDIDATES_REGISTRY_KEY, output_path)
    write_csv_atomic(
        output_dir / "acquisition_report.csv",
        ["request", "candidates", "reason"],
        sorted(report_rows, key=lambda row: row["request"]),
    )
    logger.info("OHM candidate acquisition: %d targets, %d candidates", len(targets), len(ordered))
    return output_path
