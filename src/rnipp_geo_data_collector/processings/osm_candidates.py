"""Step 08 — acquire OSM contour candidates without resolving them.

Unlike the legacy ``merge_osm_geometry`` function, this step never writes a
COG geometry.  It stores raw Overpass responses (including empty responses),
their request/target manifests, and one normalized candidate per possible
relation.  Resolution is a later, network-free step.
"""

from __future__ import annotations

import logging
import shutil
from collections import defaultdict
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import duckdb
from rapidfuzz import fuzz

from ..acquisition.config import AcquisitionConfig
from ..contours.acquisition import (
    AUTO_ATTEMPTED_AT,
    cache_paths,
    cached_error_is_fresh,
    cached_response_is_current,
    load_json_response,
    read_response_manifest,
    request_identity,
    write_json_response,
    write_response_manifest,
)
from ..contours.entities import (
    CHAIN_REGISTRY_KEYS,
    EntityCatalog,
    load_entity_catalog,
    source_file_hashes,
)
from ..contours.model import file_hash, make_candidate, stable_hash, utc_now_iso
from ..contours.reports import write_csv_atomic
from ..contours.store import (
    create_candidate_table,
    insert_candidates,
    register_candidate_parquet,
    write_candidate_parquet,
)
from ..metadata import GeoParquetFileMetadata, InfoCurrentStoredData
from ..utils.labels import normalize_label
from .osm_geometry_merge import (
    OSM_ENTITY_SPECS,
    _chain_way_segments,
    _extract_elements,
    _new_session,
    _point_in_ring,
    _ring_area,
    _rings_to_wkt,
    build_overpass_element_query,
    build_overpass_name_query,
    build_overpass_query,
    parse_element_ref,
    run_overpass_query,
)

logger = logging.getLogger(__name__)

OSM_CANDIDATES_REGISTRY_KEY = "contour_candidates_osm"


@dataclass(frozen=True)
class AssemblyResult:
    wkt: str | None
    issues: tuple[str, ...]


def assemble_relation_candidate(
    relation: dict[str, Any],
    nodes: dict[int, tuple[float, float]],
    ways: dict[int, list[int]],
) -> AssemblyResult:
    """Assemble a relation while reporting every incomplete member.

    The legacy assembler returns only WKT and logs skipped open chains.  A
    candidate must instead be marked incomplete: silently exporting the
    remaining polygon would turn incomplete OSM data into a plausible contour.
    """

    issues: list[str] = []
    outer_segments: list[list[int]] = []
    inner_segments: list[list[int]] = []
    for member in relation.get("members", []):
        if member.get("type") != "way":
            continue
        role = member.get("role")
        if role not in ("", "outer", "inner"):
            continue
        way_id = member.get("ref")
        way_nodes = ways.get(way_id)
        if way_nodes is None:
            issues.append(f"missing member way {way_id}")
            continue
        if role == "inner":
            inner_segments.append(way_nodes)
        else:
            outer_segments.append(way_nodes)

    def coordinates(node_ids: list[int], label: str) -> list[tuple[float, float]] | None:
        result: list[tuple[float, float]] = []
        for node_id in node_ids:
            coordinate = nodes.get(node_id)
            if coordinate is None:
                issues.append(f"{label}: missing node {node_id}")
                return None
            result.append(coordinate)
        return result

    def chains(segments: list[list[int]], label: str) -> list[list[tuple[float, float]]]:
        rings: list[list[tuple[float, float]]] = []
        for chain in _chain_way_segments(segments):
            coords = coordinates(chain, label)
            if coords is None:
                continue
            if len(coords) < 4 or coords[0] != coords[-1]:
                issues.append(f"{label}: open or degenerate chain")
                continue
            rings.append(coords)
        return rings

    outer_rings = chains(outer_segments, "outer")
    inner_rings = chains(inner_segments, "inner")
    if not outer_rings:
        issues.append("no closed outer ring")
        return AssemblyResult(None, tuple(issues))

    polygons: list[list[list[tuple[float, float]]]] = [[ring] for ring in outer_rings]
    for inner in inner_rings:
        containing = [
            polygon
            for polygon in polygons
            if _point_in_ring(inner[0], polygon[0])
        ]
        if not containing:
            issues.append("inner ring has no containing outer ring")
            continue
        min(containing, key=lambda polygon: _ring_area(polygon[0])).append(inner)
    # Build WKT directly from the already assigned polygons so inner rings
    # are neither reassigned nor dropped a second time.
    polygon_text = []
    for polygon in polygons:
        rings_text = ",".join(
            "(" + ",".join(f"{x} {y}" for x, y in ring) + ")"
            for ring in polygon
        )
        polygon_text.append(f"({rings_text})")
    wkt: str | None = None
    if len(polygon_text) == 1:
        wkt = f"POLYGON{polygon_text[0]}"
    elif polygon_text:
        wkt = f"MULTIPOLYGON({','.join(polygon_text)})"
    if wkt is None:
        issues.append("no usable polygon")
    return AssemblyResult(wkt, tuple(issues))


def assemble_way_candidate(
    parsed: dict[str, Any], element_type: str, element_id: int
) -> AssemblyResult:
    nodes, ways, relations = _extract_elements(parsed)
    if element_type == "way":
        way_nodes = ways.get(element_id)
        if way_nodes is None:
            return AssemblyResult(None, (f"missing way {element_id}",))
        if len(way_nodes) < 4 or way_nodes[0] != way_nodes[-1]:
            return AssemblyResult(None, ("curated way is not a closed area",))
        coords: list[tuple[float, float]] = []
        for node_id in way_nodes:
            coordinate = nodes.get(node_id)
            if coordinate is None:
                return AssemblyResult(None, (f"missing node {node_id}",))
            coords.append(coordinate)
        return AssemblyResult(_rings_to_wkt([coords], []), ())
    relation = relations.get(element_id)
    if relation is None:
        return AssemblyResult(None, (f"missing relation {element_id}",))
    return assemble_relation_candidate(relation, nodes, ways)


def _target_rows(catalog: EntityCatalog) -> list[dict[str, Any]]:
    return [dict(row) for row in catalog.rows if row["registry_key"] in CHAIN_REGISTRY_KEYS]


def _missing_active_targets(
    duckdb_connection: duckdb.DuckDBPyConnection,
    catalog: EntityCatalog,
) -> list[dict[str, Any]]:
    missing: set[tuple[str, str]] = set()
    for registry_key in CHAIN_REGISTRY_KEYS:
        metadata = catalog.geometry_metadata.get(registry_key, catalog.metadata[registry_key])
        if not isinstance(metadata, GeoParquetFileMetadata):
            raise TypeError(f"Step-07 input {registry_key} must be GeoParquet")
        path = str(metadata.path.resolve()).replace("'", "''")
        rows = duckdb_connection.execute(
            f"""
            SELECT uri FROM read_parquet('{path}')
            WHERE end_date IS NULL AND geometry IS NULL
            """
        ).fetchall()
        missing.update((registry_key, row[0]) for row in rows)
    return [
        row
        for row in _target_rows(catalog)
        if row["end_date"] is None and (row["registry_key"], row["entity_uri"]) in missing
    ]


def _target_identity(target: dict[str, Any]) -> dict[str, Any]:
    return {
        "entity_key": target["entity_key"],
        "entity_uri": target["entity_uri"],
        "insee_code": target["insee_code"],
        "cog_row_hash": target["cog_row_hash"],
    }


def _base_candidate(
    target: dict[str, Any],
    *,
    source_id: str | None,
    match_method: str,
    match_score: float,
    geometry: Any,
    response_hash: str | None,
    status: str = "proposed",
    review_reason: str | None = None,
    component_id: str | None = None,
    source: str = "osm",
    source_period: str = "current",
    source_start_date: Any = None,
    source_end_date: Any = None,
    derivation: str | None = None,
) -> dict[str, Any]:
    return make_candidate(
        {
            "entity_uri": target["entity_uri"],
            "source_entity_key": target["insee_code"],
            "entity_type": target["entity_type"],
            "cog_row_hash": target["cog_row_hash"],
            "source": source,
            "source_id": source_id,
            "source_period": source_period,
            "match_method": match_method,
            "match_score": match_score,
            "status": status,
            "geometry": geometry,
            "derivation": derivation or (f"{source}_relation" if source_id else f"{source}_missing"),
            "graph_path": None,
            "review_key": target["entity_key"],
            "entity_key": target["entity_key"],
            "source_snapshot": response_hash,
            "source_hash": response_hash,
            "review_reason": review_reason,
            "approximation": False,
            "component_id": component_id or source_id,
            "source_start_date": source_start_date,
            "source_end_date": source_end_date,
        }
    )


def _write_error_manifest(
    raw_path: Path,
    manifest_path: Path,
    *,
    source: str,
    endpoint: str,
    canonical_request: Any,
    targets: Any,
    cog_version: Any,
    error: str,
    attempted_at: Any = AUTO_ATTEMPTED_AT,
) -> None:
    write_response_manifest(
        manifest_path,
        source=source,
        endpoint=endpoint,
        canonical_request=canonical_request,
        targets=targets,
        cog_version=cog_version,
        raw_path=raw_path,
        retrieved_at=None,
        error=error,
        attempted_at=attempted_at,
    )


def _load_or_fetch_response(
    *,
    session: Any,
    config: Any,
    query: str,
    target_identities: list[dict[str, Any]],
    cog_version: Any,
    raw_dir: Path,
    offline_raw_dir: Path | None,
    offline: bool,
    cache_first: bool,
    retry_failed_errors: bool = False,
    legacy_name: str | None = None,
    request_kind: str,
    source: str = "osm",
) -> tuple[dict[str, Any] | None, str | None, str | None]:
    """Load a current cache entry, or fetch and cache one response.

    Failed acquisitions are negatively cached: an error manifest whose request,
    target and COG identities still match is reused instead of re-queried while
    it is younger than ``config.error_retry_after_seconds`` (``retry_failed_
    errors`` forces a fresh attempt).  The recorded error is never a response:
    callers keep treating it as an acquisition failure.
    """

    endpoint = config.endpoint_url
    canonical_request = {"kind": request_kind, "query": query}
    identities = request_identity(
        source=source,
        endpoint=endpoint,
        request=canonical_request,
        targets=target_identities,
        cog_version=cog_version,
    )
    raw_path, manifest_path = cache_paths(raw_dir, identities["request_hash"])
    provided_raw = provided_manifest = None
    if offline_raw_dir is not None:
        provided_raw, provided_manifest = cache_paths(
            offline_raw_dir, identities["request_hash"]
        )

    candidates: list[tuple[Path, Path, bool]] = []
    if provided_raw is not None and provided_manifest is not None:
        candidates.append((provided_raw, provided_manifest, True))
    candidates.append((raw_path, manifest_path, False))
    error_retry_after = float(getattr(config, "error_retry_after_seconds", 0.0) or 0.0)
    for candidate_raw, candidate_manifest, from_provided in candidates:
        manifest = read_response_manifest(candidate_manifest)
        if cached_response_is_current(
            manifest,
            source=source,
            endpoint=endpoint,
            request=canonical_request,
            targets=target_identities,
            cog_version=cog_version,
        ):
            if manifest is None or not candidate_raw.is_file():
                continue
            if file_hash(candidate_raw) != manifest.get("response_hash"):
                # A manifest without matching bytes is not a valid cache hit.
                continue
            # A cached response is reused as-is, including an empty element list.
            # Copy with metadata and rebuild the destination manifest from the
            # supplied identity: copying a file must not turn its retrieval time
            # into the time of this run, and a stale step-cache file must not win
            # over the explicitly preferred provided cache.
            if from_provided:
                raw_path.parent.mkdir(parents=True, exist_ok=True)
                if candidate_raw.resolve() != raw_path.resolve():
                    shutil.copy2(candidate_raw, raw_path)
                written_manifest = write_response_manifest(
                    manifest_path,
                    source=source,
                    endpoint=endpoint,
                    canonical_request=canonical_request,
                    targets=target_identities,
                    cog_version=cog_version,
                    raw_path=raw_path,
                    response_schema_version=manifest.get("schema_version") or 1,
                    retrieved_at=manifest.get("retrieved_at"),
                    snapshot=manifest.get("snapshot"),
                )
                logger.debug("Reusing cached %s response", request_kind)
                return (
                    load_json_response(raw_path),
                    file_hash_for_manifest(written_manifest),
                    None,
                )
            logger.debug("Reusing cached %s response", request_kind)
            return load_json_response(candidate_raw), file_hash_for_manifest(manifest), None

    if not offline and not retry_failed_errors and error_retry_after > 0:
        # Negative caching, consulted only when no valid response exists: a
        # recorded acquisition error suppresses the same request for
        # ``error_retry_after`` seconds.  A valid response always wins over an
        # error manifest regardless of the candidate order.  Strict offline
        # mode never queries the network and keeps its original behaviour;
        # ``retry_failed_errors`` forces a fresh attempt.
        for _candidate_raw, candidate_manifest, _from_provided in candidates:
            recent_error = cached_error_is_fresh(
                read_response_manifest(candidate_manifest),
                source=source,
                endpoint=endpoint,
                request=canonical_request,
                targets=target_identities,
                cog_version=cog_version,
                max_age_seconds=error_retry_after,
            )
            if recent_error is not None:
                logger.info(
                    "Skipping %s request: reusing acquisition error recorded "
                    "within the last %.0f seconds: %s",
                    request_kind,
                    error_retry_after,
                    recent_error,
                )
                return None, None, recent_error

    # Migration fallback for caches produced by the old prefix/entity naming
    # scheme.  It is accepted only as an explicitly supplied offline input;
    # new responses always use the request-hash layout above.
    if source == "osm" and offline_raw_dir is not None and legacy_name is not None:
        legacy = offline_raw_dir / legacy_name
        if legacy.is_file():
            if not raw_path.exists():
                raw_path.parent.mkdir(parents=True, exist_ok=True)
                shutil.copy2(legacy, raw_path)
            elif raw_path.resolve() != legacy.resolve():
                # The explicitly supplied legacy input is authoritative in
                # offline migration mode, just like a hashed cache entry.
                shutil.copy2(legacy, raw_path)
            manifest = write_response_manifest(
                manifest_path,
                source=source,
                endpoint=endpoint,
                canonical_request=canonical_request,
                targets=target_identities,
                cog_version=cog_version,
                raw_path=raw_path,
                snapshot="legacy-offline-cache",
            )
            return load_json_response(raw_path), manifest["response_hash"], None

    if offline:
        error = f"No current cached OSM response for {request_kind}"
        _write_error_manifest(
            raw_path,
            manifest_path,
            source=source,
            endpoint=endpoint,
            canonical_request=canonical_request,
            targets=target_identities,
            cog_version=cog_version,
            error=error,
            # A strict-offline cache miss says nothing about the health of the
            # remote source: leave it unstamped so a later online run queries
            # the request afresh instead of reusing this "error".
            attempted_at=None,
        )
        return None, None, error

    logger.debug("Querying Overpass for %s (%d target identities)", request_kind, len(target_identities))
    try:
        payload = run_overpass_query(session, config, query)
    except (RuntimeError, TimeoutError, OSError, ValueError) as error:
        message = str(error)
        _write_error_manifest(
            raw_path,
            manifest_path,
            source=source,
            endpoint=endpoint,
            canonical_request=canonical_request,
            targets=target_identities,
            cog_version=cog_version,
            error=message,
        )
        logger.error("OSM acquisition failed for %s: %s", request_kind, message)
        return None, None, message
    retrieved_at = utc_now_iso()
    write_json_response(raw_path, payload, retrieved_at=retrieved_at)
    manifest = write_response_manifest(
        manifest_path,
        source=source,
        endpoint=endpoint,
        canonical_request=canonical_request,
        targets=target_identities,
        cog_version=cog_version,
        raw_path=raw_path,
        retrieved_at=retrieved_at,
    )
    return payload, manifest["response_hash"], None


def file_hash_for_manifest(manifest: dict[str, Any]) -> str | None:
    value = manifest.get("response_hash")
    return value if isinstance(value, str) else None


def _relation_candidates(
    targets: list[dict[str, Any]],
    relations: dict[int, dict[str, Any]],
    nodes: dict[int, tuple[float, float]],
    ways: dict[int, list[int]],
    response_hash: str,
    *,
    match_method: str,
    name_based: bool = False,
    min_score: float = 0.0,
    source: str = "osm",
    source_period: str = "current",
    source_start_date: Any = None,
    source_end_date: Any = None,
) -> tuple[list[dict[str, Any]], set[str]]:
    candidates: list[dict[str, Any]] = []
    matched_target_keys: set[str] = set()
    for target in targets:
        relation_scores: dict[int, float] = {}
        if name_based:
            label = normalize_label(target["label"])
            for relation_id, relation in relations.items():
                score = fuzz.ratio(
                    label,
                    normalize_label(str(relation.get("tags", {}).get("name", ""))),
                )
                if score >= min_score:
                    relation_scores[relation_id] = float(score)
            relations_for_target = [
                relation for relation_id, relation in relations.items() if relation_id in relation_scores
            ]
        else:
            relations_for_target = [
                relation
                for relation in relations.values()
                if relation.get("tags", {}).get("ref:INSEE") == target["insee_code"]
            ]
        if not relations_for_target:
            continue
        matched_target_keys.add(target["entity_key"])
        # Do not select the first/best relation.  Every relation is a candidate;
        # resolution will reject multiplicity instead of hiding it.
        administrative = [
            relation
            for relation in relations_for_target
            if relation.get("tags", {}).get("boundary") == "administrative"
        ]
        ordered = sorted(
            administrative or relations_for_target,
            key=lambda relation: relation.get("id", 0),
        )
        if not administrative:
            # A non-boundary relation with the same code is not an exact
            # administrative match and must remain in review.
            match_method_for_target = "insee_code_non_boundary"
        else:
            match_method_for_target = match_method
        for relation in ordered:
            relation_id = relation.get("id")
            assembly = assemble_relation_candidate(relation, nodes, ways)
            status = "incomplete" if assembly.issues or assembly.wkt is None else "proposed"
            reason = "; ".join(assembly.issues) or None
            if not administrative:
                reason = "; ".join(
                    filter(None, ["non-administrative relation", reason])
                )
            score = (
                (relation_scores.get(relation_id, 0.0) if relation_id is not None else 0.0)
                if name_based
                else 1.0
            )
            candidates.append(
                _base_candidate(
                    target,
                    source_id=f"relation/{relation_id}",
                    match_method=match_method_for_target,
                    match_score=score,
                    geometry=assembly.wkt if not assembly.issues else None,
                    response_hash=response_hash,
                    status=status,
                    review_reason=reason,
                    component_id=f"relation/{relation_id}",
                    source=source,
                    source_period=source_period,
                    source_start_date=source_start_date,
                    source_end_date=source_end_date,
                )
            )
    return candidates, matched_target_keys


def _placeholder(
    target: dict[str, Any],
    response_hash: str | None,
    reason: str,
    *,
    source: str = "osm",
    source_period: str = "current",
    source_start_date: Any = None,
    source_end_date: Any = None,
) -> dict[str, Any]:
    return _base_candidate(
        target,
        source_id=None,
        match_method="insee_code_exact",
        match_score=0.0,
        geometry=None,
        response_hash=response_hash,
        status="incomplete",
        review_reason=reason,
        source=source,
        source_period=source_period,
        source_start_date=source_start_date,
        source_end_date=source_end_date,
    )


def acquire_osm_candidates(
    duckdb_connection: duckdb.DuckDBPyConnection,
    acquisition_config: AcquisitionConfig,
    current_stored_data: InfoCurrentStoredData,
    output_dir: Path,
    *,
    offline: bool = False,
    offline_raw_dir: Path | None = None,
    cache_first: bool = False,
    retry_failed_errors: bool = False,
    cog_version: Any = None,
) -> Path:
    """Acquire and normalize all OSM candidates for active missing contours."""

    output_dir.mkdir(parents=True, exist_ok=True)
    raw_dir = output_dir / "raw"
    raw_dir.mkdir(parents=True, exist_ok=True)
    catalog = load_entity_catalog(duckdb_connection, current_stored_data, include_identities=False)
    targets = _missing_active_targets(duckdb_connection, catalog)
    if cog_version is None:
        cog_version = stable_hash(source_file_hashes(catalog))
    config = acquisition_config.overpass
    session = _new_session(config) if not offline else None
    candidates: list[dict[str, Any]] = []
    report_rows: list[dict[str, Any]] = []
    response_hash = "not-acquired"

    # Exact INSEE-code pass, grouped by the same lightweight prefixes as the
    # legacy acquisition but indexed by the complete target set and query.
    by_prefix: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for target in targets:
        by_prefix[target["insee_code"][:3]].append(target)
    for prefix, group in sorted(by_prefix.items()):
        group = sorted(group, key=lambda row: row["entity_key"])
        codes = sorted({row["insee_code"] for row in group})
        query = build_overpass_query(codes, config.query_timeout)
        identities = [_target_identity(row) for row in group]
        payload, response_hash, error = _load_or_fetch_response(
            session=session,
            config=config,
            query=query,
            target_identities=identities,
            cog_version=cog_version,
            raw_dir=raw_dir,
            offline_raw_dir=offline_raw_dir,
            offline=offline,
            cache_first=cache_first,
            retry_failed_errors=retry_failed_errors,
            legacy_name=f"overpass_ref_insee_{prefix}.json",
            request_kind="ref:insee",
        )
        if payload is None:
            for target in group:
                candidates.append(_placeholder(target, response_hash, error or "OSM response unavailable"))
                report_rows.append({"entity_key": target["entity_key"], "pass": "ref:insee", "candidates": 0, "reason": error})
            continue
        nodes, ways, relations = _extract_elements(payload)
        pass_candidates, matched = _relation_candidates(
            group, relations, nodes, ways, response_hash or "unknown", match_method="insee_code_exact"
        )
        candidates.extend(pass_candidates)
        matched_keys = matched
        for target in group:
            if target["entity_key"] not in matched_keys:
                candidates.append(_placeholder(target, response_hash or "unknown", "no OSM relation with ref:INSEE"))
            report_rows.append(
                {
                    "entity_key": target["entity_key"],
                    "pass": "ref:insee",
                    "candidates": sum(1 for row in pass_candidates if row["entity_key"] == target["entity_key"]),
                    "reason": None,
                }
            )

    # Name fallback is deliberately retained as candidates, never auto-selected.
    exact_targets = {row["entity_key"] for row in candidates if row["status"] == "proposed"}
    for registry_key in OSM_ENTITY_SPECS:
        group = [
            row
            for row in targets
            if row["registry_key"] == registry_key and row["entity_key"] not in exact_targets
        ]
        if not group:
            continue
        labels = {row["entity_key"]: row["label"] for row in group}
        query = build_overpass_name_query(list(labels.values()), config.query_timeout)
        identities = [_target_identity(row) for row in group]
        payload, response_hash, error = _load_or_fetch_response(
            session=session,
            config=config,
            query=query,
            target_identities=identities,
            cog_version=cog_version,
            raw_dir=raw_dir,
            offline_raw_dir=offline_raw_dir,
            offline=offline,
            cache_first=cache_first,
            retry_failed_errors=retry_failed_errors,
            legacy_name=f"overpass_ref_name_{registry_key}.json",
            request_kind="name",
        )
        if payload is None:
            for target in group:
                candidates.append(_placeholder(target, response_hash, error or "OSM name response unavailable"))
            continue
        nodes, ways, relations = _extract_elements(payload)
        threshold = config.name_match_threshold
        pass_candidates, matched = _relation_candidates(
            group,
            relations,
            nodes,
            ways,
            response_hash or "unknown",
            match_method="name_fuzzy",
            name_based=True,
            min_score=threshold,
        )
        candidates.extend(pass_candidates)
        for target in group:
            if target["entity_key"] not in matched:
                candidates.append(_placeholder(target, response_hash or "unknown", "no OSM name candidate above threshold"))

    # Curated element overrides are additional candidates, not implicit proof.
    for target in targets:
        element_ref = config.element_overrides.get(target["insee_code"])
        if element_ref is None or target["entity_key"] in exact_targets:
            continue
        element_type, element_id = parse_element_ref(element_ref)
        query = build_overpass_element_query(element_type, element_id, config.query_timeout)
        identities = [_target_identity(target)]
        payload, response_hash, error = _load_or_fetch_response(
            session=session,
            config=config,
            query=query,
            target_identities=identities,
            cog_version=cog_version,
            raw_dir=raw_dir,
            offline_raw_dir=offline_raw_dir,
            offline=offline,
            cache_first=cache_first,
            retry_failed_errors=retry_failed_errors,
            legacy_name=f"overpass_element_{element_type}_{element_id}.json",
            request_kind="element",
        )
        if payload is None:
            candidates.append(_placeholder(target, response_hash, error or "OSM element response unavailable"))
            continue
        assembly = assemble_way_candidate(payload, element_type, element_id)
        candidates.append(
            _base_candidate(
                target,
                source_id=f"{element_type}/{element_id}",
                match_method="curated_element_exact",
                match_score=1.0,
                geometry=assembly.wkt if not assembly.issues else None,
                response_hash=response_hash or "unknown",
                status="incomplete" if assembly.issues or assembly.wkt is None else "proposed",
                review_reason="; ".join(assembly.issues) or None,
                component_id=f"{element_type}/{element_id}",
            )
        )

    # A target can occur in several passes.  Keep every distinct candidate;
    # only exact duplicate IDs are collapsed deterministically.
    unique = {row["candidate_id"]: row for row in candidates}
    candidates = [unique[key] for key in sorted(unique)]
    create_candidate_table(duckdb_connection, "osm_candidates")
    insert_candidates(duckdb_connection, candidates, "osm_candidates")
    output_path = write_candidate_parquet(
        duckdb_connection, output_dir / "contour_candidates_osm.parquet", "osm_candidates"
    )
    register_candidate_parquet(current_stored_data, OSM_CANDIDATES_REGISTRY_KEY, output_path)
    write_csv_atomic(
        output_dir / "acquisition_report.csv",
        ["entity_key", "pass", "candidates", "reason"],
        sorted(report_rows, key=lambda row: (row["entity_key"], row["pass"])),
    )
    logger.info(
        "OSM candidate acquisition: %d targets, %d candidates, output %s",
        len(targets),
        len(candidates),
        output_path,
    )
    return output_path
