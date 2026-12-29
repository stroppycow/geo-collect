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
from .frugal_http import RemoteEndpointError, RemoteRequestError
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
from .qlever_fallback import (
    QleverRequest,
    build_qlever_element_query,
    build_qlever_name_query,
    build_qlever_ref_insee_query,
    convert_qlever_response,
    qlever_canonical_request,
    run_qlever_query,
)

logger = logging.getLogger(__name__)

OSM_CANDIDATES_REGISTRY_KEY = "contour_candidates_osm"


@dataclass(frozen=True)
class AssemblyResult:
    wkt: str | None
    issues: tuple[str, ...]


def _qlever_assembly_result(geometry: dict[str, Any]) -> AssemblyResult:
    """Assembly result of a QLever pre-assembled geometry.

    QLever serves relation contours as server-side assembled WKT: there are
    no members/ways/nodes to chain client-side.  A geometry osm2rdf does not
    flag complete — or absent, or not polygonal — stays in review instead of
    being exported as a plausible contour.
    """

    if not geometry.get("complete"):
        return AssemblyResult(None, ("QLever geometry is not flagged complete",))
    wkt = geometry.get("wkt")
    if not isinstance(wkt, str) or not wkt.strip():
        return AssemblyResult(None, ("QLever returned no geometry",))
    if not wkt.lstrip().upper().startswith(("POLYGON", "MULTIPOLYGON")):
        return AssemblyResult(None, (f"QLever geometry is not polygonal: {wkt[:40]}",))
    return AssemblyResult(wkt, ())


def assemble_relation_candidate(
    relation: dict[str, Any],
    nodes: dict[int, tuple[float, float]],
    ways: dict[int, list[int]],
) -> AssemblyResult:
    """Assemble a relation while reporting every incomplete member.

    The legacy assembler returns only WKT and logs skipped open chains.  A
    candidate must instead be marked incomplete: silently exporting the
    remaining polygon would turn incomplete OSM data into a plausible contour.

    QLever-converted relations carry their server-side assembled WKT under
    ``qlever_geometry`` instead of members: they short-circuit to
    :func:`_qlever_assembly_result`.
    """

    qlever_geometry = relation.get("qlever_geometry")
    if qlever_geometry is not None:
        return _qlever_assembly_result(qlever_geometry)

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
    # QLever-converted payload: the curated element carries its server-side
    # assembled WKT instead of members/ways/nodes.
    for element in parsed.get("elements", []):
        if (
            element.get("type") == element_type
            and element.get("id") == element_id
            and "qlever_geometry" in element
        ):
            return _qlever_assembly_result(element["qlever_geometry"])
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


def _qlever_cache_paths(
    *,
    qlever_config: Any,
    qlever_request: QleverRequest,
    target_identities: list[dict[str, Any]],
    cog_version: Any,
    raw_dir: Path,
) -> tuple[dict[str, Any], Path, Path]:
    """Cache identity of the QLever fallback response of one request.

    The identity is keyed by the QLever endpoint (``request_identity``
    includes it), so a QLever response never collides with the Overpass
    cache entry of the same logical request, and the manifest records the
    QLever provenance.
    """
    canonical = qlever_canonical_request(qlever_request)
    identities = request_identity(
        source="osm",
        endpoint=qlever_config.endpoint_url,
        request=canonical,
        targets=target_identities,
        cog_version=cog_version,
    )
    raw_path, manifest_path = cache_paths(raw_dir, identities["request_hash"])
    return canonical, raw_path, manifest_path


def _fetch_qlever_response(
    *,
    session: Any,
    qlever_config: Any,
    qlever_request: QleverRequest,
    target_identities: list[dict[str, Any]],
    cog_version: Any,
    raw_dir: Path,
) -> tuple[dict[str, Any], str | None]:
    """Query the QLever fallback endpoint, cache the raw SPARQL response and
    return ``(converted payload, response hash)``.

    The cached raw file is the genuine QLever SPARQL JSON document; the
    Overpass-style payload handed to the pipeline is derived from it on
    every use (cache hit or fresh fetch).
    """
    logger.info(
        "Querying the QLever fallback for %s (%s)",
        qlever_request.kind,
        qlever_config.endpoint_url,
    )
    raw_sparql = run_qlever_query(session, qlever_config, qlever_request.query)
    retrieved_at = utc_now_iso()
    canonical, raw_path, manifest_path = _qlever_cache_paths(
        qlever_config=qlever_config,
        qlever_request=qlever_request,
        target_identities=target_identities,
        cog_version=cog_version,
        raw_dir=raw_dir,
    )
    write_json_response(raw_path, raw_sparql, retrieved_at=retrieved_at)
    manifest = write_response_manifest(
        manifest_path,
        source="osm",
        endpoint=qlever_config.endpoint_url,
        canonical_request=canonical,
        targets=target_identities,
        cog_version=cog_version,
        raw_path=raw_path,
        retrieved_at=retrieved_at,
        provider="qlever",
    )
    return convert_qlever_response(qlever_request, raw_sparql), manifest["response_hash"]


def _load_cached_qlever_response(
    *,
    qlever_config: Any,
    qlever_request: QleverRequest,
    qlever_canonical: dict[str, Any],
    qlever_raw_path: Path,
    qlever_manifest_path: Path,
    target_identities: list[dict[str, Any]],
    cog_version: Any,
    qlever_offline_raw_dir: Path | None,
    request_kind: str,
) -> tuple[dict[str, Any], str | None] | None:
    """Serve a *current* QLever cache entry when one exists (cache-first).

    Only reached with ``qlever_cache_first`` (``--qlever-cache-first``).  The
    supplied QLever offline cache is consulted first, then the step cache.
    The ``cache`` command exports the QLever responses of step 08 under
    ``<dest>/qlever/`` (older caches keep them under ``<dest>/overpass/``);
    a previous working directory holds both in ``08_processing/raw/``.  A
    provided hit is copied into the step cache with a rebuilt manifest
    (supplied identity, original retrieval time, ``provider="qlever"``),
    exactly like a provided Overpass response.  Returns ``(payload,
    response_hash)`` with the Overpass-style conversion, or ``None`` when no
    current entry exists.
    """
    candidates: list[tuple[Path, Path, bool]] = []
    if qlever_offline_raw_dir is not None:
        qlever_identities = request_identity(
            source="osm",
            endpoint=qlever_config.endpoint_url,
            request=qlever_canonical,
            targets=target_identities,
            cog_version=cog_version,
        )
        provided_raw, provided_manifest = cache_paths(
            qlever_offline_raw_dir, qlever_identities["request_hash"]
        )
        candidates.append((provided_raw, provided_manifest, True))
    candidates.append((qlever_raw_path, qlever_manifest_path, False))

    for candidate_raw, candidate_manifest, from_provided in candidates:
        manifest = read_response_manifest(candidate_manifest)
        if not (
            manifest is not None
            and candidate_raw.is_file()
            and cached_response_is_current(
                manifest,
                source="osm",
                endpoint=qlever_config.endpoint_url,
                request=qlever_canonical,
                targets=target_identities,
                cog_version=cog_version,
            )
            and file_hash(candidate_raw) == manifest.get("response_hash")
        ):
            continue
        if from_provided:
            qlever_raw_path.parent.mkdir(parents=True, exist_ok=True)
            if candidate_raw.resolve() != qlever_raw_path.resolve():
                shutil.copy2(candidate_raw, qlever_raw_path)
            written_manifest = write_response_manifest(
                qlever_manifest_path,
                source="osm",
                endpoint=qlever_config.endpoint_url,
                canonical_request=qlever_canonical,
                targets=target_identities,
                cog_version=cog_version,
                raw_path=qlever_raw_path,
                response_schema_version=manifest.get("schema_version") or 1,
                retrieved_at=manifest.get("retrieved_at"),
                snapshot=manifest.get("snapshot"),
                provider="qlever",
            )
            logger.debug(
                "Reusing cached QLever %s response (cache-first)", request_kind
            )
            return (
                convert_qlever_response(
                    qlever_request, load_json_response(qlever_raw_path)
                ),
                file_hash_for_manifest(written_manifest),
            )
        logger.debug("Reusing cached QLever %s response (cache-first)", request_kind)
        return (
            convert_qlever_response(qlever_request, load_json_response(candidate_raw)),
            file_hash_for_manifest(manifest),
        )
    return None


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
    qlever_cache_first: bool = False,
    qlever_offline_raw_dir: Path | None = None,
    retry_failed_errors: bool = False,
    legacy_name: str | None = None,
    request_kind: str,
    source: str = "osm",
    qlever_config: Any = None,
    qlever_request: QleverRequest | None = None,
    overpass_degraded: bool = False,
) -> tuple[dict[str, Any] | None, str | None, str | None, bool, bool]:
    """Load a current cache entry, or fetch and cache one response.

    Failed acquisitions are negatively cached: an error manifest whose request,
    target and COG identities still match is reused instead of re-queried while
    it is younger than ``config.error_retry_after_seconds`` (``retry_failed_
    errors`` forces a fresh attempt).  The recorded error is never a response:
    callers keep treating it as an acquisition failure.

    Request pipeline:

    1. Overpass cache (the supplied offline cache first, then the step cache);
    2. QLever cache — with ``qlever_cache_first`` (``--qlever-cache-first``)
       only: the supplied QLever cache (``qlever_offline_raw_dir``, resolved
       to ``<dir>/qlever/`` or — older caches — the Overpass directory)
       first, then the step cache.  A current cached QLever response is
       served as-is (converted to the Overpass style) without any network
       access, and without degrading the run: a cache hit says nothing about
       the health of the Overpass endpoint;
    3. Overpass negative cache — request-level errors only;
    4. fresh Overpass query, unless ``overpass_degraded``: once the endpoint
       has proven unavailable in this run and the fallback took over, the run
       stays out of Overpass (the Overpass *cache* is still consulted in step
       1, so a cached Overpass response always beats a stale fallback one);
    5. QLever fallback stage, reached only on an Overpass *endpoint-level*
       failure (``RemoteEndpointError``) or in degraded mode: a cached QLever
       response is reused when its identity is current, else the SPARQL
       equivalent is queried.  An empty Overpass response or a request-level
       error (e.g. HTTP 400) never reaches this stage.

    Endpoint-level Overpass failures are never negatively cached (they say
    nothing about the request or its identity) and, when no fallback served
    the request, return ``(None, None, message, True, False)`` so the caller
    stops the rest of the batch (circuit breaker).  ``from_qlever`` marks
    every response served by the fallback *stage* (step 5) so the caller can
    degrade Overpass for the remainder of the run; a cache-first hit (step 2)
    never sets it.

    Returns ``(payload, response_hash, error, endpoint_error, from_qlever)``.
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

    use_qlever = (
        qlever_config is not None and qlever_request is not None and source == "osm"
    )
    qlever_canonical: dict[str, Any] | None = None
    qlever_raw_path: Path | None = None
    qlever_manifest_path: Path | None = None
    if use_qlever:
        qlever_canonical, qlever_raw_path, qlever_manifest_path = _qlever_cache_paths(
            qlever_config=qlever_config,
            qlever_request=qlever_request,  # type: ignore[arg-type]
            target_identities=target_identities,
            cog_version=cog_version,
            raw_dir=raw_dir,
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
                    False,
                    False,
                )
            logger.debug("Reusing cached %s response", request_kind)
            return (
                load_json_response(candidate_raw),
                file_hash_for_manifest(manifest),
                None,
                False,
                False,
            )

    if (
        qlever_cache_first
        and qlever_config is not None
        and qlever_request is not None
        and source == "osm"
        and qlever_canonical is not None
        and qlever_raw_path is not None
        and qlever_manifest_path is not None
    ):
        # Cache-first lookup (``--qlever-cache-first``): a current cached
        # QLever response is served before any Overpass network attempt.
        cached_qlever = _load_cached_qlever_response(
            qlever_config=qlever_config,
            qlever_request=qlever_request,
            qlever_canonical=qlever_canonical,
            qlever_raw_path=qlever_raw_path,
            qlever_manifest_path=qlever_manifest_path,
            target_identities=target_identities,
            cog_version=cog_version,
            # The dedicated QLever directory when the caller resolved one;
            # otherwise the supplied Overpass offline directory, which older
            # caches (and previous working directories) hold the QLever
            # responses in.
            qlever_offline_raw_dir=(
                qlever_offline_raw_dir
                if qlever_offline_raw_dir is not None
                else offline_raw_dir
            ),
            request_kind=request_kind,
        )
        if cached_qlever is not None:
            # Not a fallback service: the hit never degrades the run
            # (``from_qlever`` stays False), the usual pipeline fills the
            # misses.
            return cached_qlever[0], cached_qlever[1], None, False, False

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
                return None, None, recent_error, False, False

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
            return (
                load_json_response(raw_path),
                manifest["response_hash"],
                None,
                False,
                False,
            )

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
        return None, None, error, False, False

    overpass_failure: str | None = None
    payload: dict[str, Any] | None = None
    if not (use_qlever and overpass_degraded):
        # Fresh Overpass attempt (skipped in degraded mode, once the endpoint
        # has proven unavailable in this run and the fallback took over).
        logger.debug(
            "Querying Overpass for %s (%d target identities)",
            request_kind,
            len(target_identities),
        )
        try:
            payload = run_overpass_query(session, config, query)
        except RemoteEndpointError as error:
            # Endpoint-level failure: never negatively cached (the endpoint
            # health says nothing about this request).  The QLever fallback
            # stage below gets a chance; without one, the caller must stop
            # the rest of the batch.
            overpass_failure = str(error)
            logger.error(
                "Overpass endpoint unavailable for %s: %s",
                request_kind,
                overpass_failure,
            )
        except RemoteRequestError as error:
            # Request-level failure (e.g. HTTP 400): negatively cached like
            # any other acquisition error, never a fallback trigger.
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
            return None, None, message, False, False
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
            return None, None, message, False, False
        else:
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
            return payload, manifest["response_hash"], None, False, False

    if qlever_config is None or qlever_request is None or source != "osm":
        # No fallback configured: the endpoint-level failure stops the batch
        # (circuit breaker) without a negative cache entry.
        message = overpass_failure or "OSM endpoint unavailable"
        logger.error("OSM acquisition stopped for %s: %s", request_kind, message)
        return None, None, message, True, False

    # QLever fallback stage: reuse the cached fallback response when one is
    # current, else run the SPARQL equivalent of the request.
    if (
        qlever_manifest_path is not None
        and qlever_raw_path is not None
        and qlever_canonical is not None
    ):
        qlever_manifest = read_response_manifest(qlever_manifest_path)
        if (
            qlever_manifest is not None
            and qlever_raw_path.is_file()
            and cached_response_is_current(
                qlever_manifest,
                source="osm",
                endpoint=qlever_config.endpoint_url,
                request=qlever_canonical,
                targets=target_identities,
                cog_version=cog_version,
            )
        ):
            logger.debug(
                "Reusing cached QLever fallback response for %s", request_kind
            )
            raw_sparql = load_json_response(qlever_raw_path)
            return (
                convert_qlever_response(qlever_request, raw_sparql),
                file_hash_for_manifest(qlever_manifest),
                None,
                False,
                True,
            )
    try:
        payload, response_hash = _fetch_qlever_response(
            session=session,
            qlever_config=qlever_config,
            qlever_request=qlever_request,
            target_identities=target_identities,
            cog_version=cog_version,
            raw_dir=raw_dir,
        )
        logger.info(
            "QLever fallback acquired %s (%d target identities)",
            request_kind,
            len(target_identities),
        )
        return payload, response_hash, None, False, True
    except (RuntimeError, TimeoutError, OSError, ValueError) as qlever_error:
        message = (
            f"{overpass_failure}; QLever fallback failed: {qlever_error}"
            if overpass_failure
            else f"QLever fallback failed: {qlever_error}"
        )
        logger.error("OSM acquisition stopped for %s: %s", request_kind, message)
        return None, None, message, True, False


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
    qlever_cache_first: bool = False,
    qlever_offline_raw_dir: Path | None = None,
    retry_failed_errors: bool = False,
    cog_version: Any = None,
) -> Path:
    """Acquire and normalize all OSM candidates for active missing contours."""

    if qlever_cache_first and not acquisition_config.qlever.enabled:
        raise ValueError(
            "--qlever-cache-first requires the QLever fallback to be enabled "
            "(qlever.enabled: true in the acquisition config)"
        )

    output_dir.mkdir(parents=True, exist_ok=True)
    raw_dir = output_dir / "raw"
    raw_dir.mkdir(parents=True, exist_ok=True)
    catalog = load_entity_catalog(duckdb_connection, current_stored_data, include_identities=False)
    targets = _missing_active_targets(duckdb_connection, catalog)
    if cog_version is None:
        cog_version = stable_hash(source_file_hashes(catalog))
    config = acquisition_config.overpass
    qlever_config = (
        acquisition_config.qlever if acquisition_config.qlever.enabled else None
    )
    session = _new_session(config) if not offline else None
    candidates: list[dict[str, Any]] = []
    report_rows: list[dict[str, Any]] = []
    response_hash = "not-acquired"
    # Circuit breaker: once an endpoint-level failure reached both Overpass
    # and the QLever fallback (or no fallback is enabled), the rest of the
    # batch is not attempted — no manifest is written for untried requests,
    # so the next run queries them afresh.  ``overpass_degraded`` keeps the
    # run out of an Overpass endpoint that already proved unavailable once
    # the fallback took over; the Overpass cache is still consulted first.
    stop_reason: str | None = None
    overpass_degraded = False
    attempted_keys: set[str] = set()

    def qlever_request_for(kind: str, query: str, **extra: Any) -> QleverRequest | None:
        if qlever_config is None:
            return None
        return QleverRequest(kind=kind, query=query, **extra)

    # Exact INSEE-code pass, grouped by the same lightweight prefixes as the
    # legacy acquisition but indexed by the complete target set and query.
    by_prefix: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for target in targets:
        by_prefix[target["insee_code"][:3]].append(target)
    for prefix, group in sorted(by_prefix.items()):
        if stop_reason is not None:
            break
        group = sorted(group, key=lambda row: row["entity_key"])
        codes = sorted({row["insee_code"] for row in group})
        query = build_overpass_query(codes, config.query_timeout)
        identities = [_target_identity(row) for row in group]
        attempted_keys.update(row["entity_key"] for row in group)
        (
            payload,
            response_hash,
            error,
            endpoint_error,
            from_qlever,
        ) = _load_or_fetch_response(
            session=session,
            config=config,
            query=query,
            target_identities=identities,
            cog_version=cog_version,
            raw_dir=raw_dir,
            offline_raw_dir=offline_raw_dir,
            offline=offline,
            cache_first=cache_first,
            qlever_cache_first=qlever_cache_first,
            qlever_offline_raw_dir=qlever_offline_raw_dir,
            retry_failed_errors=retry_failed_errors,
            legacy_name=f"overpass_ref_insee_{prefix}.json",
            request_kind="ref:insee",
            qlever_config=qlever_config,
            qlever_request=qlever_request_for(
                "ref:insee", build_qlever_ref_insee_query(codes)
            ),
            overpass_degraded=overpass_degraded,
        )
        if from_qlever:
            overpass_degraded = True
        if payload is None:
            for target in group:
                candidates.append(_placeholder(target, response_hash, error or "OSM response unavailable"))
                report_rows.append({"entity_key": target["entity_key"], "pass": "ref:insee", "candidates": 0, "reason": error})
            if endpoint_error:
                stop_reason = error or "OSM endpoint unavailable"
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
        if stop_reason is not None:
            break
        group = [
            row
            for row in targets
            if row["registry_key"] == registry_key and row["entity_key"] not in exact_targets
        ]
        if not group:
            continue
        labels = {row["entity_key"]: row["label"] for row in group}
        names = list(labels.values())
        query = build_overpass_name_query(names, config.query_timeout)
        identities = [_target_identity(row) for row in group]
        attempted_keys.update(row["entity_key"] for row in group)
        (
            payload,
            response_hash,
            error,
            endpoint_error,
            from_qlever,
        ) = _load_or_fetch_response(
            session=session,
            config=config,
            query=query,
            target_identities=identities,
            cog_version=cog_version,
            raw_dir=raw_dir,
            offline_raw_dir=offline_raw_dir,
            offline=offline,
            cache_first=cache_first,
            qlever_cache_first=qlever_cache_first,
            qlever_offline_raw_dir=qlever_offline_raw_dir,
            retry_failed_errors=retry_failed_errors,
            legacy_name=f"overpass_ref_name_{registry_key}.json",
            request_kind="name",
            qlever_config=qlever_config,
            qlever_request=qlever_request_for("name", build_qlever_name_query(names)),
            overpass_degraded=overpass_degraded,
        )
        if from_qlever:
            overpass_degraded = True
        if payload is None:
            for target in group:
                candidates.append(_placeholder(target, response_hash, error or "OSM name response unavailable"))
            if endpoint_error:
                stop_reason = error or "OSM endpoint unavailable"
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
        if stop_reason is not None:
            break
        element_ref = config.element_overrides.get(target["insee_code"])
        if element_ref is None or target["entity_key"] in exact_targets:
            continue
        element_type, element_id = parse_element_ref(element_ref)
        query = build_overpass_element_query(element_type, element_id, config.query_timeout)
        identities = [_target_identity(target)]
        attempted_keys.add(target["entity_key"])
        (
            payload,
            response_hash,
            error,
            endpoint_error,
            from_qlever,
        ) = _load_or_fetch_response(
            session=session,
            config=config,
            query=query,
            target_identities=identities,
            cog_version=cog_version,
            raw_dir=raw_dir,
            offline_raw_dir=offline_raw_dir,
            offline=offline,
            cache_first=cache_first,
            qlever_cache_first=qlever_cache_first,
            qlever_offline_raw_dir=qlever_offline_raw_dir,
            retry_failed_errors=retry_failed_errors,
            legacy_name=f"overpass_element_{element_type}_{element_id}.json",
            request_kind="element",
            qlever_config=qlever_config,
            qlever_request=qlever_request_for(
                "element",
                build_qlever_element_query(element_type, element_id),
                element_type=element_type,
            ),
            overpass_degraded=overpass_degraded,
        )
        if from_qlever:
            overpass_degraded = True
        if payload is None:
            candidates.append(_placeholder(target, response_hash, error or "OSM element response unavailable"))
            if endpoint_error:
                stop_reason = error or "OSM endpoint unavailable"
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

    # Circuit-breaker sweep: targets whose requests were never attempted get
    # placeholders so the review queue still lists them.  No manifest was
    # written for them, so the next run queries them afresh.
    if stop_reason is not None:
        for target in targets:
            if target["entity_key"] not in attempted_keys:
                candidates.append(_placeholder(target, None, stop_reason))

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
