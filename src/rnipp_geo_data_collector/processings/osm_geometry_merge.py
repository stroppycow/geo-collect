import csv
import json
import logging
import re
from collections.abc import Iterator
from itertools import pairwise
from pathlib import Path
from typing import Any

import duckdb
import requests
from rapidfuzz import fuzz
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

from ..acquisition.config import AcquisitionConfig
from ..acquisition.suppliers.overpass.config import OverpassSupplierConfig
from ..metadata import (
    GeoParquetFileMetadata,
    InfoCurrentStoredData,
    StringColumnDataType,
)
from ..utils.labels import normalize_label
from .frugal_http import RemoteEndpointError, post_with_policy

logger = logging.getLogger(__name__)


OSM_ENTITY_SPECS: tuple[str, ...] = (
    "insee_departements",
    "insee_collectivites_outremer",
    "insee_districts",
    "insee_circonscriptions",
    "insee_arrondissements_municipaux",
    "insee_communes",
)

# Expected OSM ``admin_level`` of the boundary relation of each COG entity
# type, used to disambiguate the candidates of the name fallback pass. The
# value is a hint, not a hard filter: a candidate with a different
# ``admin_level`` is still accepted (with a warning) when it is the only one
# above the similarity threshold.
EXPECTED_ADMIN_LEVEL_BY_ENTITY: dict[str, int | None] = {
    "insee_departements": 6,
    "insee_collectivites_outremer": 4,
    "insee_districts": 8,
    # The Wallis-et-Futuna territorial constituencies have no known OSM
    # admin_level convention: no preference hint.
    "insee_circonscriptions": None,
    "insee_arrondissements_municipaux": 9,
    "insee_communes": 8,
}


def _new_session(supplier_config: Any) -> requests.Session:
    """Build the HTTP session of an Overpass-compatible supplier.

    The Overpass supplier follows the frugal policy: retries are explicit in
    :func:`run_overpass_query` (paced and bounded), so no transparent
    urllib3 retry adapter is mounted.  Other Overpass-compatible suppliers
    (OpenHistoricalMap) keep the legacy transparent retry behavior.
    """
    session = requests.Session()
    if isinstance(supplier_config, OverpassSupplierConfig):
        return session
    retry_strategy = Retry(
        total=supplier_config.max_retries,
        backoff_factor=supplier_config.backoff_factor,
        status_forcelist=[408, 429, 500, 502, 503, 504],
        redirect=0,
        # These endpoints are queried with POST; urllib3 does not retry POSTs
        # unless every method is allowed.
        allowed_methods=None,
    )
    adapter = HTTPAdapter(max_retries=retry_strategy)
    session.mount("https://", adapter)
    session.mount("http://", adapter)
    return session


def build_overpass_query(codes: list[str], query_timeout: int) -> str:
    """Build a minimal Overpass QL query fetching the boundary relations of
    exactly the given INSEE codes (light query: the geometry of the relation
    members is assembled client-side, not server-side)."""
    codes_regex = "|".join(sorted(set(codes)))
    return (
        f"[out:json][timeout:{query_timeout}];"
        f'relation["ref:INSEE"~"^({codes_regex})$"];'
        "out body; >; out skel qt;"
    )


_REGEX_SPECIAL_CHARS = re.compile(r"[.^$*+?()\[\]{}|\\\"]")


def _escape_regex(name: str) -> str:
    """Escape only the regex-special characters of an OSM name for use in an
    anchored Overpass QL regex. Spaces, hyphens and accents are left as-is:
    the Overpass QL string parser handles backslash sequences, so the query
    must stay free of unnecessary backslashes."""
    return _REGEX_SPECIAL_CHARS.sub(lambda match: "\\" + match.group(0), name)


def _name_query_variants(label: str) -> set[str]:
    """Spellings of a COG label to match against the OSM ``name`` tag.

    The Overpass regex engine does not support the ``(?i)`` inline flag (the
    query is rejected with a static error), so the case-insensitive matching
    is done by enumerating the plausible spellings of the label: the original,
    its lowercase and uppercase forms, and the normalized form (accents
    stripped, punctuation turned into spaces) in its raw and title forms.
    """
    normalized = normalize_label(label)
    return {
        label,
        label.lower(),
        label.upper(),
        normalized,
        normalized.title(),
    }


def build_overpass_name_query(names: list[str], query_timeout: int) -> str:
    """Build a minimal Overpass QL query fetching the administrative boundary
    relations whose ``name`` tag exactly matches one of the spellings of the
    given labels.

    Name fallback pass: used for the INSEE codes for which no relation
    carrying a matching ``ref:INSEE`` tag was found. The regex is anchored so
    the query stays light; the disambiguation happens client-side.

    The Overpass regex engine rejects the ``(?i)`` inline flag (verified on
    the public instances), so the case/accent-insensitive matching is done by
    enumerating the label spellings with ``_name_query_variants``. Only the
    regex-special characters are escaped (not spaces or hyphens, which
    ``re.escape`` would escape): the Overpass QL string parser handles
    backslash sequences, so the query must stay free of unnecessary
    backslashes.
    """
    variants = set().union(*(_name_query_variants(name) for name in names))
    names_regex = "|".join(_escape_regex(name) for name in sorted(variants))
    return (
        f"[out:json][timeout:{query_timeout}];"
        f'relation["boundary"="administrative"]["name"~"^({names_regex})$"];'
        "out body; >; out skel qt;"
    )


_ELEMENT_REF_RE = re.compile(r"^(way|relation)/(\d+)$")


def parse_element_ref(element_ref: str) -> tuple[str, int]:
    """Parse a curated OSM element reference (``way/177945817`` or
    ``relation/123``) into its element type and numeric id.

    Raises a ``ValueError`` on malformed references and on element types
    that cannot carry an area geometry (nodes): a curated mapping is a
    configuration decision, so a malformed one must fail loudly instead of
    being silently skipped.
    """
    match = _ELEMENT_REF_RE.match(element_ref.strip())
    if match is None:
        raise ValueError(
            f"Invalid OSM element reference {element_ref!r} in "
            "'overpass.element_overrides': expected 'way/<id>' or "
            "'relation/<id>'"
        )
    return match.group(1), int(match.group(2))


def build_overpass_element_query(
    element_type: str,
    element_id: int,
    query_timeout: int,
) -> str:
    """Build a minimal Overpass QL query fetching a single OSM element by id
    (curated element matches): the element itself and its geometry members
    (the ``>`` recursion fetches the member ways/nodes of a relation, the
    nodes of a way)."""
    return (
        f"[out:json][timeout:{query_timeout}];"
        f"{element_type}({element_id});"
        "out body; >; out skel qt;"
    )


def run_overpass_query(
    session: requests.Session,
    overpass_config: Any,
    query: str,
) -> dict:
    """POST one query to the Overpass API and return the parsed JSON response.

    The Overpass supplier (``OverpassSupplierConfig``) follows the frugal
    policy: paced requests, one wait-and-retry on 429, bounded 5xx retries,
    fail-fast on connection errors/timeouts.  It raises
    :class:`~rnipp_geo_data_collector.processings.frugal_http.RemoteEndpointError`
    when the endpoint is unhealthy and
    :class:`~rnipp_geo_data_collector.processings.frugal_http.RemoteRequestError`
    when the request itself is at fault.  Other Overpass-compatible suppliers
    (OpenHistoricalMap) keep the legacy single-attempt behavior: the session
    carries the transparent urllib3 retries and failures are plain
    ``RuntimeError``/``TimeoutError``.
    """
    if isinstance(overpass_config, OverpassSupplierConfig):
        response = post_with_policy(
            session=session,
            url=overpass_config.endpoint_url,
            data={"data": query},
            headers={"User-Agent": overpass_config.user_agent},
            timeout=(
                overpass_config.connect_timeout,
                overpass_config.read_timeout,
            ),
            source_name="Overpass",
            min_request_interval_seconds=overpass_config.min_request_interval_seconds,
            rate_limit_wait_seconds=overpass_config.rate_limit_wait_seconds,
            server_error_max_retries=overpass_config.max_retries,
            backoff_factor=overpass_config.backoff_factor,
        )
        try:
            parsed = response.json()
        except ValueError as e:
            # A 200 with a non-JSON body is an endpoint health problem
            # (proxy error page…), not a fault of the request.
            raise RemoteEndpointError(
                f"Overpass returned a non-JSON response: {response.text[:200]}"
            ) from e
    else:
        try:
            response = session.post(
                url=overpass_config.endpoint_url,
                data={"data": query},
                headers={"User-Agent": overpass_config.user_agent},
                timeout=(
                    overpass_config.connect_timeout,
                    overpass_config.read_timeout,
                ),
            )
        except requests.exceptions.Timeout as e:
            raise TimeoutError(f"Timeout occurred while querying Overpass: {e}") from e
        except requests.exceptions.RequestException as e:
            raise RuntimeError(f"Request error while querying Overpass: {e}") from e
        if response.status_code != 200:
            raise RuntimeError(
                f"HTTP error while querying Overpass: {response.status_code} - "
                f"{response.text[:200]}"
            )
        try:
            parsed = response.json()
        except ValueError as e:
            raise RuntimeError(
                f"Overpass returned a non-JSON response: {response.text[:200]}"
            ) from e
    remark = parsed.get("remark")
    if remark is not None:
        logger.warning(f"Overpass remark in the response: {remark}")
    return parsed


def _chain_way_segments(segments: list[list[int]]) -> Iterator[list[int]]:
    """Join way node-id sequences end-to-end into rings (or open chains when
    the data is incomplete). Ways are reversed or appended as needed."""
    remaining = [list(s) for s in segments if len(s) >= 2]
    while remaining:
        ring = remaining.pop()
        while ring[0] != ring[-1]:
            extension_found = False
            for i, segment in enumerate(remaining):
                if segment[-1] == ring[0]:
                    ring = segment[:-1] + ring
                elif segment[0] == ring[-1]:
                    ring = ring + segment[1:]
                elif segment[0] == ring[0]:
                    ring = segment[::-1][:-1] + ring
                elif segment[-1] == ring[-1]:
                    ring = ring + segment[::-1][1:]
                else:
                    continue
                remaining.pop(i)
                extension_found = True
                break
            if not extension_found:
                break
        yield ring


def _point_in_ring(point: tuple[float, float], ring: list[tuple[float, float]]) -> bool:
    """Ray-casting test: is the point inside the ring (assumed closed)?"""
    x, y = point
    inside = False
    for (x1, y1), (x2, y2) in pairwise(ring):
        if (y1 > y) != (y2 > y):
            x_intersection = x1 + (y - y1) * (x2 - x1) / (y2 - y1)
            if x_intersection > x:
                inside = not inside
    return inside


def _ring_area(ring: list[tuple[float, float]]) -> float:
    """Unsigned shoelace area of a ring (used to pick the smallest containing
    shell when assigning inner rings)."""
    area = 0.0
    for (x1, y1), (x2, y2) in pairwise(ring):
        area += x1 * y2 - x2 * y1
    return abs(area) / 2.0


def _rings_to_wkt(
    outer_rings: list[list[tuple[float, float]]],
    inner_rings: list[list[tuple[float, float]]],
) -> str | None:
    """Assemble closed rings into a POLYGON / MULTIPOLYGON WKT string.

    Each inner ring is attached to the smallest outer ring containing it.
    Returns None when no usable polygon can be built.
    """
    polygons: list[list[list[tuple[float, float]]]] = [
        [outer] for outer in outer_rings if len(outer) >= 4
    ]
    if not polygons:
        return None
    for inner in inner_rings:
        if len(inner) < 4:
            continue
        test_point = inner[0]
        containing = [
            polygon for polygon in polygons if _point_in_ring(test_point, polygon[0])
        ]
        if not containing:
            logger.warning(
                "An inner ring could not be assigned to an outer ring; skipped"
            )
            continue
        min(containing, key=lambda polygon: _ring_area(polygon[0])).append(inner)
    wkt_polygons = []
    for polygon in polygons:
        rings_txt = ",".join(
            "(" + ",".join(f"{x} {y}" for x, y in ring) + ")" for ring in polygon
        )
        wkt_polygons.append(f"({rings_txt})")
    if len(wkt_polygons) == 1:
        return f"POLYGON{wkt_polygons[0]}"
    return f"MULTIPOLYGON({','.join(wkt_polygons)})"


def assemble_relation_geometry(
    relation: dict,
    nodes: dict[int, tuple[float, float]],
    ways: dict[int, list[int]],
) -> str | None:
    """Assemble the WKT geometry of an OSM boundary relation from its way
    members (roles outer/inner) and the node coordinates of the response.

    Returns None when the relation has no usable boundary geometry.
    """
    outer_segments: list[list[int]] = []
    inner_segments: list[list[int]] = []
    for member in relation.get("members", []):
        if member.get("type") != "way":
            # 'subarea'/'land_area' relation members and label/admin_centre
            # nodes carry no boundary geometry.
            continue
        role = member.get("role")
        if role not in ("", "outer", "inner"):
            # Non-boundary way members (e.g. an 'admin_centre' way) carry no
            # contour.
            continue
        way_nodes = ways.get(member["ref"])
        if way_nodes is None:
            logger.warning(f"Missing member way {member['ref']} in the response")
            continue
        if role == "inner":
            inner_segments.append(way_nodes)
        else:
            outer_segments.append(way_nodes)

    def to_coords(node_ids: list[int]) -> list[tuple[float, float]] | None:
        coords: list[tuple[float, float]] = []
        for node_id in node_ids:
            coord = nodes.get(node_id)
            if coord is None:
                logger.warning("Missing member node coordinates in the response")
                return None
            coords.append(coord)
        return coords

    outer_rings = [
        coords
        for ring in _chain_way_segments(outer_segments)
        if (coords := to_coords(ring)) is not None
    ]
    inner_rings = [
        coords
        for ring in _chain_way_segments(inner_segments)
        if (coords := to_coords(ring)) is not None
    ]
    closed_outer = [ring for ring in outer_rings if ring[0] == ring[-1]]
    open_outer = [ring for ring in outer_rings if ring[0] != ring[-1]]
    for ring in open_outer:
        logger.warning(
            f"An outer chain could not be closed "
            f"({len(ring)} points, ends {ring[0]} -> {ring[-1]}); skipped"
        )
    closed_inner = [ring for ring in inner_rings if ring[0] == ring[-1]]
    return _rings_to_wkt(closed_outer, closed_inner)


def assemble_element_geometry(
    parsed: dict,
    element_type: str,
    element_id: int,
) -> str | None:
    """Assemble the WKT geometry of a curated OSM element fetched by id.

    For a way, the element must be a closed way (an area): its nodes form a
    single outer ring. For a relation, the members are assembled exactly as
    in the automatic passes. Returns None (with a warning) when no usable
    geometry can be built from the response.
    """
    nodes, ways, relations = _extract_elements(parsed)
    if element_type == "way":
        way_nodes = ways.get(element_id)
        if way_nodes is None:
            logger.warning(
                f"Curated element way/{element_id} is missing from the "
                "Overpass response"
            )
            return None
        if way_nodes[0] != way_nodes[-1]:
            logger.warning(
                f"Curated element way/{element_id} is not a closed way; it "
                "cannot form an area"
            )
            return None
        coords: list[tuple[float, float]] = []
        for node_id in way_nodes:
            coord = nodes.get(node_id)
            if coord is None:
                logger.warning(
                    f"Curated element way/{element_id}: missing node "
                    f"{node_id} coordinates in the Overpass response"
                )
                return None
            coords.append(coord)
        return _rings_to_wkt([coords], [])
    relation = relations.get(element_id)
    if relation is None:
        logger.warning(
            f"Curated element relation/{element_id} is missing from the "
            "Overpass response"
        )
        return None
    return assemble_relation_geometry(relation=relation, nodes=nodes, ways=ways)


def get_missing_active_codes(
    duckdb_connection: duckdb.DuckDBPyConnection,
    source_path: Path,
) -> list[str]:
    """INSEE codes of the currently valid rows (end_date IS NULL) of a COG
    table that have no geometry after the Admin Express merge (step 07)."""
    rows = duckdb_connection.execute(
        f"""
        SELECT insee_code
        FROM read_parquet('{source_path.resolve()!s}')
        WHERE end_date IS NULL AND geometry IS NULL
        ORDER BY insee_code
        """
    ).fetchall()
    return [row[0] for row in rows]


def get_missing_active_labels(
    duckdb_connection: duckdb.DuckDBPyConnection,
    source_path: Path,
    codes: list[str],
) -> dict[str, str]:
    """COG labels of the given INSEE codes, among the currently valid rows
    (end_date IS NULL) without geometry of a step-07 table. Used by the name
    fallback pass to query Overpass by name."""
    rows = duckdb_connection.execute(
        f"""
        SELECT insee_code, label
        FROM read_parquet('{source_path.resolve()!s}')
        WHERE end_date IS NULL AND geometry IS NULL
          AND list_contains(?, insee_code)
        """,
        [codes],
    ).fetchall()
    return {row[0]: row[1] for row in rows}


def _extract_elements(
    parsed: dict,
) -> tuple[dict[int, tuple[float, float]], dict[int, list[int]], dict[int, dict]]:
    nodes: dict[int, tuple[float, float]] = {}
    ways: dict[int, list[int]] = {}
    relations: dict[int, dict] = {}
    for element in parsed.get("elements", []):
        if element.get("type") == "node":
            nodes[element["id"]] = (element["lon"], element["lat"])
        elif element.get("type") == "way":
            ways[element["id"]] = element.get("nodes", [])
        elif element.get("type") == "relation":
            relations[element["id"]] = element
    return nodes, ways, relations


def _select_relation_for_code(
    relations_by_code: dict[str, list[dict]],
    code: str,
) -> dict | None:
    candidates = relations_by_code.get(code, [])
    if not candidates:
        return None
    administrative = [
        relation
        for relation in candidates
        if relation.get("tags", {}).get("boundary") == "administrative"
    ]
    if administrative:
        return administrative[0]
    if len(candidates) > 1:
        logger.warning(
            f"Several OSM relations carry ref:INSEE={code} and none is an "
            "administrative boundary; the first one is used"
        )
    return candidates[0]


def _select_relation_by_name(
    label: str,
    candidates: list[dict],
    *,
    threshold: float,
    expected_admin_level: int | None,
) -> dict | None:
    """Select the best boundary relation for a COG label among the candidates
    of the name fallback pass.

    Candidates are scored with ``rapidfuzz.fuzz.ratio`` on the normalized
    names; only the scores ≥ ``threshold`` are considered. When
    ``expected_admin_level`` is given, the candidates whose ``admin_level``
    tag matches win over the others; among equals, the highest score wins.
    The decision is logged for auditability; returns None when no candidate
    passes the threshold.
    """
    target = normalize_label(label)
    scored: list[tuple[float, bool, dict]] = []
    for relation in candidates:
        tags = relation.get("tags", {})
        name = tags.get("name")
        if not isinstance(name, str):
            continue
        score = fuzz.ratio(target, normalize_label(name))
        if score < threshold:
            continue
        admin_match = expected_admin_level is not None and tags.get(
            "admin_level"
        ) == str(expected_admin_level)
        scored.append((score, admin_match, relation))
    if not scored:
        logger.warning(
            f"Name fallback: no OSM candidate above the threshold {threshold:g} "
            f'for "{label}" ({len(candidates)} candidate(s)); it keeps a NULL '
            "geometry"
        )
        return None
    scored.sort(key=lambda item: (item[1], item[0]), reverse=True)
    score, admin_match, relation = scored[0]
    relation_id = relation.get("id")
    name = relation.get("tags", {}).get("name")
    if admin_match:
        logger.info(
            f'Name fallback: "{label}" matched OSM relation {relation_id} '
            f'"{name}" (score {score:.0f}, admin_level matches the expected '
            f"{expected_admin_level})"
        )
    elif expected_admin_level is None:
        # No admin_level preference for this entity type: the match itself is
        # the expected outcome, it is not a warning.
        logger.info(
            f'Name fallback: "{label}" matched OSM relation {relation_id} '
            f'"{name}" (score {score:.0f})'
        )
    else:
        logger.warning(
            f'Name fallback: "{label}" matched OSM relation {relation_id} '
            f'"{name}" (score {score:.0f}) but its admin_level does not match '
            f"the expected {expected_admin_level} for this entity type"
        )
    return relation


def _load_or_query_name_response(
    session: requests.Session,
    overpass_config: OverpassSupplierConfig,
    registry_key: str,
    names: list[str],
    raw_dir: Path,
    offline: bool,
    offline_raw_dir: Path | None,
) -> dict | None:
    """Load the cached name fallback Overpass response of an entity type, or
    query Overpass when neither the offline directory nor the step cache has
    one and the run is not offline.

    Returns the parsed response, or None when no response is available (in
    offline mode without cache): the name fallback is then skipped and the
    concerned entities keep their NULL geometry.
    """
    cache_name = f"overpass_ref_name_{registry_key}.json"
    offline_raw_path = (
        offline_raw_dir / cache_name if offline_raw_dir is not None else None
    )
    if offline_raw_path is not None and offline_raw_path.is_file():
        logger.info(
            f"Using the provided raw Overpass response {offline_raw_path} "
            f"(offline data directory) for the name fallback of {registry_key}"
        )
        return json.loads(offline_raw_path.read_text(encoding="utf-8"))
    raw_path = raw_dir / cache_name
    if raw_path.is_file():
        logger.info(
            f"Using the cached Overpass response {raw_path} for the name "
            f"fallback of {registry_key}"
        )
        return json.loads(raw_path.read_text(encoding="utf-8"))
    if offline:
        logger.warning(
            f"Offline mode and no cached Overpass response for the name "
            f"fallback of {registry_key}: the concerned entities keep a NULL "
            "geometry"
        )
        return None
    query = build_overpass_name_query(names, overpass_config.query_timeout)
    logger.info(
        f"Querying Overpass by name for {len(set(names))} labels ({registry_key})"
    )
    try:
        parsed = run_overpass_query(
            session=session, overpass_config=overpass_config, query=query
        )
    except (RuntimeError, TimeoutError) as e:
        logger.error(
            f"Failed to query Overpass for the name fallback of {registry_key}: {e}"
        )
        return None
    raw_path.write_text(json.dumps(parsed), encoding="utf-8")
    return parsed


def _load_or_query_element_response(
    session: requests.Session,
    overpass_config: OverpassSupplierConfig,
    element_type: str,
    element_id: int,
    raw_dir: Path,
    offline: bool,
    offline_raw_dir: Path | None,
) -> dict | None:
    """Load the cached Overpass response of a curated element, or query
    Overpass when neither the offline directory nor the step cache has one
    and the run is not offline.

    Returns the parsed response, or None when no response is available (in
    offline mode without cache): the curated match is then skipped and the
    concerned entity keeps its NULL geometry.
    """
    cache_name = f"overpass_element_{element_type}_{element_id}.json"
    offline_raw_path = (
        offline_raw_dir / cache_name if offline_raw_dir is not None else None
    )
    if offline_raw_path is not None and offline_raw_path.is_file():
        logger.info(
            f"Using the provided raw Overpass response {offline_raw_path} "
            f"(offline data directory) for the curated element "
            f"{element_type}/{element_id}"
        )
        return json.loads(offline_raw_path.read_text(encoding="utf-8"))
    raw_path = raw_dir / cache_name
    if raw_path.is_file():
        logger.info(
            f"Using the cached Overpass response {raw_path} for the curated "
            f"element {element_type}/{element_id}"
        )
        return json.loads(raw_path.read_text(encoding="utf-8"))
    if offline:
        logger.warning(
            f"Offline mode and no cached Overpass response for the curated "
            f"element {element_type}/{element_id}: the concerned entity keeps "
            "a NULL geometry"
        )
        return None
    query = build_overpass_element_query(
        element_type, element_id, overpass_config.query_timeout
    )
    logger.info(
        f"Querying Overpass for the curated element {element_type}/{element_id}"
    )
    try:
        parsed = run_overpass_query(
            session=session, overpass_config=overpass_config, query=query
        )
    except (RuntimeError, TimeoutError) as e:
        logger.error(
            f"Failed to query Overpass for the curated element "
            f"{element_type}/{element_id}: {e}"
        )
        return None
    raw_path.write_text(json.dumps(parsed), encoding="utf-8")
    return parsed


def write_geometry_coverage_report(
    duckdb_connection: duckdb.DuckDBPyConnection,
    output_dir: Path,
    final_paths: dict[str, Path],
) -> None:
    """Write the geometry coverage report of the step-08 outputs.

    For every currently valid row (``end_date IS NULL``) of the five entity
    tables, the source of its contour is recorded — read from the
    ``geometry_source`` column of the exported files (the single source of
    truth): ``osm`` when the geometry was filled by this step (``ref:INSEE``
    pass, name fallback or curated element match), ``adminexpress`` when it
    comes from step 07, ``none`` (NULL column value) when the entity still
    has no contour. The report is written to
    ``<output_dir>/geometry_coverage.csv`` and a summary is logged; a missing
    contour never fails the run.

    Args:
        duckdb_connection: Active DuckDB connection with the spatial
            extension loaded.
        output_dir: Directory of the step outputs (``08_processing``).
        final_paths: Registry key → path of the exported GeoParquet file of
            each entity table.
    """
    report_path = output_dir / "geometry_coverage.csv"
    rows: list[dict[str, str]] = []
    totals = {"adminexpress": 0, "osm": 0, "none": 0}
    missing: list[str] = []
    for registry_key, parquet_path in final_paths.items():
        entity = registry_key.removeprefix("insee_")
        query_rows = duckdb_connection.execute(
            f"""
            SELECT insee_code, label, start_date, geometry_source
            FROM read_parquet('{parquet_path.resolve()!s}')
            WHERE end_date IS NULL
            ORDER BY insee_code
            """
        ).fetchall()
        counts = {"adminexpress": 0, "osm": 0, "none": 0}
        for insee_code, label, start_date, geometry_source in query_rows:
            source = geometry_source if geometry_source is not None else "none"
            if source == "none":
                missing.append(f"{entity} {insee_code} ({label})")
            counts[source] += 1
            rows.append(
                {
                    "entity": entity,
                    "insee_code": insee_code,
                    "label": label,
                    "start_date": start_date,
                    "geometry_source": source,
                }
            )
        for source, count in counts.items():
            totals[source] += count
        logger.info(
            f"{entity}: {len(query_rows)} active entities — "
            f"{counts['adminexpress']} adminexpress, {counts['osm']} osm, "
            f"{counts['none']} none"
        )
    with open(report_path, mode="w", newline="", encoding="utf-8") as report_file:
        writer = csv.DictWriter(
            report_file,
            fieldnames=[
                "entity",
                "insee_code",
                "label",
                "start_date",
                "geometry_source",
            ],
        )
        writer.writeheader()
        writer.writerows(rows)
    if missing:
        preview = ", ".join(missing[:50])
        suffix = f" (+{len(missing) - 50} more)" if len(missing) > 50 else ""
        logger.warning(
            f"Active entities still without geometry ({len(missing)}): "
            f"{preview}{suffix}"
        )
    logger.info(
        f"Coverage report written to {report_path}: {len(rows)} active "
        f"entities — {totals['adminexpress']} adminexpress, {totals['osm']} "
        f"osm, {totals['none']} none"
    )


def merge_osm_geometry(
    duckdb_connection: duckdb.DuckDBPyConnection,
    acquisition_config: AcquisitionConfig,
    current_stored_data: InfoCurrentStoredData,
    output_dir: Path,
    offline: bool = False,
    offline_raw_dir: Path | None = None,
) -> None:
    """Fill the contours that Admin Express COG does not cover with the
    OpenStreetMap boundary relations (Overpass API, ODbL data).

    Targets only the currently valid rows (``end_date IS NULL``) left with a
    NULL geometry by step 07 (e.g. the COMs and communes of Polynésie
    française, Nouvelle-Calédonie, Wallis-et-Futuna, the TAAF districts…).
    The missing INSEE codes are grouped by 3-digit prefix and one light
    Overpass query per prefix selects the relations by ``ref:INSEE``
    (``out body; >; out skel qt;``); the member ways are chained into rings
    client-side. The codes for which no ``ref:INSEE`` tag was found get a
    second chance: one light Overpass query per entity type selects the
    administrative boundary relations whose name matches one of the
    spellings of the missing labels (case and accent variants are enumerated
    client-side, the Overpass regex engine rejecting the ``(?i)`` flag), and
    the best candidate above ``OverpassSupplierConfig.name_match_threshold``
    — preferring the ``admin_level`` expected for the entity type — fills the
    geometry. A few entities are not mapped in OSM as administrative
    boundaries at all (e.g. the Île des Faisans, a condominium islet mapped
    as ``place=islet``): ``OverpassSupplierConfig.element_overrides`` maps
    their INSEE code to an explicit OSM element (``way/<id>`` or
    ``relation/<id>``), fetched by id — only the pairing is curated, the
    geometry still comes from OSM. The rows that OSM cannot provide stay
    NULL — the step is still a LEFT JOIN enrichment.

    Every response is looked up in the offline data directory
    (``<offline-data-directory>/overpass/``) first, then in the step cache
    (``<output_dir>/raw``, written by a previous run of this step), then —
    when ``offline`` is False — queried online (the fresh response is cached
    for the next runs). When ``offline`` is True (strict offline mode), no
    network call is made and a missing response leaves the concerned
    entities with a NULL geometry.

    Whatever the outcome, the step maintains a ``geometry_source`` column on
    every exported row (``osm`` when this step filled the geometry,
    ``adminexpress`` when it comes from step 07, NULL when there is no
    contour) and an ``osm_id`` column carrying the OSM element reference
    (``relation/<id>`` or ``way/<id>``) of the contour this step filled —
    NULL on every other row (the id is read from the same Overpass
    responses, never fetched additionally) — and writes a geometry coverage
    report
    (``<output_dir>/geometry_coverage.csv``) derived from it: for every
    currently valid row, the source of its contour (``adminexpress``, ``osm``
    or ``none``). A missing contour never fails the run.

    Args:
        duckdb_connection: Active DuckDB connection with the spatial
            extension loaded.
        acquisition_config: Acquisition configuration (``overpass`` section).
        current_stored_data: Registry of the currently stored datasets.
        output_dir: Directory where the enriched GeoParquet files are written
            (``08_processing``).
        offline: When True, only the cached raw responses are used (no
            network call). When False, the responses missing from the offline
            data directory and the step cache are queried online.
        offline_raw_dir: Optional directory of pre-downloaded Overpass raw
            responses (``overpass_ref_insee_<prefix>.json``,
            ``overpass_ref_name_<entity>.json`` and
            ``overpass_element_<type>_<id>.json`` files), consulted before
            the step cache when provided (strict offline and cache-first
            modes).
    """
    logger.info(
        "Filling the missing Admin Express COG geometries with OpenStreetMap "
        "boundary relations (Overpass API)"
    )
    output_dir.mkdir(parents=True, exist_ok=True)
    raw_dir = output_dir / "raw"
    raw_dir.mkdir(parents=True, exist_ok=True)

    overpass_config = acquisition_config.overpass

    # 1. Collect the missing active codes and group them by 3-digit prefix.
    missing_codes_by_key: dict[str, list[str]] = {}
    for registry_key in OSM_ENTITY_SPECS:
        metadata = current_stored_data.get_data(key=registry_key)
        if not isinstance(metadata, GeoParquetFileMetadata):
            raise TypeError(
                f"The metadata for the {registry_key} table is not a "
                "GeoParquetFileMetadata (is step 07 registered?)"
            )
        missing_codes_by_key[registry_key] = get_missing_active_codes(
            duckdb_connection=duckdb_connection, source_path=metadata.path
        )
    all_missing_codes = sorted(
        {code for codes in missing_codes_by_key.values() for code in codes}
    )
    codes_by_prefix: dict[str, list[str]] = {}
    for code in all_missing_codes:
        codes_by_prefix.setdefault(code[:3], []).append(code)
    logger.info(
        f"{len(all_missing_codes)} active entities without geometry to look "
        f"up in OpenStreetMap, grouped in {len(codes_by_prefix)} Overpass "
        f"queries (prefixes: {sorted(codes_by_prefix)})"
    )

    # 2. One light Overpass query per 3-digit prefix, geometry assembled
    #    client-side.
    # code -> (WKT geometry, OSM element reference "<type>/<id>"), filled by
    # the three passes below.
    osm_fills_by_code: dict[str, tuple[str, str]] = {}
    session = _new_session(supplier_config=overpass_config)
    for prefix, codes in sorted(codes_by_prefix.items()):
        raw_path = raw_dir / f"overpass_ref_insee_{prefix}.json"
        offline_raw_path = (
            offline_raw_dir / f"overpass_ref_insee_{prefix}.json"
            if offline_raw_dir is not None
            else None
        )
        if offline_raw_path is not None and offline_raw_path.is_file():
            logger.info(
                f"Using the provided raw Overpass response {offline_raw_path} "
                f"(offline data directory) for the prefix {prefix}"
            )
            parsed = json.loads(offline_raw_path.read_text(encoding="utf-8"))
        elif raw_path.is_file():
            logger.info(f"Using the cached Overpass response {raw_path}")
            parsed = json.loads(raw_path.read_text(encoding="utf-8"))
        elif offline:
            logger.warning(
                f"Offline mode and no cached Overpass response for the codes "
                f"{codes}: they keep a NULL geometry"
            )
            continue
        else:
            query = build_overpass_query(
                codes=codes, query_timeout=overpass_config.query_timeout
            )
            logger.info(
                f"Querying Overpass for the INSEE codes {codes} (prefix {prefix})"
            )
            try:
                parsed = run_overpass_query(
                    session=session, overpass_config=overpass_config, query=query
                )
            except (RuntimeError, TimeoutError) as e:
                logger.error(f"Failed to query Overpass for the codes {codes}: {e}")
                continue
            raw_path.write_text(json.dumps(parsed), encoding="utf-8")

        nodes, ways, relations = _extract_elements(parsed)
        relations_by_code: dict[str, list[dict]] = {}
        for relation in relations.values():
            code = relation.get("tags", {}).get("ref:INSEE")
            if isinstance(code, str):
                relations_by_code.setdefault(code, []).append(relation)
        matched = 0
        for code in codes:
            relation = _select_relation_for_code(
                relations_by_code=relations_by_code, code=code
            )
            if relation is None:
                logger.warning(
                    f"No OSM relation with ref:INSEE={code}; it keeps a NULL geometry"
                )
                continue
            wkt = assemble_relation_geometry(relation=relation, nodes=nodes, ways=ways)
            if wkt is None:
                logger.warning(
                    f"The OSM relation ref:INSEE={code} has no usable "
                    "boundary geometry; it keeps a NULL geometry"
                )
                continue
            osm_fills_by_code[code] = (wkt, f"relation/{relation['id']}")
            matched += 1
        logger.info(f"Prefix {prefix}: {matched}/{len(codes)} codes matched")

    # 2b. Name fallback: for the codes still missing after the ref:INSEE
    #     pass, one light Overpass query per entity type selects the
    #     administrative boundary relations by name; the best candidate
    #     above the similarity threshold (and matching the expected
    #     admin_level when possible) fills the geometry.
    for registry_key in OSM_ENTITY_SPECS:
        still_missing_codes = [
            code
            for code in missing_codes_by_key[registry_key]
            if code not in osm_fills_by_code
        ]
        if not still_missing_codes:
            continue
        metadata = current_stored_data.get_data(key=registry_key)
        if not isinstance(metadata, GeoParquetFileMetadata):
            raise TypeError(
                f"The metadata for the {registry_key} table is not a "
                "GeoParquetFileMetadata (is step 07 registered?)"
            )
        if not any(colname.name == "label" for colname in metadata.colnames):
            logger.warning(
                f"Name fallback skipped for {registry_key}: the table has no "
                "'label' column to query Overpass by name"
            )
            continue
        labels = get_missing_active_labels(
            duckdb_connection=duckdb_connection,
            source_path=metadata.path,
            codes=still_missing_codes,
        )
        if not labels:
            continue
        logger.info(
            f"Name fallback: {len(still_missing_codes)} codes still missing "
            f"after the ref:INSEE matching ({registry_key}), querying "
            f"Overpass by name for {len(labels)} labels"
        )
        parsed = _load_or_query_name_response(
            session=session,
            overpass_config=overpass_config,
            registry_key=registry_key,
            names=list(labels.values()),
            raw_dir=raw_dir,
            offline=offline,
            offline_raw_dir=offline_raw_dir,
        )
        if parsed is None:
            continue
        nodes, ways, relations = _extract_elements(parsed)
        relations_by_name: dict[str, list[dict]] = {}
        for relation in relations.values():
            name = relation.get("tags", {}).get("name")
            if isinstance(name, str):
                relations_by_name.setdefault(normalize_label(name), []).append(relation)
        for code, label in sorted(labels.items()):
            candidates = relations_by_name.get(normalize_label(label), [])
            relation = _select_relation_by_name(
                label,
                candidates,
                threshold=overpass_config.name_match_threshold,
                expected_admin_level=EXPECTED_ADMIN_LEVEL_BY_ENTITY.get(registry_key),
            )
            if relation is None:
                continue
            wkt = assemble_relation_geometry(relation=relation, nodes=nodes, ways=ways)
            if wkt is None:
                logger.warning(
                    f"Name fallback: the relation matched for {code} "
                    f'("{label}") has no usable boundary geometry; it keeps '
                    "a NULL geometry"
                )
                continue
            osm_fills_by_code[code] = (wkt, f"relation/{relation['id']}")

    # 2c. Curated element matches: a few entities are not mapped in OSM as
    #     administrative boundaries at all (e.g. the Île des Faisans, a
    #     condominium islet mapped as place=islet). element_overrides maps
    #     their INSEE code to an explicit OSM element, fetched by id; only
    #     the pairing is curated, the geometry still comes from OSM.
    for code, element_ref in sorted(overpass_config.element_overrides.items()):
        # parse_element_ref raises on a malformed reference: a curation typo
        # must fail the run loudly, even for an entry that would be skipped.
        element_type, element_id = parse_element_ref(element_ref)
        if code in osm_fills_by_code:
            logger.info(
                f"Curated override for {code} ignored: the code was already "
                "matched by the automatic passes"
            )
            continue
        if code not in all_missing_codes:
            logger.warning(
                f"Curated override for {code} ignored: the code is not among "
                "the active entities without geometry (unknown code, or the "
                "entity does not lack a contour)"
            )
            continue
        parsed = _load_or_query_element_response(
            session=session,
            overpass_config=overpass_config,
            element_type=element_type,
            element_id=element_id,
            raw_dir=raw_dir,
            offline=offline,
            offline_raw_dir=offline_raw_dir,
        )
        if parsed is None:
            continue
        wkt = assemble_element_geometry(parsed, element_type, element_id)
        if wkt is None:
            continue
        element = next(
            (
                candidate
                for candidate in parsed.get("elements", [])
                if candidate.get("type") == element_type
                and candidate.get("id") == element_id
            ),
            None,
        )
        tags = element.get("tags", {}) if element else {}
        tag_summary = ", ".join(
            f"{key}={tags[key]}"
            for key in ("place", "name", "name:fr", "admin_level")
            if isinstance(tags.get(key), str)
        )
        osm_fills_by_code[code] = (wkt, f"{element_type}/{element_id}")
        logger.info(
            f"Curated element match: {code} -> {element_type}/{element_id}"
            + (f" ({tag_summary})" if tag_summary else "")
            + " filled the geometry"
        )

    # 3. Fill the NULL geometries of the active rows and export.
    final_paths: dict[str, Path] = {}
    duckdb_connection.execute(
        """
        CREATE OR REPLACE TEMPORARY TABLE osm_geometries (
            insee_code VARCHAR,
            geometry GEOMETRY('OGC:CRS84'),
            osm_id VARCHAR
        )
        """
    )
    if osm_fills_by_code:
        duckdb_connection.executemany(
            "INSERT INTO osm_geometries VALUES (?, ST_GeomFromText(?), ?)",
            [(code, wkt, osm_id) for code, (wkt, osm_id) in osm_fills_by_code.items()],
        )
        invalid = duckdb_connection.execute(
            "SELECT count(*) FROM osm_geometries WHERE NOT ST_IsValid(geometry)"
        ).fetchone()
        if invalid is not None and invalid[0] > 0:
            logger.warning(f"{invalid[0]} OSM geometries are not OGC-valid")

    for registry_key in OSM_ENTITY_SPECS:
        metadata = current_stored_data.get_data(key=registry_key)
        if not isinstance(metadata, GeoParquetFileMetadata):
            raise TypeError(
                f"The metadata for the {registry_key} table is not a "
                "GeoParquetFileMetadata (is step 07 registered?)"
            )
        output_parquet_path = output_dir / metadata.path.name
        final_paths[registry_key] = output_parquet_path
        duckdb_connection.execute(
            f"""
            COPY (
                SELECT t.* REPLACE (
                    COALESCE(o.geometry, CAST(t.geometry AS GEOMETRY)) AS geometry,
                    CASE
                        WHEN o.geometry IS NOT NULL THEN 'osm'
                        ELSE t.geometry_source
                    END AS geometry_source
                ),
                o.osm_id AS osm_id
                FROM read_parquet('{metadata.path.resolve()!s}') t
                LEFT JOIN osm_geometries o
                    ON t.insee_code = o.insee_code AND t.end_date IS NULL
                ORDER BY t.insee_code, t.start_date
            )
            TO '{output_parquet_path.resolve()!s}'
            (FORMAT PARQUET)
            """
        )
        filled = duckdb_connection.execute(
            f"""
            SELECT count(*)
            FROM read_parquet('{output_parquet_path.resolve()!s}')
            WHERE end_date IS NULL AND geometry IS NOT NULL
            """
        ).fetchone()
        logger.info(
            f"{registry_key}: written to {output_parquet_path}, "
            f"{filled[0] if filled is not None else '?'} currently valid rows "
            "with a geometry"
        )
        current_stored_data.replace_data(
            key=registry_key,
            value=GeoParquetFileMetadata(
                path=output_parquet_path,
                colnames=[
                    *metadata.colnames,
                    StringColumnDataType(name="osm_id"),
                ],
            ),
        )

    # 4. Coverage report: source of the contour of every active entity, read
    # from the geometry_source column written by the export above.
    write_geometry_coverage_report(
        duckdb_connection=duckdb_connection,
        output_dir=output_dir,
        final_paths=final_paths,
    )

    still_missing = sum(
        len([code for code in codes if code not in osm_fills_by_code])
        for codes in missing_codes_by_key.values()
    )
    logger.info(
        f"OpenStreetMap geometry merge done: {len(osm_fills_by_code)} "
        f"geometries added, {still_missing} active entities still without "
        "geometry"
    )
