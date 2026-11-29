import json
import logging
from collections.abc import Iterator
from itertools import pairwise
from pathlib import Path

import duckdb
import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

from ..acquisition.config import AcquisitionConfig
from ..acquisition.suppliers.overpass.config import OverpassSupplierConfig
from ..metadata import GeoParquetFileMetadata, InfoCurrentStoredData

logger = logging.getLogger(__name__)


OSM_ENTITY_SPECS: tuple[str, ...] = (
    "insee_departements",
    "insee_collectivites_outremer",
    "insee_districts",
    "insee_arrondissements_municipaux",
    "insee_communes",
)


def _new_session(overpass_config: OverpassSupplierConfig) -> requests.Session:
    retry_strategy = Retry(
        total=overpass_config.max_retries,
        backoff_factor=overpass_config.backoff_factor,
        status_forcelist=[408, 429, 500, 502, 503, 504],
        redirect=0,
        # Overpass is queried with POST; urllib3 does not retry POSTs
        # unless every method is allowed.
        allowed_methods=None,
    )
    adapter = HTTPAdapter(max_retries=retry_strategy)
    session = requests.Session()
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


def run_overpass_query(
    session: requests.Session,
    overpass_config: OverpassSupplierConfig,
    query: str,
) -> dict:
    """POST one query to the Overpass API and return the parsed JSON response.

    Raises RuntimeError when the endpoint keeps failing after the configured
    retries, or when the response is not the expected JSON document.
    """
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
    client-side. The rows that OSM cannot provide stay NULL — the step is
    still a LEFT JOIN enrichment.

    In offline mode, no network call is made: the raw responses cached in
    ``<output_dir>/raw`` (by a previous run of this step) or in the offline
    data directory (``<offline-data-directory>/overpass/``) are used when
    available, otherwise the entity keeps its NULL geometry.

    Args:
        duckdb_connection: Active DuckDB connection with the spatial
            extension loaded.
        acquisition_config: Acquisition configuration (``overpass`` section).
        current_stored_data: Registry of the currently stored datasets.
        output_dir: Directory where the enriched GeoParquet files are written
            (``08_processing``).
        offline: When True, only the cached raw responses are used.
        offline_raw_dir: Optional directory of pre-downloaded Overpass raw
            responses (``overpass_ref_insee_<prefix>.json`` files), used
            before the local run cache in offline mode.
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
    geometries_by_code: dict[str, str] = {}
    session = _new_session(overpass_config=overpass_config)
    for prefix, codes in sorted(codes_by_prefix.items()):
        raw_path = raw_dir / f"overpass_ref_insee_{prefix}.json"
        offline_raw_path = (
            offline_raw_dir / f"overpass_ref_insee_{prefix}.json"
            if offline_raw_dir is not None
            else None
        )
        if offline_raw_path is not None and offline_raw_path.is_file():
            logger.info(
                f"Offline mode: using the provided raw Overpass response "
                f"{offline_raw_path} for the prefix {prefix}"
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
            geometries_by_code[code] = wkt
            matched += 1
        logger.info(f"Prefix {prefix}: {matched}/{len(codes)} codes matched")

    # 3. Fill the NULL geometries of the active rows and export.
    duckdb_connection.execute(
        """
        CREATE OR REPLACE TEMPORARY TABLE osm_geometries (
            insee_code VARCHAR,
            geometry GEOMETRY('OGC:CRS84')
        )
        """
    )
    if geometries_by_code:
        duckdb_connection.executemany(
            "INSERT INTO osm_geometries VALUES (?, ST_GeomFromText(?))",
            list(geometries_by_code.items()),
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
        duckdb_connection.execute(
            f"""
            COPY (
                SELECT t.* REPLACE (
                    COALESCE(o.geometry, CAST(t.geometry AS GEOMETRY)) AS geometry
                )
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
                colnames=metadata.colnames,
            ),
        )

    still_missing = sum(
        len([code for code in codes if code not in geometries_by_code])
        for codes in missing_codes_by_key.values()
    )
    logger.info(
        f"OpenStreetMap geometry merge done: {len(geometries_by_code)} "
        f"geometries added, {still_missing} active entities still without "
        "geometry"
    )
