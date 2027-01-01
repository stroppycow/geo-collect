from __future__ import annotations

import csv
import json
import tempfile
import unittest
from pathlib import Path
from typing import Any
from unittest.mock import patch

import duckdb

from rnipp_geo_data_collector.acquisition.config import AcquisitionConfig
from rnipp_geo_data_collector.contours.acquisition import (
    AUTO_ATTEMPTED_AT,
    cache_paths,
    request_identity,
    write_response_manifest,
)
from rnipp_geo_data_collector.contours.entities import (
    CHAIN_REGISTRY_KEYS,
    load_entity_catalog,
    source_file_hashes,
)
from rnipp_geo_data_collector.contours.model import make_candidate, stable_hash
from rnipp_geo_data_collector.contours.resolution import resolve_contour_candidates
from rnipp_geo_data_collector.contours.store import (
    create_candidate_table,
    insert_candidates,
    register_candidate_parquet,
    sql_string,
    write_candidate_parquet,
)
from rnipp_geo_data_collector.metadata import (
    DateColumnDataType,
    GeoCSVFileMetadata,
    GeometryColumnDataType,
    GeoParquetFileMetadata,
    InfoCurrentStoredData,
    StringColumnDataType,
)
from rnipp_geo_data_collector.processings import recursive_commune_contours as module
from rnipp_geo_data_collector.processings.french_commune_candidates import (
    VORONOI_AREA_RELATIVE_TOLERANCE,
    VORONOI_AREA_TOLERANCE_M2,
    VORONOI_OVERLAP_TOLERANCE_M2,
    _geometry_bbox,
    _place_query,
)
from rnipp_geo_data_collector.processings.recursive_commune_contours import (
    RECURSIVE_VORONOI_MATCH_METHOD,
    RECURSIVE_VORONOI_REGISTRY_KEY,
    _plan_recursive_voronoi,
    build_recursive_commune_contours,
)

IDENTITY_KEYS = ("insee_pays", "insee_territoire")
COLUMNS = (
    "uri",
    "insee_code",
    "label",
    "start_date",
    "end_date",
    "start_event_uri",
    "end_event_uri",
)
TARGET_WKT = "POLYGON((0 48,2 48,2 49,0 49,0 48))"
TARGET_KEY = "insee_communes|uri/target"
ALPHA_KEY = "insee_communes|uri/alpha"
BETA_KEY = "insee_communes|uri/beta"
GAMMA_KEY = "insee_communes|uri/gamma"

# Two OSM place nodes inside the target envelope, one per predecessor.
NODES = {
    "Alpha": {"node_id": 101, "lon": 0.5, "lat": 48.5, "ref": "P1"},
    "Beta": {"node_id": 102, "lon": 1.5, "lat": 48.5, "ref": "P2"},
}


def _cog_row(
    uri: str,
    code: str,
    label: str,
    start: str,
    end: str | None,
    start_event: str,
    end_event: str,
) -> dict[str, str | None]:
    return {
        "uri": uri,
        "insee_code": code,
        "label": label,
        "start_date": start,
        "end_date": end,
        "start_event_uri": start_event,
        "end_event_uri": end_event,
    }


def make_fusion_registry(
    root: Path,
    connection: duckdb.DuckDBPyConnection,
    *,
    target_wkt: str = TARGET_WKT,
    predecessors: tuple[tuple[str, str, str], ...] = (
        ("uri/alpha", "P1", "Alpha"),
        ("uri/beta", "P2", "Beta"),
    ),
) -> InfoCurrentStoredData:
    """Build a registry with one qualified commune fusion and no seed evidence.

    The target is active (its step-07 Admin Express geometry resolves it at
    rule R0); the predecessors are historical rows without any geometry, so
    they reach rule R4 with no candidate at all.
    """

    registry = InfoCurrentStoredData()
    commune_rows = [
        _cog_row(uri, code, label, "1943-01-01", "1973-01-01", "", "event/fusion")
        for uri, code, label in predecessors
    ]
    commune_rows.append(
        _cog_row("uri/target", "T", "Omega", "1973-01-01", None, "event/fusion", "")
    )
    columns = [
        StringColumnDataType("uri"),
        StringColumnDataType("insee_code"),
        StringColumnDataType("label"),
        DateColumnDataType("start_date", "%Y-%m-%d"),
        DateColumnDataType("end_date", "%Y-%m-%d"),
        StringColumnDataType("start_event_uri"),
        StringColumnDataType("end_event_uri"),
    ]
    for key in (*CHAIN_REGISTRY_KEYS, *IDENTITY_KEYS):
        path = root / f"{key}.csv"
        rows = (
            commune_rows
            if key == "insee_communes"
            else [
                _cog_row(
                    f"uri/dummy-{key}",
                    f"D-{key}",
                    f"Dummy {key}",
                    "2020-01-01",
                    None,
                    "",
                    "",
                )
            ]
        )
        with path.open("w", encoding="utf-8", newline="") as stream:
            writer = csv.writer(stream)
            writer.writerow(COLUMNS)
            for row in rows:
                writer.writerow([row[column] for column in COLUMNS])
        metadata = GeoCSVFileMetadata(path, True, ",", "utf-8", columns)
        registry.add_data(key, metadata)
        registry.add_data(f"cog_input_{key}", metadata)

    for key in CHAIN_REGISTRY_KEYS:
        original = registry.get_data(key)
        if not isinstance(original, GeoCSVFileMetadata):
            raise TypeError(f"Expected CSV metadata for {key}")
        parquet = root / f"{key}_step07.parquet"
        if key == "insee_communes":
            geometry = f"""CASE
                WHEN uri = 'uri/target'
                THEN ST_SetCRS(ST_GeomFromText({sql_string(target_wkt)}), 'OGC:CRS84')
                ELSE NULL END"""
        else:
            geometry = "CAST(NULL AS GEOMETRY)"
        source = "CASE WHEN uri = 'uri/target' THEN 'adminexpress' ELSE NULL END"
        connection.execute(
            f"""
            COPY (
                SELECT *, {geometry} AS geometry, {source} AS geometry_source
                FROM ({original.get_duckdb_sql_import_query()})
            ) TO '{parquet}' (FORMAT PARQUET)
            """
        )
        parquet_metadata = GeoParquetFileMetadata(
            parquet,
            original.colnames
            + [
                GeometryColumnDataType("geometry"),
                StringColumnDataType("geometry_source"),
            ],
        )
        registry.replace_data(key, parquet_metadata)
        registry.add_data(f"cog_step07_{key}", parquet_metadata)
    return registry


def _fake_acquire(nodes_by_label: dict[str, dict[str, Any]]) -> Any:
    """Return a stand-in for the acquisition, inserting the given OSM nodes.

    The fake reproduces the real function's contract: it recreates the
    ``fc_place_candidates`` table (empty when no node matches) and returns
    the per-plan error mapping.
    """

    def fake(
        connection: duckdb.DuckDBPyConnection,
        catalog: Any,
        requests: Any,
        acquisition_config: Any,
        **kwargs: Any,
    ) -> dict[str, str]:
        connection.execute("DROP TABLE IF EXISTS fc_place_candidates")
        connection.execute(
            """
            CREATE TEMPORARY TABLE fc_place_candidates (
                plan_id VARCHAR,
                source_key VARCHAR,
                node_id BIGINT,
                name VARCHAR,
                ref_insee VARCHAR,
                lon DOUBLE,
                lat DOUBLE,
                response_hash VARCHAR
            )
            """
        )
        rows: list[tuple[Any, ...]] = []
        for request in requests:
            for source in request.sources:
                node = nodes_by_label.get(str(source.get("label")))
                if node is None:
                    continue
                rows.append(
                    (
                        request.plan_id,
                        str(source["entity_key"]),
                        node["node_id"],
                        str(source["label"]),
                        node["ref"],
                        node["lon"],
                        node["lat"],
                        "fake-response-hash",
                    )
                )
        if rows:
            connection.executemany(
                "INSERT INTO fc_place_candidates VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                rows,
            )
        return {}

    return fake


# --- Synthetic Grand-Aigueblanche chain (rules R0-R5, end to end) ---

AIGUEBLANCHE_GA_WKT = "POLYGON((0 0,6 0,6 2,0 2,0 0))"
AIGUEBLANCHE_LAV_WKT = "POLYGON((6 0,8 0,8 2,6 2,6 0))"
AIGUEBLANCHE_LB_WKT = "POLYGON((0 0,2 0,2 2,0 2,0 0))"
AIGUEBLANCHE_SO_WKT = "POLYGON((2 0,4 0,4 2,2 2,2 0))"
AIGUEBLANCHE_A72_WKT = "POLYGON((4 0,8 0,8 2,4 2,4 0))"

# uri, insee_code, label, start, end, start_event, end_event.  The 73003
# lineage is contiguous (1943 -> 1971 -> 1972 -> 1988 -> 2019 -> active).
# Les Avanchers (73024, 1943-1972) and Les Avanchers-Valmorel (73024,
# 1988-active) deliberately reuse the real INSEE code after an interruption:
# code reuse is a diagnostic only and must never disqualify the qualified
# events that identify the entities by URI.
AIGUEBLANCHE_ROWS = (
    ("uri/a43", "73003", "Aigueblanche-1943", "1943-01-01", "1971-04-22", "", "event/e1"),
    ("uri/bc", "73004", "Bellecombe", "1943-01-01", "1971-04-22", "", "event/e1"),
    ("uri/gc", "73005", "Grand-Coeur", "1943-01-01", "1971-04-22", "", "event/e1"),
    ("uri/vg", "73006", "Villargerel", "1943-01-01", "1971-04-22", "", "event/e1"),
    (
        "uri/a71",
        "73003",
        "Aigueblanche-1971",
        "1971-04-22",
        "1972-07-18",
        "event/e1",
        "event/e2",
    ),
    ("uri/la", "73024", "Les Avanchers", "1943-01-01", "1972-07-18", "", "event/e2"),
    (
        "uri/a72",
        "73003",
        "Aigueblanche-1972",
        "1972-07-18",
        "1988-01-01",
        "event/e2",
        "event/e3",
    ),
    (
        "uri/a88",
        "73003",
        "Aigueblanche",
        "1988-01-01",
        "2019-01-01",
        "event/e3",
        "event/e4",
    ),
    (
        "uri/lav",
        "73024",
        "Les Avanchers-Valmorel",
        "1988-01-01",
        None,
        "event/e3",
        "",
    ),
    ("uri/lb", "73020", "Le Bois", "1943-01-01", "2019-01-01", "", "event/e4"),
    ("uri/so", "73021", "Saint-Oyen", "1943-01-01", "2019-01-01", "", "event/e4"),
    ("uri/ga", "73050", "Grand-Aigueblanche", "2019-01-01", None, "event/e4", ""),
)

AIGUEBLANCHE_KEYS = {
    uri: f"insee_communes|{uri}" for uri, *_ in AIGUEBLANCHE_ROWS
}
GA_KEY = AIGUEBLANCHE_KEYS["uri/ga"]
LAV_KEY = AIGUEBLANCHE_KEYS["uri/lav"]
LB_KEY = AIGUEBLANCHE_KEYS["uri/lb"]
SO_KEY = AIGUEBLANCHE_KEYS["uri/so"]
A88_KEY = AIGUEBLANCHE_KEYS["uri/a88"]
A72_KEY = AIGUEBLANCHE_KEYS["uri/a72"]
LA_KEY = AIGUEBLANCHE_KEYS["uri/la"]
A71_KEY = AIGUEBLANCHE_KEYS["uri/a71"]
A43_KEY = AIGUEBLANCHE_KEYS["uri/a43"]
BC_KEY = AIGUEBLANCHE_KEYS["uri/bc"]
GC_KEY = AIGUEBLANCHE_KEYS["uri/gc"]
VG_KEY = AIGUEBLANCHE_KEYS["uri/vg"]

# One unique OSM seed per rule-R4 predecessor, strictly inside the partition
# target.  Labels are distinct per entity so the fake acquisition cannot
# confuse the two Aigueblanche generations.
AIGUEBLANCHE_NODES = {
    # Event/e2: Les Avanchers and Aigueblanche-1971 split A72.
    "Les Avanchers": {"node_id": 201, "lon": 5.0, "lat": 1.0, "ref": "73024"},
    "Aigueblanche-1971": {"node_id": 202, "lon": 7.0, "lat": 1.0, "ref": "73003"},
    # Event/e1: the four 1943 communes split the Aigueblanche-1971 cell.
    "Aigueblanche-1943": {"node_id": 203, "lon": 6.5, "lat": 0.5, "ref": "73003"},
    "Bellecombe": {"node_id": 204, "lon": 7.5, "lat": 0.5, "ref": "73004"},
    "Grand-Coeur": {"node_id": 205, "lon": 6.5, "lat": 1.5, "ref": "73005"},
    "Villargerel": {"node_id": 206, "lon": 7.5, "lat": 1.5, "ref": "73006"},
}

AIGUEBLANCHE_PERIODS = {
    "uri/la": "1943-01-01/1972-07-18",
    "uri/a71": "1971-04-22/1972-07-18",
    "uri/a43": "1943-01-01/1971-04-22",
    "uri/bc": "1943-01-01/1971-04-22",
    "uri/gc": "1943-01-01/1971-04-22",
    "uri/vg": "1943-01-01/1971-04-22",
}
AIGUEBLANCHE_TARGETS = {
    "uri/la": A72_KEY,
    "uri/a71": A72_KEY,
    "uri/a43": A71_KEY,
    "uri/bc": A71_KEY,
    "uri/gc": A71_KEY,
    "uri/vg": A71_KEY,
}
AIGUEBLANCHE_EVENTS = {
    "uri/la": "event/e2",
    "uri/a71": "event/e2",
    "uri/a43": "event/e1",
    "uri/bc": "event/e1",
    "uri/gc": "event/e1",
    "uri/vg": "event/e1",
}
AIGUEBLANCHE_SEED_IDS = {
    "uri/la": "node/201",
    "uri/a71": "node/202",
    "uri/a43": "node/203",
    "uri/bc": "node/204",
    "uri/gc": "node/205",
    "uri/vg": "node/206",
}
AIGUEBLANCHE_E2_EDGES = [[A71_KEY, A72_KEY], [LA_KEY, A72_KEY]]
AIGUEBLANCHE_E1_EDGES = [
    [A43_KEY, A71_KEY],
    [BC_KEY, A71_KEY],
    [GC_KEY, A71_KEY],
    [VG_KEY, A71_KEY],
]


def make_aigueblanche_registry(
    root: Path, connection: duckdb.DuckDBPyConnection
) -> InfoCurrentStoredData:
    """Build the registry of the synthetic Grand-Aigueblanche chain.

    Twelve commune rows mirror the real 1943-2019 fusion history: four 1943
    communes fuse into Aigueblanche-1971 (event/e1); Les Avanchers and
    Aigueblanche-1971 fuse into A72 (event/e2); A72 divides into A88 and Les
    Avanchers-Valmorel (event/e3); Le Bois, Saint-Oyen and A88 fuse into the
    active Grand-Aigueblanche (event/e4).

    Only the two active terminals carry a step-07 Admin Express geometry
    (rule R0).  Le Bois and Saint-Oyen carry rule-R1 associated evidence in a
    step-09 candidate Parquet.  Every other entity must be resolved by rules
    R1-R5 alone, and no entity may reach the review queue.
    """

    registry = InfoCurrentStoredData()
    commune_rows = [
        _cog_row(uri, code, label, start, end, start_event, end_event)
        for uri, code, label, start, end, start_event, end_event in AIGUEBLANCHE_ROWS
    ]
    columns = [
        StringColumnDataType("uri"),
        StringColumnDataType("insee_code"),
        StringColumnDataType("label"),
        DateColumnDataType("start_date", "%Y-%m-%d"),
        DateColumnDataType("end_date", "%Y-%m-%d"),
        StringColumnDataType("start_event_uri"),
        StringColumnDataType("end_event_uri"),
    ]
    for key in (*CHAIN_REGISTRY_KEYS, *IDENTITY_KEYS):
        path = root / f"{key}.csv"
        rows = (
            commune_rows
            if key == "insee_communes"
            else [
                _cog_row(
                    f"uri/dummy-{key}",
                    f"D-{key}",
                    f"Dummy {key}",
                    "2020-01-01",
                    None,
                    "",
                    "",
                )
            ]
        )
        with path.open("w", encoding="utf-8", newline="") as stream:
            writer = csv.writer(stream)
            writer.writerow(COLUMNS)
            for row in rows:
                writer.writerow([row[column] for column in COLUMNS])
        metadata = GeoCSVFileMetadata(path, True, ",", "utf-8", columns)
        registry.add_data(key, metadata)
        registry.add_data(f"cog_input_{key}", metadata)

    active_geometry = (
        ("uri/ga", AIGUEBLANCHE_GA_WKT),
        ("uri/lav", AIGUEBLANCHE_LAV_WKT),
    )
    for key in CHAIN_REGISTRY_KEYS:
        original = registry.get_data(key)
        if not isinstance(original, GeoCSVFileMetadata):
            raise TypeError(f"Expected CSV metadata for {key}")
        parquet = root / f"{key}_step07.parquet"
        if key == "insee_communes":
            branches = " ".join(
                f"WHEN uri = {sql_string(uri)} "
                f"THEN ST_SetCRS(ST_GeomFromText({sql_string(wkt)}), 'OGC:CRS84')"
                for uri, wkt in active_geometry
            )
            geometry = f"CASE {branches} ELSE NULL END"
            source = (
                "CASE WHEN uri IN ('uri/ga', 'uri/lav') "
                "THEN 'adminexpress' ELSE NULL END"
            )
        else:
            geometry = "CAST(NULL AS GEOMETRY)"
            source = "CAST(NULL AS VARCHAR)"
        connection.execute(
            f"""
            COPY (
                SELECT *, {geometry} AS geometry, {source} AS geometry_source
                FROM ({original.get_duckdb_sql_import_query()})
            ) TO '{parquet}' (FORMAT PARQUET)
            """
        )
        parquet_metadata = GeoParquetFileMetadata(
            parquet,
            original.colnames
            + [
                GeometryColumnDataType("geometry"),
                StringColumnDataType("geometry_source"),
            ],
        )
        registry.replace_data(key, parquet_metadata)
        registry.add_data(f"cog_step07_{key}", parquet_metadata)

    # Rule-R1 evidence: the step-09 shape of the Admin Express associated
    # contour for the two predecessors of the active terminal.  It is never
    # accepted on its own; the associated-predecessor deduction produces the
    # target-period candidate that is.
    catalog = load_entity_catalog(connection, registry)
    entities = {
        row["uri"]: row
        for row in catalog.rows
        if row["registry_key"] == "insee_communes"
    }
    evidence = []
    for uri, wkt, cleabs in (
        ("uri/lb", AIGUEBLANCHE_LB_WKT, "cleabs/le-bois"),
        ("uri/so", AIGUEBLANCHE_SO_WKT, "cleabs/saint-oyen"),
    ):
        entity = entities[uri]
        evidence.append(
            make_candidate(
                {
                    "entity_uri": uri,
                    "entity_key": entity["entity_key"],
                    "entity_type": entity["entity_type"],
                    "cog_row_hash": entity["cog_row_hash"],
                    "source_entity_key": entity["insee_code"],
                    "source": "adminexpress_associee_ou_deleguee",
                    "source_id": cleabs,
                    "source_period": "current",
                    "match_method": "adminexpress_associated_exact",
                    "match_score": 1.0,
                    "status": "proposed",
                    "geometry": wkt,
                    "derivation": "adminexpress_associated_current",
                    "review_key": entity["entity_key"],
                    "source_snapshot": f"snapshot/{cleabs}",
                    "source_hash": f"response/{cleabs}",
                    "approximation": False,
                    "component_id": cleabs,
                    "review_reason": (
                        "Admin Express associated contour; evidence for rule R1 "
                        "(associated predecessor of an active terminal)"
                    ),
                }
            )
        )
    create_candidate_table(connection, "contour_candidates")
    insert_candidates(connection, evidence)
    evidence_path = write_candidate_parquet(
        connection,
        root / "09_processing" / "contour_candidates_french_communes.parquet",
    )
    register_candidate_parquet(
        registry, "contour_candidates_french_communes", evidence_path
    )
    return registry


class RecursiveCommuneContourTests(unittest.TestCase):
    def setUp(self) -> None:
        self.temporary = tempfile.TemporaryDirectory()
        self.root = Path(self.temporary.name)
        self.connection = duckdb.connect()
        try:
            self.connection.load_extension("spatial")
        except duckdb.Error as error:
            self.connection.close()
            self.temporary.cleanup()
            self.skipTest(f"DuckDB spatial extension unavailable: {error}")
        self.connection.execute("SET geometry_always_xy = true")

    def tearDown(self) -> None:
        self.connection.close()
        self.temporary.cleanup()

    def _catalog_keys(self, registry: InfoCurrentStoredData) -> dict[str, str]:
        catalog = load_entity_catalog(self.connection, registry)
        return {
            row["uri"]: row["entity_key"]
            for row in catalog.rows
            if row["registry_key"] == "insee_communes"
        }

    def test_plan_requires_resolved_target_and_silent_predecessors(self) -> None:
        registry = make_fusion_registry(self.root, self.connection)
        catalog = load_entity_catalog(self.connection, registry)

        # Unresolved target: rules R1-R3 must run first.
        self.assertEqual(_plan_recursive_voronoi(catalog, [], {}), [])

        # Resolved target with two wholly silent predecessors: one plan.
        # The resolved target must carry its candidate row.
        target_candidate = {
            "candidate_id": "c-target",
            "entity_key": TARGET_KEY,
            "geometry_hash": "h-target",
        }
        plans = _plan_recursive_voronoi(
            catalog, [target_candidate], {TARGET_KEY: "c-target"}
        )
        self.assertEqual(len(plans), 1)
        plan = plans[0]
        self.assertEqual(plan.target_key, TARGET_KEY)
        self.assertEqual(plan.event_uri, "event/fusion")
        self.assertEqual(
            {row["entity_key"] for row in plan.unknown_sources},
            {ALPHA_KEY, BETA_KEY},
        )
        self.assertEqual(plan.reserved_candidate_ids, ())
        self.assertTrue(plan.plan_id)
        # The plan identity is deterministic.
        again = _plan_recursive_voronoi(
            catalog, [target_candidate], {TARGET_KEY: "c-target"}
        )
        self.assertEqual(again[0].plan_id, plan.plan_id)

        # Any candidate on an unknown predecessor leaves it to R1/R2/review.
        blocked = _plan_recursive_voronoi(
            catalog,
            [
                target_candidate,
                {"candidate_id": "c-alpha", "entity_key": ALPHA_KEY, "geometry_hash": "h"},
            ],
            {TARGET_KEY: "c-target"},
        )
        self.assertEqual(blocked, [])

        # A single unknown predecessor is rule R2's exact-difference job.
        single = _plan_recursive_voronoi(
            catalog,
            [
                target_candidate,
                {"candidate_id": "c-alpha", "entity_key": ALPHA_KEY, "geometry_hash": "h"},
            ],
            {TARGET_KEY: "c-target", ALPHA_KEY: "c-alpha"},
        )
        self.assertEqual(single, [])

        # Human-decision-blocked predecessors block the partition.
        self.assertEqual(
            _plan_recursive_voronoi(
                catalog,
                [target_candidate],
                {TARGET_KEY: "c-target"},
                blocked_targets=[ALPHA_KEY],
            ),
            [],
        )

    def test_plan_reserves_known_predecessor_contours(self) -> None:
        registry = make_fusion_registry(
            self.root,
            self.connection,
            predecessors=(
                ("uri/alpha", "P1", "Alpha"),
                ("uri/beta", "P2", "Beta"),
                ("uri/gamma", "P3", "Gamma"),
            ),
        )
        catalog = load_entity_catalog(self.connection, registry)
        plans = _plan_recursive_voronoi(
            catalog,
            [
                {
                    "candidate_id": "c-target",
                    "entity_key": TARGET_KEY,
                    "geometry_hash": "h-target",
                },
                {
                    "candidate_id": "c-gamma",
                    "entity_key": GAMMA_KEY,
                    "geometry_hash": "h-gamma",
                },
            ],
            {TARGET_KEY: "c-target", GAMMA_KEY: "c-gamma"},
        )
        self.assertEqual(len(plans), 1)
        self.assertEqual(plans[0].reserved_candidate_ids, ("c-gamma",))
        self.assertEqual(
            {row["entity_key"] for row in plans[0].unknown_sources},
            {ALPHA_KEY, BETA_KEY},
        )

    def test_recursive_voronoi_exports_validated_candidates(self) -> None:
        registry = make_fusion_registry(self.root, self.connection)
        output = self.root / "09_processing"
        with patch.object(
            module, "_acquire_place_candidates", _fake_acquire(NODES)
        ):
            candidate_path = build_recursive_commune_contours(
                self.connection,
                registry,
                output,
                acquisition_config=AcquisitionConfig(),
            )
        self.assertEqual(
            candidate_path, output / "recursive_voronoi_candidates.parquet"
        )
        path = str(candidate_path).replace("'", "''")
        rows = self.connection.execute(
            f"""
            SELECT entity_uri, source, match_method, status, approximation,
                   source_period, source_start_date, source_end_date,
                   derivation, graph_path, geometry_hash,
                   ST_Area(geometry) AS area, ST_Area_Spheroid(geometry) AS spheroid_area
            FROM read_parquet('{path}')
            ORDER BY entity_uri
            """
        ).fetchall()
        self.assertEqual(len(rows), 2)
        target_area = self.connection.execute(
            f"SELECT ST_Area_Spheroid(ST_GeomFromText({sql_string(TARGET_WKT)}))"
        ).fetchone()
        assert target_area is not None
        for (
            entity_uri,
            source,
            method,
            status,
            approximation,
            period,
            start,
            end,
            derivation_json,
            graph_path,
            geometry_hash,
            area,
            spheroid_area,
        ) in rows:
            self.assertEqual(source, "cog_deduction")
            self.assertEqual(method, RECURSIVE_VORONOI_MATCH_METHOD)
            self.assertEqual(status, "proposed")
            self.assertTrue(approximation)
            self.assertEqual(period, "1943-01-01/1973-01-01")
            self.assertEqual(str(start)[:10], "1943-01-01")
            self.assertEqual(str(end)[:10], "1973-01-01")
            self.assertTrue(geometry_hash)
            derivation = json.loads(derivation_json)
            self.assertEqual(derivation["rule"], "recursive_voronoi")
            self.assertEqual(derivation["event_uri"], "event/fusion")
            self.assertEqual(derivation["target_entity_key"], TARGET_KEY)
            self.assertTrue(derivation["target_geometry_hash"])
            self.assertTrue(derivation["coverage_candidate_id"])
            self.assertEqual(len(derivation["sources"]), 1)
            seed = derivation["sources"][0]
            self.assertEqual(seed["entity_key"], entity_uri.replace("uri/", "insee_communes|uri/"))
            self.assertEqual(
                seed["seed_id"],
                "node/101" if entity_uri == "uri/alpha" else "node/102",
            )
            self.assertEqual(seed["response_hash"], "fake-response-hash")
            self.assertEqual(
                json.loads(graph_path),
                [[ALPHA_KEY, TARGET_KEY], [BETA_KEY, TARGET_KEY]],
            )
            # Each cell is about half of the target and stays inside it.
            self.assertAlmostEqual(
                spheroid_area, target_area[0] / 2, delta=target_area[0] * 0.02
            )
        covered = self.connection.execute(
            f"""
            SELECT count(*) FROM read_parquet('{path}') c
            WHERE NOT ST_Covers(
                ST_GeomFromText({sql_string(TARGET_WKT)}), c.geometry
            )
            """
        ).fetchone()
        assert covered is not None
        self.assertEqual(covered[0], 0)
        overlap = self.connection.execute(
            f"""
            SELECT count(*)
            FROM read_parquet('{path}') a
            JOIN read_parquet('{path}') b
              ON a.entity_uri < b.entity_uri
             AND ST_Area(ST_Intersection(a.geometry, b.geometry)) > 1e-6
            """
        ).fetchone()
        assert overlap is not None
        self.assertEqual(overlap[0], 0)
        union = self.connection.execute(
            f"""
            SELECT ST_Area_Spheroid(ST_Union_Agg(geometry))
            FROM read_parquet('{path}')
            """
        ).fetchone()
        assert union is not None
        self.assertAlmostEqual(union[0], target_area[0], delta=target_area[0] * 0.01)

        # The report records one validated partition for the fusion.
        with (output / "recursive_voronoi_report.csv").open(encoding="utf-8") as stream:
            report = list(csv.DictReader(stream))
        self.assertEqual(len(report), 1)
        self.assertEqual(report[0]["mode"], "voronoi")
        self.assertEqual(report[0]["target_entity_key"], TARGET_KEY)
        self.assertEqual(int(report[0]["candidates"]), 2)

        # The candidates are registered for step 16 ingestion.
        self.assertIn(RECURSIVE_VORONOI_REGISTRY_KEY, registry.data)
        metadata = registry.get_data(RECURSIVE_VORONOI_REGISTRY_KEY)
        self.assertEqual(metadata.path, candidate_path)

        # A second run reproduces the exact same candidates.
        first = self.connection.execute(
            f"""
            SELECT candidate_id, entity_uri, geometry_hash, source_id, derivation
            FROM read_parquet('{path}')
            ORDER BY candidate_id
            """
        ).fetchall()
        with patch.object(
            module, "_acquire_place_candidates", _fake_acquire(NODES)
        ):
            build_recursive_commune_contours(
                self.connection,
                registry,
                output,
                acquisition_config=AcquisitionConfig(),
            )
        second = self.connection.execute(
            f"""
            SELECT candidate_id, entity_uri, geometry_hash, source_id, derivation
            FROM read_parquet('{path}')
            ORDER BY candidate_id
            """
        ).fetchall()
        self.assertEqual(first, second)

    def test_missing_seed_leaves_plan_incomplete_without_candidates(self) -> None:
        registry = make_fusion_registry(self.root, self.connection)
        output = self.root / "09_processing"
        with patch.object(
            module,
            "_acquire_place_candidates",
            _fake_acquire({"Alpha": NODES["Alpha"]}),
        ):
            candidate_path = build_recursive_commune_contours(
                self.connection,
                registry,
                output,
                acquisition_config=AcquisitionConfig(),
            )
        path = str(candidate_path).replace("'", "''")
        count = self.connection.execute(
            f"SELECT count(*) FROM read_parquet('{path}')"
        ).fetchone()
        assert count is not None
        self.assertEqual(count[0], 0)
        with (output / "recursive_voronoi_report.csv").open(encoding="utf-8") as stream:
            report = list(csv.DictReader(stream))
        self.assertEqual(len(report), 1)
        self.assertEqual(report[0]["mode"], "voronoi_incomplete")
        self.assertIn("Beta", report[0]["reason"])

    def test_admin_centre_seeds_the_only_missing_predecessor(self) -> None:
        # Acquin (62008) + Westbécourt -> Acquin-Westbécourt (62008): OSM has
        # no "Acquin" node, only the renamed centre of the merged commune.
        registry = make_fusion_registry(
            self.root,
            self.connection,
            predecessors=(("uri/alpha", "T", "Alpha"), ("uri/beta", "P2", "Beta")),
        )
        acquire = _fake_acquire({"Beta": NODES["Beta"]})

        def with_centre(connection: Any, *args: Any, **kwargs: Any) -> dict[str, str]:
            errors = acquire(connection, *args, **kwargs)
            connection.execute("DROP TABLE IF EXISTS fc_admin_centres")
            if kwargs.get("supplementary"):
                (request,) = args[1]
                connection.execute(
                    """
                    CREATE TEMPORARY TABLE fc_admin_centres AS
                    SELECT ? AS plan_id, CAST(900 AS BIGINT) AS node_id,
                           0.5 AS lon, 48.5 AS lat, 'centre-hash' AS response_hash
                    """,
                    [request.plan_id],
                )
            return errors

        with patch.object(module, "_acquire_place_candidates", with_centre):
            build_recursive_commune_contours(
                self.connection,
                registry,
                self.root / "09_processing",
                acquisition_config=AcquisitionConfig(),
            )
        result = resolve_contour_candidates(
            self.connection, registry, self.root / "16_processing"
        )
        self.assertIn(ALPHA_KEY, result.computation.resolved)
        self.assertIn(BETA_KEY, result.computation.resolved)
        derivation = self.connection.execute(
            "SELECT derivation FROM contour_candidates WHERE entity_key = ?",
            [ALPHA_KEY],
        ).fetchone()
        assert derivation is not None
        seed = json.loads(derivation[0])["sources"][0]
        self.assertEqual(seed["seed_source"], "osm_admin_centre")
        self.assertEqual(seed["seed_id"], "node/900")

    def test_acquisition_failure_is_reported_per_plan(self) -> None:
        registry = make_fusion_registry(self.root, self.connection)
        output = self.root / "09_processing"

        def failing(
            connection: duckdb.DuckDBPyConnection,
            catalog: Any,
            requests: Any,
            acquisition_config: Any,
            **kwargs: Any,
        ) -> dict[str, str]:
            connection.execute("DROP TABLE IF EXISTS fc_place_candidates")
            connection.execute(
                """
                CREATE TEMPORARY TABLE fc_place_candidates (
                    plan_id VARCHAR,
                    source_key VARCHAR,
                    node_id BIGINT,
                    name VARCHAR,
                    ref_insee VARCHAR,
                    lon DOUBLE,
                    lat DOUBLE,
                    response_hash VARCHAR
                )
                """
            )
            return {request.plan_id: "OSM endpoint unavailable" for request in requests}

        with patch.object(module, "_acquire_place_candidates", failing):
            candidate_path = build_recursive_commune_contours(
                self.connection,
                registry,
                output,
                acquisition_config=AcquisitionConfig(),
            )
        path = str(candidate_path).replace("'", "''")
        count = self.connection.execute(
            f"SELECT count(*) FROM read_parquet('{path}')"
        ).fetchone()
        assert count is not None
        self.assertEqual(count[0], 0)
        with (output / "recursive_voronoi_report.csv").open(encoding="utf-8") as stream:
            report = list(csv.DictReader(stream))
        self.assertEqual(report[0]["mode"], "voronoi_incomplete")
        self.assertIn("OSM endpoint unavailable", report[0]["reason"])

    def test_without_acquisition_configuration_plan_is_reported(self) -> None:
        registry = make_fusion_registry(self.root, self.connection)
        output = self.root / "09_processing"
        candidate_path = build_recursive_commune_contours(
            self.connection, registry, output
        )
        path = str(candidate_path).replace("'", "''")
        count = self.connection.execute(
            f"SELECT count(*) FROM read_parquet('{path}')"
        ).fetchone()
        assert count is not None
        self.assertEqual(count[0], 0)
        with (output / "recursive_voronoi_report.csv").open(encoding="utf-8") as stream:
            report = list(csv.DictReader(stream))
        self.assertEqual(len(report), 1)
        self.assertEqual(report[0]["mode"], "voronoi_required")

    def test_step16_resolves_predecessors_from_recursive_candidates(self) -> None:
        registry = make_fusion_registry(self.root, self.connection)
        with patch.object(
            module, "_acquire_place_candidates", _fake_acquire(NODES)
        ):
            build_recursive_commune_contours(
                self.connection,
                registry,
                self.root / "09_processing",
                acquisition_config=AcquisitionConfig(),
            )
        result = resolve_contour_candidates(
            self.connection, registry, self.root / "16_processing"
        )
        resolved = result.computation.resolved
        self.assertIn(TARGET_KEY, resolved)
        self.assertIn(ALPHA_KEY, resolved)
        self.assertIn(BETA_KEY, resolved)
        review_keys = {
            row.get("entity_key") for row in result.computation.review_queue
        }
        self.assertNotIn(ALPHA_KEY, review_keys)
        self.assertNotIn(BETA_KEY, review_keys)
        assignments_path = str(result.output_paths["assignments"]).replace("'", "''")
        assigned = self.connection.execute(
            f"""
            SELECT entity_key, decision
            FROM read_parquet('{assignments_path}')
            WHERE entity_key IN ({sql_string(ALPHA_KEY)}, {sql_string(BETA_KEY)})
            """
        ).fetchall()
        self.assertEqual(
            sorted(assigned),
            sorted([(ALPHA_KEY, "auto_accept"), (BETA_KEY, "auto_accept")]),
        )
        candidates_path = str(result.candidate_path).replace("'", "''")
        methods = self.connection.execute(
            f"""
            SELECT c.entity_key, c.match_method
            FROM read_parquet('{candidates_path}') c
            JOIN read_parquet('{assignments_path}') a
              ON a.candidate_id = c.candidate_id
            WHERE a.entity_key IN (
                {sql_string(ALPHA_KEY)}, {sql_string(BETA_KEY)}
            )
            """
        ).fetchall()
        self.assertEqual(
            sorted(methods),
            sorted(
                [
                    (ALPHA_KEY, RECURSIVE_VORONOI_MATCH_METHOD),
                    (BETA_KEY, RECURSIVE_VORONOI_MATCH_METHOD),
                ]
            ),
        )

    def test_aigueblanche_chain_resolves_recursively_without_review(self) -> None:
        registry = make_aigueblanche_registry(self.root, self.connection)
        with patch.object(
            module, "_acquire_place_candidates", _fake_acquire(AIGUEBLANCHE_NODES)
        ):
            voronoi_path = build_recursive_commune_contours(
                self.connection,
                registry,
                self.root / "09_processing",
                acquisition_config=AcquisitionConfig(),
            )
        self.assertEqual(
            voronoi_path,
            self.root / "09_processing" / "recursive_voronoi_candidates.parquet",
        )

        # The in-memory closure resolved every rule R0-R3 link (R1 adopts the
        # associated contours, R2 the exact difference, R3 the division union),
        # then R4 planned event/e2 first: only once its cells resolved
        # Aigueblanche-1971 could event/e1 be partitioned.  Six cells were
        # exported, all rule candidates carrying the target period.
        path = str(voronoi_path).replace("'", "''")
        cells = self.connection.execute(
            f"""
            SELECT entity_uri, source, match_method, status, approximation,
                   source_period, derivation, graph_path
            FROM read_parquet('{path}')
            """
        ).fetchall()
        self.assertEqual(len(cells), 6)
        graphs = {A72_KEY: AIGUEBLANCHE_E2_EDGES, A71_KEY: AIGUEBLANCHE_E1_EDGES}
        for (
            entity_uri,
            source,
            method,
            status,
            approximation,
            period,
            derivation_json,
            graph_path,
        ) in cells:
            self.assertEqual(source, "cog_deduction")
            self.assertEqual(method, RECURSIVE_VORONOI_MATCH_METHOD)
            self.assertEqual(status, "proposed")
            self.assertTrue(approximation)
            self.assertEqual(period, AIGUEBLANCHE_PERIODS[entity_uri])
            derivation = json.loads(derivation_json)
            target_key = AIGUEBLANCHE_TARGETS[entity_uri]
            self.assertEqual(derivation["rule"], "recursive_voronoi")
            self.assertEqual(derivation["event_uri"], AIGUEBLANCHE_EVENTS[entity_uri])
            self.assertEqual(derivation["target_entity_key"], target_key)
            self.assertTrue(derivation["target_geometry_hash"])
            self.assertTrue(derivation["coverage_candidate_id"])
            self.assertEqual(len(derivation["sources"]), 1)
            self.assertEqual(
                derivation["sources"][0]["seed_id"], AIGUEBLANCHE_SEED_IDS[entity_uri]
            )
            self.assertEqual(
                derivation["sources"][0]["response_hash"], "fake-response-hash"
            )
            self.assertEqual(json.loads(graph_path), graphs[target_key])

        # The event/e2 cells tile A72.  The final CRS84 intersection can
        # introduce tiny boundary artifacts, so the coverage check mirrors
        # the pipeline's own tolerance: missing + extra area no larger than
        # the module's coverage tolerance, never a meaningful hole.
        a72_sql = sql_string(AIGUEBLANCHE_A72_WKT)
        coverage_e2 = self.connection.execute(
            f"""
            WITH cells AS (
                SELECT geometry FROM read_parquet('{path}') c
                WHERE json_extract_string(c.derivation, '$.target_entity_key')
                        = {sql_string(A72_KEY)}
            ),
            target AS (
                SELECT ST_GeomFromText({a72_sql}) AS geometry
            ),
            union_cells AS (
                SELECT ST_Union_Agg(geometry) AS geometry FROM cells
            )
            SELECT
                ST_Area_Spheroid(t.geometry) AS target_area,
                ST_Area_Spheroid(
                    ST_Difference(t.geometry, u.geometry)
                ) AS missing_area,
                ST_Area_Spheroid(
                    ST_Difference(u.geometry, t.geometry)
                ) AS extra_area
            FROM target t CROSS JOIN union_cells u
            """
        ).fetchone()
        assert coverage_e2 is not None
        target_area_e2, missing_e2, extra_e2 = coverage_e2
        self.assertLessEqual(
            (missing_e2 or 0.0) + (extra_e2 or 0.0),
            max(
                VORONOI_AREA_TOLERANCE_M2,
                target_area_e2 * VORONOI_AREA_RELATIVE_TOLERANCE,
            ),
        )

        # The event/e1 cells tile the resolved Aigueblanche-1971 cell.  The
        # target geometry is read back from the same Parquet (no WKT
        # round-trip) so the check compares identical representations.
        coverage_e1 = self.connection.execute(
            f"""
            WITH cells AS (
                SELECT geometry FROM read_parquet('{path}') c
                WHERE json_extract_string(c.derivation, '$.target_entity_key')
                        = {sql_string(A71_KEY)}
            ),
            target AS (
                SELECT geometry FROM read_parquet('{path}')
                WHERE entity_uri = 'uri/a71'
            ),
            union_cells AS (
                SELECT ST_Union_Agg(geometry) AS geometry FROM cells
            )
            SELECT
                ST_Area_Spheroid(t.geometry) AS target_area,
                ST_Area_Spheroid(
                    ST_Difference(t.geometry, u.geometry)
                ) AS missing_area,
                ST_Area_Spheroid(
                    ST_Difference(u.geometry, t.geometry)
                ) AS extra_area
            FROM target t CROSS JOIN union_cells u
            """
        ).fetchone()
        assert coverage_e1 is not None
        target_area_e1, missing_e1, extra_e1 = coverage_e1
        self.assertLessEqual(
            (missing_e1 or 0.0) + (extra_e1 or 0.0),
            max(
                VORONOI_AREA_TOLERANCE_M2,
                target_area_e1 * VORONOI_AREA_RELATIVE_TOLERANCE,
            ),
        )

        # Cells never overlap within one partition (module tolerance).
        overlap = self.connection.execute(
            f"""
            SELECT count(*)
            FROM read_parquet('{path}') a
            JOIN read_parquet('{path}') b
              ON a.entity_uri < b.entity_uri
             AND json_extract_string(a.derivation, '$.target_entity_key')
                   = json_extract_string(b.derivation, '$.target_entity_key')
             AND ST_Area_Spheroid(ST_Intersection(a.geometry, b.geometry))
                   > {VORONOI_OVERLAP_TOLERANCE_M2}
            """
        ).fetchone()
        assert overlap is not None
        self.assertEqual(overlap[0], 0)

        # The report records both validated partitions.
        with (self.root / "09_processing" / "recursive_voronoi_report.csv").open(
            encoding="utf-8"
        ) as stream:
            report = list(csv.DictReader(stream))
        self.assertEqual(len(report), 2)
        self.assertEqual({row["mode"] for row in report}, {"voronoi"})
        self.assertEqual(sorted(int(row["candidates"]) for row in report), [2, 4])

        # Step 16 ingests everything and closes the whole chain without a
        # single human-review entry for the twelve chain entities.
        result = resolve_contour_candidates(
            self.connection, registry, self.root / "16_processing"
        )
        resolved = result.computation.resolved
        chain_keys = sorted(AIGUEBLANCHE_KEYS.values())
        for key in chain_keys:
            self.assertIn(key, resolved)
        review_keys = {
            row.get("entity_key") for row in result.computation.review_queue
        }
        for key in chain_keys:
            self.assertNotIn(key, review_keys)

        assignments_path = str(result.output_paths["assignments"]).replace("'", "''")
        chain_filter = ", ".join(sql_string(key) for key in chain_keys)
        assigned = self.connection.execute(
            f"""
            SELECT entity_key, decision, reason
            FROM read_parquet('{assignments_path}')
            WHERE entity_key IN ({chain_filter})
            """
        ).fetchall()
        accepted = [row for row in assigned if row[1] == "auto_accept"]
        self.assertEqual(len(accepted), 12)
        # The rule-R1 evidence stays a non-selected alternative; the derived
        # target-period candidate is what gets accepted.
        evidence_rows = [row for row in assigned if row[1] == "needs_review"]
        self.assertEqual(
            {(row[0], row[2]) for row in evidence_rows},
            {(LB_KEY, "not selected"), (SO_KEY, "not selected")},
        )

        candidates_path = str(result.candidate_path).replace("'", "''")
        selected = self.connection.execute(
            f"""
            SELECT a.entity_key, c.match_method, c.approximation
            FROM read_parquet('{candidates_path}') c
            JOIN read_parquet('{assignments_path}') a
              ON a.candidate_id = c.candidate_id
            WHERE a.decision = 'auto_accept'
              AND a.entity_key IN ({chain_filter})
            """
        ).fetchall()
        self.assertEqual(
            sorted(
                (key, method, approximation)
                for key, method, approximation in selected
            ),
            sorted(
                [
                    (GA_KEY, "insee_code_exact", False),
                    (LAV_KEY, "insee_code_exact", False),
                    (LB_KEY, "cog_associated_predecessor", False),
                    (SO_KEY, "cog_associated_predecessor", False),
                    (A88_KEY, "cog_division_difference", True),
                    (A72_KEY, "cog_fusion_union", True),
                    (LA_KEY, RECURSIVE_VORONOI_MATCH_METHOD, True),
                    (A71_KEY, RECURSIVE_VORONOI_MATCH_METHOD, True),
                    (A43_KEY, RECURSIVE_VORONOI_MATCH_METHOD, True),
                    (BC_KEY, RECURSIVE_VORONOI_MATCH_METHOD, True),
                    (GC_KEY, RECURSIVE_VORONOI_MATCH_METHOD, True),
                    (VG_KEY, RECURSIVE_VORONOI_MATCH_METHOD, True),
                ]
            ),
        )

        # Provenance: the adopted evidence keeps its original period and the
        # terminal coverage binding; the target period replaces it on the
        # derived candidate.
        lb_row = self.connection.execute(
            f"""
            SELECT c.derivation, c.source_period, c.source_start_date,
                   c.source_end_date, c.approximation
            FROM read_parquet('{candidates_path}') c
            JOIN read_parquet('{assignments_path}') a
              ON a.candidate_id = c.candidate_id
            WHERE a.decision = 'auto_accept' AND a.entity_key = {sql_string(LB_KEY)}
            """
        ).fetchone()
        assert lb_row is not None
        lb_derivation = json.loads(lb_row[0])
        self.assertEqual(lb_derivation["rule"], "associated_predecessor")
        self.assertEqual(lb_derivation["sources"][0]["role"], "adopt")
        self.assertEqual(lb_derivation["sources"][0]["source_period"], "current")
        self.assertTrue(lb_derivation["coverage_candidate_id"])
        self.assertEqual(lb_row[1], "1943-01-01/2019-01-01")
        self.assertEqual(str(lb_row[2])[:10], "1943-01-01")
        self.assertEqual(str(lb_row[3])[:10], "2019-01-01")
        self.assertFalse(lb_row[4])

        # Rule R5: the fusion difference recomputed from the terminal agrees
        # with the contour each deduction already resolved, and the Voronoi
        # cells re-check their own union.
        def consistency_rules(entity_key: str) -> set[str]:
            row = self.connection.execute(
                f"""
                SELECT c.derivation
                FROM read_parquet('{candidates_path}') c
                JOIN read_parquet('{assignments_path}') a
                  ON a.candidate_id = c.candidate_id
                WHERE a.decision = 'auto_accept'
                  AND a.entity_key = {sql_string(entity_key)}
                """
            ).fetchone()
            assert row is not None
            derivation = json.loads(row[0])
            return {
                item.get("rule")
                for item in derivation.get("consistency", [])
                if item.get("status") == "equivalent"
            }

        self.assertIn("fusion_difference", consistency_rules(LB_KEY))
        self.assertIn("fusion_difference", consistency_rules(A88_KEY))
        self.assertEqual(
            consistency_rules(A71_KEY), {"fusion_difference", "fusion_union"}
        )

    def test_offline_cache_serves_recursive_plan(self) -> None:
        registry = make_fusion_registry(self.root, self.connection)
        # The module loads the full catalog (identities included) to derive
        # the acquisition COG version; mirror it so the cache identity matches.
        catalog = load_entity_catalog(self.connection, registry)
        config = AcquisitionConfig().overpass
        cog_version = stable_hash(source_file_hashes(catalog))
        captured: list[Any] = []

        def recording(
            connection: duckdb.DuckDBPyConnection,
            catalog_arg: Any,
            requests: Any,
            acquisition_config: Any,
            **kwargs: Any,
        ) -> dict[str, str]:
            captured.extend(requests)
            connection.execute("DROP TABLE IF EXISTS fc_place_candidates")
            connection.execute(
                """
                CREATE TEMPORARY TABLE fc_place_candidates (
                    plan_id VARCHAR,
                    source_key VARCHAR,
                    node_id BIGINT,
                    name VARCHAR,
                    ref_insee VARCHAR,
                    lon DOUBLE,
                    lat DOUBLE,
                    response_hash VARCHAR
                )
                """
            )
            return {}

        # First run: no cached response, the plan stays incomplete but its
        # identity (plan id, labels, target envelope) is captured.
        with patch.object(module, "_acquire_place_candidates", recording):
            build_recursive_commune_contours(
                self.connection,
                registry,
                self.root / "09_processing",
                acquisition_config=AcquisitionConfig(),
            )
        # The incomplete plan is submitted again for the supplementary request.
        self.assertEqual(len(captured), 2)
        self.assertEqual(captured[0], captured[1])
        request = captured[0]
        self.assertEqual(request.target_code, "T")
        labels = sorted({str(source["label"]) for source in request.sources})
        self.assertEqual(labels, ["Alpha", "Beta"])
        bbox = _geometry_bbox(self.connection, request.target_geometry_sql)
        self.assertEqual(bbox, (48.0, 0.0, 49.0, 2.0))
        query = _place_query(labels, config.query_timeout, bbox)
        canonical = {"kind": "place_seed", "query": query}
        identities = [{"plan_id": request.plan_id, "labels": labels}]
        identity = request_identity(
            source="osm",
            endpoint=config.endpoint_url,
            request=canonical,
            targets=identities,
            cog_version=cog_version,
        )
        provided = self.root / "provided-cache"
        provided.mkdir(exist_ok=True)
        raw_path, manifest_path = cache_paths(provided, identity["request_hash"])
        raw_path.write_text(
            json.dumps(
                {
                    "elements": [
                        {
                            "type": "node",
                            "id": 101,
                            "lon": 0.5,
                            "lat": 48.5,
                            "tags": {
                                "place": "town",
                                "name": "Alpha",
                                "ref:INSEE": "P1",
                            },
                        },
                        {
                            "type": "node",
                            "id": 102,
                            "lon": 1.5,
                            "lat": 48.5,
                            "tags": {
                                "place": "village",
                                "name": "Beta",
                                "ref:INSEE": "P2",
                            },
                        },
                    ]
                }
            ),
            encoding="utf-8",
        )
        write_response_manifest(
            manifest_path,
            source="osm",
            endpoint=config.endpoint_url,
            canonical_request=canonical,
            targets=identities,
            cog_version=cog_version,
            raw_path=raw_path,
            attempted_at=AUTO_ATTEMPTED_AT,
        )

        # Second run: the offline cache serves the request, no network.
        candidate_path = build_recursive_commune_contours(
            self.connection,
            registry,
            self.root / "09_processing",
            acquisition_config=AcquisitionConfig(),
            offline=True,
            offline_raw_dir=provided,
        )
        path = str(candidate_path).replace("'", "''")
        rows = self.connection.execute(
            f"""
            SELECT entity_uri, match_method, source_period
            FROM read_parquet('{path}')
            ORDER BY entity_uri
            """
        ).fetchall()
        self.assertEqual(
            rows,
            [
                ("uri/alpha", RECURSIVE_VORONOI_MATCH_METHOD, "1943-01-01/1973-01-01"),
                ("uri/beta", RECURSIVE_VORONOI_MATCH_METHOD, "1943-01-01/1973-01-01"),
            ],
        )
        self.assertTrue(
            list((self.root / "08_processing" / "raw").glob("*.manifest.json"))
        )


if __name__ == "__main__":
    unittest.main()
