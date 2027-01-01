import gzip
import json
import tempfile
import unittest
from pathlib import Path
from typing import Any
from unittest.mock import patch

import duckdb
import requests

from rnipp_geo_data_collector.acquisition.config import AcquisitionConfig
from rnipp_geo_data_collector.acquisition.suppliers.cadastre import (
    CadastreSupplierConfig,
)
from rnipp_geo_data_collector.contours.entities import EntityCatalog
from rnipp_geo_data_collector.contours.resolution import resolve_contour_candidates
from rnipp_geo_data_collector.processings import recursive_commune_contours as r4
from rnipp_geo_data_collector.processings.cadastre_contours import (
    CadastrePlan,
    CadastreSections,
    CommuneLineage,
    build_cadastre_partitions,
)
from tests.test_recursive_commune_contours import make_fusion_registry

Box = tuple[float, float, float, float]


def _write_sections(directory: Path, code: str, boxes: list[tuple[str, Box]]) -> Path:
    config = CadastreSupplierConfig()
    features = [
        {
            "type": "Feature",
            "properties": {"commune": code, "prefixe": prefix},
            "geometry": {
                "type": "Polygon",
                "coordinates": [[[x0, y0], [x1, y0], [x1, y1], [x0, y1], [x0, y0]]],
            },
        }
        for prefix, (x0, y0, x1, y1) in boxes
    ]
    directory.mkdir(parents=True, exist_ok=True)
    path = directory / f"cadastre-{config.snapshot}-{code}-sections.json.gz"
    path.write_bytes(
        gzip.compress(
            json.dumps({"type": "FeatureCollection", "features": features}).encode()
        )
    )
    return path


def _commune(key: str, code: str, end: str | None, before: str, after: str) -> dict[str, Any]:
    return {
        "registry_key": "insee_communes",
        "entity_type": "communes",
        "entity_key": key,
        "entity_uri": key,
        "insee_code": code,
        "label": key,
        "start_date": "1943-01-01",
        "end_date": end,
        "start_event_uri": before,
        "end_event_uri": after,
    }


class CadastrePartitionTests(unittest.TestCase):
    """Seat 01001 (Alpha) absorbed 01002 (Beta), which had absorbed 01003."""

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
        self.connection.execute(
            """
            CREATE TEMPORARY TABLE fc_voronoi_seeds (
                plan_id VARCHAR, source_key VARCHAR,
                seed_geometry GEOMETRY('OGC:CRS84'), seed_source VARCHAR,
                seed_id VARCHAR, response_hash VARCHAR
            )
            """
        )
        rows = [
            _commune("alpha", "01001", "1973-01-01", "", "event/2"),
            _commune("beta-old", "01002", "1960-01-01", "", "event/1"),
            _commune("gamma", "01003", "1960-01-01", "", "event/1"),
            _commune("beta", "01002", "1973-01-01", "event/1", "event/2"),
            _commune("new", "01001", None, "event/2", ""),
        ]
        self.rows = {row["entity_key"]: row for row in rows}
        self.lineage = CommuneLineage(EntityCatalog(rows=tuple(rows), metadata={}))
        self.plan = CadastrePlan(
            "plan",
            "SELECT CAST(ST_GeomFromText('POLYGON((0 0,4 0,4 1,0 1,0 0))') "
            "AS GEOMETRY('OGC:CRS84'))",
            (self.rows["alpha"], self.rows["beta"]),
        )

    def tearDown(self) -> None:
        self.connection.close()
        self.temporary.cleanup()

    def _solve(self, boxes: list[tuple[str, Box]]) -> dict[str, float]:
        _write_sections(self.root, "01001", boxes)
        sections = CadastreSections(CadastreSupplierConfig(), self.root, offline=True)
        solved = build_cadastre_partitions(
            self.connection, sections, self.lineage, [self.plan]
        )
        rows = self.connection.execute(
            "SELECT source_key, ST_Area(geometry) FROM fc_cadastre_cells"
        ).fetchall()
        self.assertEqual(bool(rows), solved == {"plan"})
        return dict(rows)

    def test_prefixes_follow_the_lineage_and_slivers_are_shared(self) -> None:
        # 003 was absorbed by Beta first.  The sections stop 0.02 short of the
        # commune border on the east side: that gap must go to Beta.
        cells = self._solve(
            [
                ("000", (0, 0, 1.5, 1)),
                ("002", (1.5, 0, 3, 1)),
                ("003", (3, 0, 3.98, 1)),
            ]
        )
        self.assertAlmostEqual(cells["alpha"], 1.5, places=6)
        self.assertAlmostEqual(cells["beta"], 2.5, places=6)
        self.assertEqual(
            self.connection.execute(
                "SELECT seed_source, seed_id FROM fc_voronoi_seeds ORDER BY 2"
            ).fetchall(),
            [
                ("cadastre_section_prefix", "cadastre:01001:000"),
                ("cadastre_section_prefix", "cadastre:01001:002+003"),
            ],
        )

    def test_unsafe_prefixes_are_refused(self) -> None:
        cases = {
            "re-surveyed without prefix": [("000", (0, 0, 4, 1))],
            "unknown prefix": [
                ("000", (0, 0, 1, 1)),
                ("002", (1, 0, 3, 1)),
                ("777", (3, 0, 4, 1)),
            ],
            "large hole": [("000", (0, 0, 1, 1)), ("002", (2, 0, 4, 1))],
            "overlap": [("000", (0, 0, 2.5, 1)), ("002", (1.5, 0, 4, 1))],
        }
        for name, boxes in cases.items():
            with self.subTest(name):
                self.assertEqual(self._solve(boxes), {})

    def test_place_node_in_a_sibling_cell_refuses_the_partition(self) -> None:
        self.connection.execute(
            """
            INSERT INTO fc_voronoi_seeds VALUES (
                'plan', 'beta', CAST(ST_Point(0.5, 0.5) AS GEOMETRY('OGC:CRS84')),
                'osm_place', 'node/1', 'hash')
            """
        )
        self.assertEqual(
            self._solve([("000", (0, 0, 2, 1)), ("002", (2, 0, 4, 1))]), {}
        )

    def test_downloads_stop_after_repeated_failures(self) -> None:
        config = CadastreSupplierConfig(max_consecutive_failures=2, max_workers=1)
        sections = CadastreSections(config, self.root / "raw")
        with patch.object(
            requests.Session, "get", side_effect=requests.ConnectionError("down")
        ) as get:
            hashes = sections.load(self.connection, ["01001", "01002", "01003", "01004"])
        self.assertEqual(get.call_count, 2)
        self.assertEqual(set(hashes.values()), {None})


class CadastreRuleR4Tests(unittest.TestCase):
    def test_cadastre_replaces_voronoi_without_any_seed(self) -> None:
        with tempfile.TemporaryDirectory() as name, duckdb.connect() as connection:
            root = Path(name)
            try:
                connection.load_extension("spatial")
            except duckdb.Error as error:
                self.skipTest(f"DuckDB spatial extension unavailable: {error}")
            registry = make_fusion_registry(root, connection)
            row = connection.execute(
                f"SELECT ST_XMin(g), ST_YMin(g), ST_XMax(g), ST_YMax(g) FROM "
                f"(SELECT ST_GeomFromText('{r4_target()}') g)"
            ).fetchone()
            assert row is not None
            x0, y0, x1, y1 = row
            cut = x0 + (x1 - x0) / 4
            _write_sections(
                root / "supplied",
                "T",
                [("P1", (x0, y0, cut, y1)), ("P2", (cut, y0, x1, y1))],
            )

            def no_seed(conn: Any, *args: Any, **kwargs: Any) -> dict[str, str]:
                conn.execute(
                    """
                    CREATE OR REPLACE TEMPORARY TABLE fc_place_candidates (
                        plan_id VARCHAR, source_key VARCHAR, node_id BIGINT,
                        name VARCHAR, ref_insee VARCHAR, lon DOUBLE, lat DOUBLE,
                        response_hash VARCHAR)
                    """
                )
                return {}

            with patch.object(r4, "_acquire_place_candidates", no_seed):
                r4.build_recursive_commune_contours(
                    connection,
                    registry,
                    root / "09_processing",
                    acquisition_config=AcquisitionConfig(),
                    cadastre_sections=CadastreSections(
                        CadastreSupplierConfig(),
                        root / "raw",
                        supplied_dir=root / "supplied",
                        offline=True,
                    ),
                )
            resolve_contour_candidates(connection, registry, root / "16_processing")
            found = connection.execute(
                """
                SELECT a.entity_uri, c.match_method,
                       ST_Area(c.geometry) / ?
                FROM contour_assignments a JOIN contour_candidates c USING (candidate_id)
                WHERE a.decision = 'auto_accept'
                  AND a.entity_uri IN ('uri/alpha', 'uri/beta') ORDER BY 1
                """,
                [(x1 - x0) * (y1 - y0)],
            ).fetchall()
            self.assertEqual(
                [(uri, method, round(share, 6)) for uri, method, share in found],
                [
                    ("uri/alpha", "cog_cadastre_partition", 0.25),
                    ("uri/beta", "cog_cadastre_partition", 0.75),
                ],
            )


def r4_target() -> str:
    from tests.test_recursive_commune_contours import TARGET_WKT

    return TARGET_WKT


if __name__ == "__main__":
    unittest.main()
