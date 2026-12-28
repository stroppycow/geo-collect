from __future__ import annotations

import csv
import json
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from unittest.mock import patch

import duckdb

from rnipp_geo_data_collector.acquisition.config import AcquisitionConfig
from rnipp_geo_data_collector.contours.acquisition import (
    cache_paths,
    request_identity,
    write_response_manifest,
)
from rnipp_geo_data_collector.contours.entities import (
    CHAIN_REGISTRY_KEYS,
    load_entity_catalog,
    source_file_hashes,
)
from rnipp_geo_data_collector.contours.model import stable_hash
from rnipp_geo_data_collector.contours.store import sql_string
from rnipp_geo_data_collector.metadata import (
    DateColumnDataType,
    GeoCSVFileMetadata,
    GeoParquetFileMetadata,
    InfoCurrentStoredData,
    StringColumnDataType,
)
from rnipp_geo_data_collector.processings.french_commune_candidates import (
    _fusion_groups,
    _place_query,
    build_french_commune_candidates,
)
from rnipp_geo_data_collector.processings.openhistoricalmap_candidates import _targets

COG_COLUMNS = [
    "uri",
    "insee_code",
    "label",
    "start_date",
    "end_date",
    "start_event_uri",
    "end_event_uri",
]


def cog_row(
    uri: str,
    code: str,
    label: str,
    start: str,
    end: str | None,
    event: str,
) -> dict[str, str | None]:
    return {
        "uri": uri,
        "insee_code": code,
        "label": label,
        "start_date": start,
        "end_date": end,
        "start_event_uri": event if end is None else "",
        "end_event_uri": event if end is not None else "",
    }


class FrenchCommuneCandidateTests(unittest.TestCase):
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

    def _registry(
        self,
        commune_rows: list[dict[str, str | None]],
        current_rows: list[dict[str, str]],
        associated_rows: list[dict[str, str]],
    ) -> InfoCurrentStoredData:
        registry = InfoCurrentStoredData()
        cleaned = self.root / "cleaned"
        cleaned.mkdir(exist_ok=True)
        for key in CHAIN_REGISTRY_KEYS:
            path = cleaned / f"{key.removeprefix('insee_')}.csv"
            rows = commune_rows if key == "insee_communes" else []
            with path.open("w", encoding="utf-8", newline="") as stream:
                writer = csv.DictWriter(stream, fieldnames=COG_COLUMNS)
                writer.writeheader()
                writer.writerows(rows)
            columns = [
                StringColumnDataType("uri"),
                StringColumnDataType("insee_code"),
                StringColumnDataType("label"),
                DateColumnDataType("start_date", "%Y-%m-%d"),
                DateColumnDataType("end_date", "%Y-%m-%d"),
                StringColumnDataType("start_event_uri"),
                StringColumnDataType("end_event_uri"),
            ]
            metadata = GeoCSVFileMetadata(path, True, ",", "utf-8", columns)
            registry.add_data(key, metadata)
            registry.add_data(f"cog_input_{key}", metadata)

        current_path = self.root / "commune.parquet"
        self.connection.execute(
            "CREATE TABLE current_source (cleabs VARCHAR, code_insee VARCHAR, nom_officiel VARCHAR, geometrie GEOMETRY)"
        )
        for row in current_rows:
            self.connection.execute(
                f"""
                INSERT INTO current_source VALUES (
                    {sql_string(row['cleabs'])}, {sql_string(row['code'])},
                    {sql_string(row['label'])}, ST_GeomFromText({sql_string(row['wkt'])})
                )
                """
            )
        self.connection.execute(
            f"COPY (SELECT * FROM current_source) TO '{current_path}' (FORMAT PARQUET)"
        )
        associated_path = self.root / "associated.parquet"
        self.connection.execute(
            """
            CREATE TABLE associated_source (
                cleabs VARCHAR,
                code_insee VARCHAR,
                nom_officiel VARCHAR,
                code_insee_de_la_commune_de_rattach VARCHAR,
                geometrie GEOMETRY
            )
            """
        )
        for row in associated_rows:
            self.connection.execute(
                f"""
                INSERT INTO associated_source VALUES (
                    {sql_string(row['cleabs'])}, {sql_string(row['code'])},
                    {sql_string(row['label'])}, {sql_string(row['parent'])},
                    ST_GeomFromText({sql_string(row['wkt'])})
                )
                """
            )
        self.connection.execute(
            f"COPY (SELECT * FROM associated_source) TO '{associated_path}' (FORMAT PARQUET)"
        )
        registry.add_data(
            "adminexpress_communes", GeoParquetFileMetadata(current_path, [])
        )
        registry.add_data(
            "adminexpress_communes_associees_ou_deleguees",
            GeoParquetFileMetadata(associated_path, []),
        )
        return registry

    def _write_place_cache(
        self,
        registry: InfoCurrentStoredData,
        names: list[str],
        payload: dict[str, Any],
        *,
        raw_dir: Path | None = None,
    ) -> Path:
        catalog = load_entity_catalog(self.connection, registry, include_identities=False)
        group = _fusion_groups(catalog)[0]
        config = AcquisitionConfig().overpass
        query = _place_query(names, config.query_timeout)
        identities = [{"plan_id": group.plan_id, "labels": names}]
        cog_version = stable_hash(source_file_hashes(catalog))
        canonical = {"kind": "place_seed", "query": query}
        identity = request_identity(
            source="osm",
            endpoint=config.endpoint_url,
            request=canonical,
            targets=identities,
            cog_version=cog_version,
        )
        if raw_dir is None:
            raw_dir = self.root / "08_processing" / "raw"
        raw_dir.mkdir(parents=True, exist_ok=True)
        raw_path, manifest_path = cache_paths(raw_dir, identity["request_hash"])
        raw_path.write_text(json.dumps(payload), encoding="utf-8")
        write_response_manifest(
            manifest_path,
            source="osm",
            endpoint=config.endpoint_url,
            canonical_request=canonical,
            targets=identities,
            cog_version=cog_version,
            raw_path=raw_path,
        )
        return raw_dir

    def test_ohm_targets_exclude_french_communes_but_keep_foreign_history(self) -> None:
        rows = [
            {"registry_key": "insee_communes", "end_date": "2000-01-01"},
            {"registry_key": "insee_pays", "end_date": "2000-01-01"},
            {"registry_key": "insee_territoire", "end_date": None},
            {"registry_key": "insee_departements", "end_date": "2000-01-01"},
        ]
        selected = _targets(SimpleNamespace(rows=rows))
        self.assertEqual(
            [row["registry_key"] for row in selected],
            ["insee_pays", "insee_departements"],
        )

    def test_admin_express_associated_and_difference_are_exact(self) -> None:
        rows = [
            cog_row("uri/a", "N", "Abaucourt-lès-Souppleville", "1943-01-01", "1973-01-01", "event/fusion"),
            cog_row("uri/h", "H", "Hautecourt-lès-Broville", "1943-01-01", "1973-01-01", "event/fusion"),
            cog_row("uri/new", "N", "Abaucourt-Hautecourt", "1973-01-01", None, "event/fusion"),
        ]
        registry = self._registry(
            rows,
            [
                {
                    "cleabs": "NEW",
                    "code": "N",
                    "label": "Abaucourt-Hautecourt",
                    "wkt": "POLYGON((0 0,4 0,4 4,0 4,0 0))",
                }
            ],
            [
                {
                    "cleabs": "ASSOCIATED_H",
                    "code": "H",
                    "label": "Hautecourt-lès-Broville",
                    "parent": "N",
                    "wkt": "POLYGON((0 0,2 0,2 4,0 4,0 0))",
                }
            ],
        )
        output = build_french_commune_candidates(
            self.connection, registry, self.root / "09_processing"
        )
        path = str(output).replace("'", "''")
        candidates = self.connection.execute(
            f"""
            SELECT entity_uri, source, match_method, approximation, ST_Area(geometry)
            FROM read_parquet('{path}')
            ORDER BY entity_uri
            """
        ).fetchall()
        self.assertEqual(
            candidates,
            [
                ("uri/a", "adminexpress_difference", "adminexpress_difference", True, 8.0),
                ("uri/h", "adminexpress_associee_ou_deleguee", "adminexpress_associated_exact", False, 8.0),
            ],
        )
        union = self.connection.execute(
            f"""
            SELECT
                (SELECT ST_Area(ST_Union_Agg(geometry)) FROM read_parquet('{path}')),
                (SELECT ST_Area(ST_Intersection(a.geometry, h.geometry))
                 FROM read_parquet('{path}') a
                 JOIN read_parquet('{path}') h
                   ON a.entity_uri = 'uri/a' AND h.entity_uri = 'uri/h')
            """
        ).fetchone()
        self.assertIsNotNone(union)
        assert union is not None
        self.assertAlmostEqual(union[0], 16.0)
        self.assertAlmostEqual(union[1], 0.0)

    def test_voronoi_uses_offline_osm_place_nodes_and_clips_to_new_commune(self) -> None:
        rows = [
            cog_row("uri/a", "A", "Alpha", "1943-01-01", "1973-01-01", "event/fusion"),
            cog_row("uri/b", "B", "Beta", "1943-01-01", "1973-01-01", "event/fusion"),
            cog_row("uri/new", "N", "New", "1973-01-01", None, "event/fusion"),
        ]
        registry = self._registry(
            rows,
            [
                {
                    "cleabs": "NEW",
                    "code": "N",
                    "label": "New",
                    "wkt": "POLYGON((0 0,4 0,4 4,0 4,0 0))",
                }
            ],
            [],
        )
        payload = {
            "elements": [
                {
                    "type": "node",
                    "id": 101,
                    "lon": 1.0,
                    "lat": 2.0,
                    "tags": {"place": "town", "name": "Alpha", "ref:INSEE": "A"},
                },
                {
                    "type": "node",
                    "id": 102,
                    "lon": 3.0,
                    "lat": 2.0,
                    "tags": {"place": "village", "name": "Beta", "ref:INSEE": "B"},
                },
            ]
        }
        raw_dir = self._write_place_cache(
            registry,
            ["Alpha", "Beta"],
            payload,
            raw_dir=self.root / "provided-cache",
        )
        output = build_french_commune_candidates(
            self.connection,
            registry,
            self.root / "09_processing",
            acquisition_config=AcquisitionConfig(),
            offline=True,
            offline_raw_dir=raw_dir,
        )
        path = str(output).replace("'", "''")
        candidates = self.connection.execute(
            f"""
            SELECT entity_uri, source, match_method, approximation,
                   ST_Area(geometry), ST_Covers(
                       (SELECT CAST(geometrie AS GEOMETRY('OGC:CRS84'))
                        FROM fc_communes WHERE cleabs = 'NEW'), geometry
                   )
            FROM read_parquet('{path}')
            ORDER BY entity_uri
            """
        ).fetchall()
        self.assertEqual(len(candidates), 2)
        for uri, source, method, approximation, area, covered in candidates:
            self.assertEqual(source, "osm_voronoi")
            self.assertEqual(method, "osm_voronoi_approx")
            self.assertTrue(approximation)
            self.assertAlmostEqual(area, 8.0, delta=0.01)
            self.assertTrue(covered)
        union_area = self.connection.execute(
            f"SELECT ST_Area(ST_Union_Agg(geometry)) FROM read_parquet('{path}')"
        ).fetchone()
        self.assertIsNotNone(union_area)
        assert union_area is not None
        self.assertAlmostEqual(union_area[0], 16.0, delta=0.02)
        self.assertTrue(list((self.root / "08_processing" / "raw").glob("*.manifest.json")))

    def test_voronoi_coverage_anchors_cover_beyond_seed_hull(self) -> None:
        rows = [
            cog_row("uri/a", "A", "Alpha", "1943-01-01", "1973-01-01", "event/fusion"),
            cog_row("uri/b", "B", "Beta", "1943-01-01", "1973-01-01", "event/fusion"),
            cog_row("uri/new", "N", "New", "1973-01-01", None, "event/fusion"),
        ]
        registry = self._registry(
            rows,
            [
                {
                    "cleabs": "NEW",
                    "code": "N",
                    "label": "New",
                    "wkt": "POLYGON((0 0,10 0,10 10,0 10,0 0))",
                }
            ],
            [],
        )
        payload = {
            "elements": [
                {
                    "type": "node",
                    "id": 201,
                    "lon": 4.0,
                    "lat": 5.0,
                    "tags": {"place": "town", "name": "Alpha", "ref:INSEE": "A"},
                },
                {
                    "type": "node",
                    "id": 202,
                    "lon": 6.0,
                    "lat": 5.0,
                    "tags": {"place": "village", "name": "Beta", "ref:INSEE": "B"},
                },
            ]
        }
        raw_dir = self._write_place_cache(
            registry,
            ["Alpha", "Beta"],
            payload,
            raw_dir=self.root / "provided-cache",
        )
        output = build_french_commune_candidates(
            self.connection,
            registry,
            self.root / "09_processing",
            acquisition_config=AcquisitionConfig(),
            offline=True,
            offline_raw_dir=raw_dir,
        )
        path = str(output).replace("'", "''")
        union = self.connection.execute(
            f"""
            WITH cells AS (
                SELECT ST_Union_Agg(geometry) AS geometry
                FROM read_parquet('{path}')
            )
            SELECT
                ST_Area(cells.geometry),
                ST_Covers(
                    (SELECT CAST(geometrie AS GEOMETRY('OGC:CRS84'))
                     FROM fc_communes WHERE cleabs = 'NEW'),
                    cells.geometry
                )
            FROM cells
            """
        ).fetchone()
        self.assertIsNotNone(union)
        assert union is not None
        self.assertAlmostEqual(union[0], 100.0, delta=0.5)
        self.assertTrue(union[1])

    def test_voronoi_cache_first_reuses_supplied_response_without_network(self) -> None:
        rows = [
            cog_row("uri/a", "A", "Alpha", "1943-01-01", "1973-01-01", "event/fusion"),
            cog_row("uri/b", "B", "Beta", "1943-01-01", "1973-01-01", "event/fusion"),
            cog_row("uri/new", "N", "New", "1973-01-01", None, "event/fusion"),
        ]
        registry = self._registry(
            rows,
            [
                {
                    "cleabs": "NEW",
                    "code": "N",
                    "label": "New",
                    "wkt": "POLYGON((0 0,4 0,4 4,0 4,0 0))",
                }
            ],
            [],
        )
        payload = {
            "elements": [
                {
                    "type": "node",
                    "id": 101,
                    "lon": 1.0,
                    "lat": 2.0,
                    "tags": {"place": "town", "name": "Alpha", "ref:INSEE": "A"},
                },
                {
                    "type": "node",
                    "id": 102,
                    "lon": 3.0,
                    "lat": 2.0,
                    "tags": {"place": "village", "name": "Beta", "ref:INSEE": "B"},
                },
            ]
        }
        raw_dir = self._write_place_cache(
            registry,
            ["Alpha", "Beta"],
            payload,
            raw_dir=self.root / "provided-cache",
        )
        with patch(
            "rnipp_geo_data_collector.processings.osm_candidates.run_overpass_query",
            side_effect=AssertionError("cache-first attempted a network request"),
        ):
            output = build_french_commune_candidates(
                self.connection,
                registry,
                self.root / "09_processing",
                acquisition_config=AcquisitionConfig(),
                offline=False,
                offline_raw_dir=raw_dir,
                cache_first=True,
            )
        path = str(output).replace("'", "''")
        count_row = self.connection.execute(
            f"SELECT count(*) FROM read_parquet('{path}')"
        ).fetchone()
        self.assertIsNotNone(count_row)
        assert count_row is not None
        count = count_row[0]
        self.assertEqual(count, 2)
        self.assertTrue(list((self.root / "08_processing" / "raw").glob("*.json")))

    def test_missing_place_response_leaves_voronoi_case_unresolved(self) -> None:
        rows = [
            cog_row("uri/a", "A", "Alpha", "1943-01-01", "1973-01-01", "event/fusion"),
            cog_row("uri/b", "B", "Beta", "1943-01-01", "1973-01-01", "event/fusion"),
            cog_row("uri/new", "N", "New", "1973-01-01", None, "event/fusion"),
        ]
        registry = self._registry(
            rows,
            [
                {
                    "cleabs": "NEW",
                    "code": "N",
                    "label": "New",
                    "wkt": "POLYGON((0 0,4 0,4 4,0 4,0 0))",
                }
            ],
            [],
        )
        empty_cache = self.root / "empty-cache"
        empty_cache.mkdir()
        output = build_french_commune_candidates(
            self.connection,
            registry,
            self.root / "09_processing",
            acquisition_config=AcquisitionConfig(),
            offline=True,
            offline_raw_dir=empty_cache,
        )
        path = str(output).replace("'", "''")
        count_row = self.connection.execute(
            f"SELECT count(*) FROM read_parquet('{path}')"
        ).fetchone()
        self.assertIsNotNone(count_row)
        assert count_row is not None
        count = count_row[0]
        self.assertEqual(count, 0)
        with (self.root / "09_processing" / "french_commune_candidates_report.csv").open(
            encoding="utf-8", newline=""
        ) as stream:
            report = list(csv.DictReader(stream))
        self.assertEqual(len(report), 1)
        self.assertEqual(report[0]["mode"], "voronoi_incomplete")
        self.assertIn("No current cached OSM response for place_seed", report[0]["reason"])
        manifests = list((self.root / "08_processing" / "raw").glob("*.manifest.json"))
        self.assertEqual(len(manifests), 1)
        self.assertIn("No current cached OSM response", json.loads(manifests[0].read_text())["error"])


if __name__ == "__main__":
    unittest.main()
