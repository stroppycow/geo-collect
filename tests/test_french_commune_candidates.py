from __future__ import annotations

import csv
import json
import tempfile
import unittest
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from unittest.mock import patch

import duckdb

from rnipp_geo_data_collector.acquisition.config import AcquisitionConfig
from rnipp_geo_data_collector.acquisition.suppliers.qlever.config import (
    QleverSupplierConfig,
)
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
    _create_input_tables,
    _fusion_groups,
    _place_query,
    _supplementary_name_variants,
    _supplementary_place_query,
    _target_bbox,
    build_french_commune_candidates,
)
from rnipp_geo_data_collector.processings.frugal_http import RemoteEndpointError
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
        payload: dict[str, Any] | None,
        *,
        raw_dir: Path | None = None,
        error: str | None = None,
        attempted_at: Any = AUTO_ATTEMPTED_AT,
    ) -> Path:
        catalog = load_entity_catalog(self.connection, registry, include_identities=False)
        group = _fusion_groups(catalog)[0]
        config = AcquisitionConfig().overpass
        # Mirror the production identity: the query is restricted to the
        # target-commune bbox derived from the Admin Express contour.
        _create_input_tables(self.connection, registry)
        bbox = _target_bbox(self.connection, "NEW")
        self.assertIsNotNone(bbox)
        query = _place_query(names, config.query_timeout, bbox)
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
        if payload is not None:
            raw_path.write_text(json.dumps(payload), encoding="utf-8")
        write_response_manifest(
            manifest_path,
            source="osm",
            endpoint=config.endpoint_url,
            canonical_request=canonical,
            targets=identities,
            cog_version=cog_version,
            raw_path=raw_path,
            error=error,
            attempted_at=attempted_at,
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
            SELECT entity_uri, source, match_method, status, approximation, ST_Area(geometry)
            FROM read_parquet('{path}')
            ORDER BY entity_uri
            """
        ).fetchall()
        self.assertEqual(
            candidates,
            [
                (
                    "uri/a",
                    "adminexpress_difference",
                    "adminexpress_difference",
                    "proposed",
                    True,
                    8.0,
                ),
                (
                    "uri/h",
                    "adminexpress_associee_ou_deleguee",
                    "adminexpress_associated_exact",
                    "proposed",
                    False,
                    8.0,
                ),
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

    def test_associated_candidate_outside_target_is_not_produced(self) -> None:
        # Rule R1 precondition "inclusion dans le parent": an associated
        # contour outside the target commune contour is not usable evidence.
        rows = [
            cog_row("uri/a", "A", "Alpha", "1943-01-01", "1973-01-01", "event/fusion"),
            cog_row("uri/h", "H", "Haut", "1943-01-01", "1973-01-01", "event/fusion"),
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
            [
                {
                    "cleabs": "ASSOC_A",
                    "code": "A",
                    "label": "Alpha",
                    "parent": "N",
                    "wkt": "POLYGON((10 10,12 10,12 12,10 12,10 10))",
                },
                {
                    "cleabs": "ASSOC_H",
                    "code": "H",
                    "label": "Haut",
                    "parent": "N",
                    "wkt": "POLYGON((0 0,2 0,2 4,0 4,0 0))",
                },
            ],
        )
        output = build_french_commune_candidates(
            self.connection, registry, self.root / "09_processing"
        )
        path = str(output).replace("'", "''")
        candidates = self.connection.execute(
            f"""
            SELECT entity_uri, source, match_method, status, ST_Area(geometry)
            FROM read_parquet('{path}')
            ORDER BY entity_uri, source
            """
        ).fetchall()
        # uri/a has no associated evidence (not covered by NEW); its contour
        # is recomputed dynamically by rule R2 at resolution time.  uri/h
        # keeps its covered associated evidence.
        self.assertEqual(
            candidates,
            [
                (
                    "uri/h",
                    "adminexpress_associee_ou_deleguee",
                    "adminexpress_associated_exact",
                    "proposed",
                    8.0,
                ),
            ],
        )

    def test_place_query_accepts_quarter_among_the_place_values(self) -> None:
        query = _place_query(["Aigueblanche"], 25, (45.0, 6.0, 46.0, 7.0))
        self.assertIn('node["place"~"^(city|town|village|hamlet|quarter)$"]', query)
        self.assertIn("(45.0,6.0,46.0,7.0)", query)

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

    def _run_two_pass(
        self,
        sources: list[tuple[str, str, str]],
        first: list[dict[str, Any]],
        supplement: list[dict[str, Any]],
        associated: list[dict[str, str]] | None = None,
    ) -> dict[str, tuple[Any, ...]]:
        """Build candidates with one stubbed response per request kind."""

        rows = [
            cog_row(uri, code, label, "1943-01-01", "1973-01-01", "event/fusion")
            for uri, code, label in sources
        ]
        rows.append(cog_row("uri/new", "N", "New", "1973-01-01", None, "event/fusion"))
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
            associated or [],
        )
        self.kinds: list[str] = []

        def load(**kwargs: Any) -> tuple[Any, ...]:
            self.kinds.append(kwargs["request_kind"])
            elements = first if kwargs["request_kind"] == "place_seed" else supplement
            return {"elements": elements}, "hash", None, False, False

        with patch(
            "rnipp_geo_data_collector.processings.french_commune_candidates."
            "_load_or_fetch_response",
            load,
        ):
            output = build_french_commune_candidates(
                self.connection,
                registry,
                self.root / "09_processing",
                acquisition_config=AcquisitionConfig(),
                offline=True,
            )
        path = str(output).replace("'", "''")
        count = self.connection.execute(
            f"SELECT count(*) FROM read_parquet('{path}')"
        ).fetchone()
        if count == (0,):
            # An empty export has no geometry type to compute an area from.
            return {}
        found = self.connection.execute(
            f"""
            SELECT entity_uri, match_method, status, source_period, source_id,
                   ST_Area(geometry)
            FROM read_parquet('{path}')
            """
        ).fetchall()
        return {row[0]: row[1:] for row in found}

    @staticmethod
    def _node(node_id: int, lon: float, name: str, place: str) -> dict[str, Any]:
        return {
            "type": "node",
            "id": node_id,
            "lon": lon,
            "lat": 2.0,
            "tags": {"place": place, "name": name},
        }

    @staticmethod
    def _centre(node_id: int) -> dict[str, Any]:
        return {
            "type": "relation",
            "id": 7,
            "members": [{"type": "node", "ref": node_id, "role": "admin_centre"}],
        }

    def test_supplementary_request_finds_other_spellings(self) -> None:
        # Ailly-sur-Noye: OSM spells the former communes without hyphens.
        self.assertIn(
            "Berny sur Noye", _supplementary_name_variants("Berny-sur-Noye")
        )
        query = _supplementary_place_query({"Acquin"}, 25, (50.0, 2.0, 51.0, 3.0), "62008")
        self.assertIn('["ref:INSEE"="62008"]', query)
        self.assertIn('node(r.c:"admin_centre")', query)
        ailly = self._node(1, 1.0, "Ailly", "village")
        found = self._run_two_pass(
            [("uri/a", "N", "Ailly"), ("uri/b", "B", "Berny-sur-Noye")],
            [ailly],
            [ailly, self._node(2, 3.0, "Berny sur Noye", "hamlet"), self._centre(1)],
        )
        self.assertEqual(self.kinds, ["place_seed", "place_seed_supplement"])
        self.assertEqual(set(found), {"uri/a", "uri/b"})
        for method, status, period, _source_id, area in found.values():
            self.assertEqual(method, "osm_voronoi_approx")
            self.assertEqual(status, "proposed")
            self.assertEqual(period, "1943-01-01/1973-01-01")
            self.assertAlmostEqual(area, 8.0, delta=0.01)

    def test_minor_place_never_competes_with_a_primary_place(self) -> None:
        found = self._run_two_pass(
            [("uri/a", "N", "Alpha"), ("uri/b", "B", "Beta")],
            [self._node(1, 1.0, "Alpha", "village")],
            [
                self._node(3, 2.0, "Alpha", "locality"),
                self._node(4, 3.0, "Beta", "locality"),
            ],
        )
        self.assertTrue(found["uri/a"][3].endswith("node/1"))
        self.assertTrue(found["uri/b"][3].endswith("node/4"))

    def test_admin_centre_seeds_the_only_missing_predecessor(self) -> None:
        found = self._run_two_pass(
            [("uri/a", "N", "Acquin"), ("uri/b", "B", "Beta")],
            [self._node(2, 3.0, "Beta", "hamlet")],
            [self._node(9, 1.0, "New", "village"), self._centre(9)],
        )
        self.assertEqual(set(found), {"uri/a", "uri/b"})
        self.assertTrue(found["uri/a"][3].endswith("node/9"))

    def test_admin_centre_is_refused_when_it_cannot_be_the_missing_seat(self) -> None:
        centre = [self._node(9, 1.0, "New", "village"), self._centre(9)]
        beta = self._node(2, 3.0, "Beta", "hamlet")
        cases = {
            # The missing commune does not carry the code of the new one.
            "other_code": ([("uri/a", "A", "Alpha"), ("uri/b", "N", "Beta")], [beta], centre),
            # Two predecessors are missing.
            "two_missing": ([("uri/a", "N", "Alpha"), ("uri/b", "B", "Beta")], [], centre),
            # The centre already is the seed of the sibling.
            "used": (
                [("uri/a", "N", "Alpha"), ("uri/b", "B", "Beta")],
                [beta],
                [beta, self._centre(2)],
            ),
        }
        for name, arguments in cases.items():
            with self.subTest(name):
                for table in ("current_source", "associated_source"):
                    self.connection.execute(f"DROP TABLE IF EXISTS {table}")
                self.assertEqual(self._run_two_pass(*arguments), {})

    def test_voronoi_reserves_known_associated_contours(self) -> None:
        # The exact contour of Gamma is left to rule R1: the cells of the two
        # unknown communes tile the remainder without overlapping it.
        found = self._run_two_pass(
            [("uri/a", "N", "Alpha"), ("uri/b", "B", "Beta"), ("uri/g", "G", "Gamma")],
            [
                self._node(1, 1.5, "Alpha", "village"),
                self._node(2, 3.5, "Beta", "village"),
            ],
            [],
            [
                {
                    "cleabs": "ASSOC_G",
                    "code": "G",
                    "label": "Gamma",
                    "parent": "N",
                    "wkt": "POLYGON((0 0,1 0,1 4,0 4,0 0))",
                }
            ],
        )
        self.assertEqual(found["uri/g"][0], "adminexpress_associated_exact")
        self.assertEqual(found["uri/a"][0], "osm_voronoi_approx")
        self.assertAlmostEqual(
            found["uri/a"][4] + found["uri/b"][4], 12.0, delta=0.01
        )

    def test_associated_contour_equal_to_the_merged_commune_is_ignored(self) -> None:
        found = self._run_two_pass(
            [("uri/a", "A", "Alpha"), ("uri/b", "B", "Beta"), ("uri/g", "G", "Gamma")],
            [
                self._node(1, 0.5, "Alpha", "village"),
                self._node(2, 2.0, "Beta", "village"),
                self._node(3, 3.5, "Gamma", "village"),
            ],
            [],
            associated=[
                {
                    "cleabs": "ASSOC-G",
                    "code": "G",
                    "label": "Gamma",
                    "parent": "NEW",
                    "wkt": "POLYGON((0 0,4 0,4 4,0 4,0 0))",
                }
            ],
        )

        self.assertEqual({row[0] for row in found.values()}, {"osm_voronoi_approx"})
        self.assertEqual(set(found), {"uri/a", "uri/b", "uri/g"})
        self.assertAlmostEqual(sum(row[-1] for row in found.values()), 16.0)

    def test_voronoi_accepts_quarter_place_nodes_as_seeds(self) -> None:
        # The real Aigueblanche and Bellecombe seats are tagged
        # ``place=quarter`` inside the merged commune: they must be accepted
        # as Voronoi seeds exactly like city/town/village/hamlet nodes.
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
                    "tags": {"place": "quarter", "name": "Alpha", "ref:INSEE": "A"},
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
            SELECT entity_uri, match_method
            FROM read_parquet('{path}')
            ORDER BY entity_uri
            """
        ).fetchall()
        self.assertEqual(
            candidates,
            [("uri/a", "osm_voronoi_approx"), ("uri/b", "osm_voronoi_approx")],
        )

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

    def test_voronoi_fallback_is_fetched_per_plan_with_target_bbox(self) -> None:
        rows = [
            cog_row("uri/a1", "A1", "Alphaone", "1943-01-01", "1973-01-01", "event/fusion-1"),
            cog_row("uri/b1", "B1", "Betaone", "1943-01-01", "1973-01-01", "event/fusion-1"),
            cog_row("uri/new1", "N1", "New1", "1973-01-01", None, "event/fusion-1"),
            cog_row("uri/a2", "A2", "Alphatwo", "1943-01-01", "1973-01-01", "event/fusion-2"),
            cog_row("uri/b2", "B2", "Betatwo", "1943-01-01", "1973-01-01", "event/fusion-2"),
            cog_row("uri/new2", "N2", "New2", "1973-01-01", None, "event/fusion-2"),
        ]
        registry = self._registry(
            rows,
            [
                {
                    "cleabs": "NEW1",
                    "code": "N1",
                    "label": "New1",
                    "wkt": "POLYGON((0 0,2 0,2 2,0 2,0 0))",
                },
                {
                    "cleabs": "NEW2",
                    "code": "N2",
                    "label": "New2",
                    "wkt": "POLYGON((10 10,12 10,12 12,10 12,10 10))",
                },
            ],
            [],
        )
        queries: list[str] = []

        def fake_query(session: Any, config: Any, query: str) -> dict[str, Any]:
            queries.append(query)
            if "Alphaone" in query:
                return {
                    "elements": [
                        {
                            "type": "node",
                            "id": 301,
                            "lon": 0.5,
                            "lat": 0.5,
                            "tags": {"place": "town", "name": "Alphaone", "ref:INSEE": "A1"},
                        },
                        {
                            "type": "node",
                            "id": 302,
                            "lon": 1.5,
                            "lat": 1.5,
                            "tags": {"place": "village", "name": "Betaone", "ref:INSEE": "B1"},
                        },
                    ]
                }
            return {
                "elements": [
                    {
                        "type": "node",
                        "id": 303,
                        "lon": 10.5,
                        "lat": 10.5,
                        "tags": {"place": "town", "name": "Alphatwo", "ref:INSEE": "A2"},
                    },
                    {
                        "type": "node",
                        "id": 304,
                        "lon": 11.5,
                        "lat": 11.5,
                        "tags": {"place": "village", "name": "Betatwo", "ref:INSEE": "B2"},
                    },
                ]
            }

        with patch(
            "rnipp_geo_data_collector.processings.osm_candidates.run_overpass_query",
            side_effect=fake_query,
        ):
            output = build_french_commune_candidates(
                self.connection,
                registry,
                self.root / "09_processing",
                acquisition_config=AcquisitionConfig(),
                offline=False,
            )
        # One request per fusion plan, each restricted to its own target
        # bbox and carrying a single-plan cache identity.
        self.assertEqual(len(queries), 2)
        first_group = [query for query in queries if "Alphaone" in query]
        second_group = [query for query in queries if "Alphatwo" in query]
        self.assertEqual(len(first_group), 1)
        self.assertEqual(len(second_group), 1)
        self.assertIn("(0.0,0.0,2.0,2.0)", first_group[0])
        self.assertIn("Betaone", first_group[0])
        self.assertIn("(10.0,10.0,12.0,12.0)", second_group[0])
        self.assertIn("Betatwo", second_group[0])
        path = str(output).replace("'", "''")
        candidates = self.connection.execute(
            f"SELECT entity_uri, source FROM read_parquet('{path}')"
        ).fetchall()
        self.assertEqual(
            sorted(candidates),
            sorted(
                [
                    ("uri/a1", "osm_voronoi"),
                    ("uri/b1", "osm_voronoi"),
                    ("uri/a2", "osm_voronoi"),
                    ("uri/b2", "osm_voronoi"),
                ]
            ),
        )

    def test_voronoi_reuses_recent_error_manifest_without_network(self) -> None:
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
        recorded = "Request error while querying Overpass: Response ended prematurely"
        raw_dir = self._write_place_cache(
            registry,
            ["Alpha", "Beta"],
            None,
            raw_dir=self.root / "08_processing" / "raw",
            error=recorded,
        )
        manifest_path = next(raw_dir.glob("*.manifest.json"))
        attempted_before = json.loads(manifest_path.read_text(encoding="utf-8"))["attempted_at"]
        with patch(
            "rnipp_geo_data_collector.processings.osm_candidates.run_overpass_query",
            side_effect=AssertionError("negative cache attempted a network request"),
        ):
            output = build_french_commune_candidates(
                self.connection,
                registry,
                self.root / "09_processing",
                acquisition_config=AcquisitionConfig(),
                offline=False,
            )
        path = str(output).replace("'", "''")
        count_row = self.connection.execute(
            f"SELECT count(*) FROM read_parquet('{path}')"
        ).fetchone()
        self.assertIsNotNone(count_row)
        assert count_row is not None
        self.assertEqual(count_row[0], 0)
        with (self.root / "09_processing" / "french_commune_candidates_report.csv").open(
            encoding="utf-8", newline=""
        ) as stream:
            report = list(csv.DictReader(stream))
        self.assertEqual(len(report), 1)
        self.assertEqual(report[0]["mode"], "voronoi_incomplete")
        self.assertIn("missing or ambiguous OSM place seeds", report[0]["reason"])
        self.assertIn(recorded, report[0]["reason"])
        # The error manifest is reused as-is: not rewritten, never a geometry.
        manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
        self.assertEqual(manifest["error"], recorded)
        self.assertEqual(manifest["attempted_at"], attempted_before)
        self.assertIsNone(manifest["response_hash"])

    def test_voronoi_retry_failed_errors_forces_fresh_query(self) -> None:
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
        self._write_place_cache(
            registry,
            ["Alpha", "Beta"],
            None,
            raw_dir=self.root / "08_processing" / "raw",
            error="Request error while querying Overpass: Response ended prematurely",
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
        with patch(
            "rnipp_geo_data_collector.processings.osm_candidates.run_overpass_query",
            return_value=payload,
        ) as query:
            output = build_french_commune_candidates(
                self.connection,
                registry,
                self.root / "09_processing",
                acquisition_config=AcquisitionConfig(),
                offline=False,
                retry_failed_errors=True,
            )
        query.assert_called_once()
        path = str(output).replace("'", "''")
        count_row = self.connection.execute(
            f"SELECT count(*) FROM read_parquet('{path}')"
        ).fetchone()
        self.assertIsNotNone(count_row)
        assert count_row is not None
        self.assertEqual(count_row[0], 2)
        # The successful fetch replaced the negatively cached error manifest.
        manifest_path = next((self.root / "08_processing" / "raw").glob("*.manifest.json"))
        manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
        self.assertIsNone(manifest["error"])
        self.assertIsNotNone(manifest["response_hash"])

    def test_voronoi_expired_error_manifest_is_retried(self) -> None:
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
        expired = (datetime.now(UTC) - timedelta(hours=25)).isoformat()
        self._write_place_cache(
            registry,
            ["Alpha", "Beta"],
            None,
            raw_dir=self.root / "08_processing" / "raw",
            error="Request error while querying Overpass: Response ended prematurely",
            attempted_at=expired,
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
        with patch(
            "rnipp_geo_data_collector.processings.osm_candidates.run_overpass_query",
            return_value=payload,
        ) as query:
            output = build_french_commune_candidates(
                self.connection,
                registry,
                self.root / "09_processing",
                acquisition_config=AcquisitionConfig(),
                offline=False,
            )
        # The default 24 h negative-cache TTL expired: the request is retried.
        query.assert_called_once()
        path = str(output).replace("'", "''")
        count_row = self.connection.execute(
            f"SELECT count(*) FROM read_parquet('{path}')"
        ).fetchone()
        self.assertIsNotNone(count_row)
        assert count_row is not None
        self.assertEqual(count_row[0], 2)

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

    def test_voronoi_endpoint_failure_stops_the_remaining_plans(self) -> None:
        rows = [
            cog_row("uri/a1", "A1", "Alphaone", "1943-01-01", "1973-01-01", "event/fusion-1"),
            cog_row("uri/b1", "B1", "Betaone", "1943-01-01", "1973-01-01", "event/fusion-1"),
            cog_row("uri/new1", "N1", "New1", "1973-01-01", None, "event/fusion-1"),
            cog_row("uri/a2", "A2", "Alphatwo", "1943-01-01", "1973-01-01", "event/fusion-2"),
            cog_row("uri/b2", "B2", "Betatwo", "1943-01-01", "1973-01-01", "event/fusion-2"),
            cog_row("uri/new2", "N2", "New2", "1973-01-01", None, "event/fusion-2"),
        ]
        registry = self._registry(
            rows,
            [
                {
                    "cleabs": "NEW1",
                    "code": "N1",
                    "label": "New1",
                    "wkt": "POLYGON((0 0,2 0,2 2,0 2,0 0))",
                },
                {
                    "cleabs": "NEW2",
                    "code": "N2",
                    "label": "New2",
                    "wkt": "POLYGON((10 10,12 10,12 12,10 12,10 10))",
                },
            ],
            [],
        )
        # Fallback disabled: an endpoint-level failure must stop the batch.
        config = AcquisitionConfig(qlever=QleverSupplierConfig(enabled=False))
        with patch(
            "rnipp_geo_data_collector.processings.osm_candidates.run_overpass_query",
            side_effect=RemoteEndpointError("HTTP 503 from Overpass: saturated"),
        ) as query:
            output = build_french_commune_candidates(
                self.connection,
                registry,
                self.root / "09_processing",
                acquisition_config=config,
                offline=False,
            )
        # Circuit breaker: the first plan was attempted, the second one was
        # never queried (no manifest is written for untried requests).
        self.assertEqual(query.call_count, 1)
        path = str(output).replace("'", "''")
        count_row = self.connection.execute(
            f"SELECT count(*) FROM read_parquet('{path}')"
        ).fetchone()
        self.assertIsNotNone(count_row)
        assert count_row is not None
        self.assertEqual(count_row[0], 0)
        with (self.root / "09_processing" / "french_commune_candidates_report.csv").open(
            encoding="utf-8", newline=""
        ) as stream:
            report = list(csv.DictReader(stream))
        self.assertEqual(len(report), 2)
        for item in report:
            self.assertEqual(item["mode"], "voronoi_incomplete")
            self.assertIn("HTTP 503 from Overpass: saturated", item["reason"])
        manifests = list((self.root / "08_processing" / "raw").glob("*.manifest.json"))
        self.assertEqual(manifests, [])


if __name__ == "__main__":
    unittest.main()
