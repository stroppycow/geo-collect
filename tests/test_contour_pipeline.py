from __future__ import annotations

import csv
import json
import tempfile
import unittest
from pathlib import Path
from typing import Any

import duckdb

from rnipp_geo_data_collector.acquisition.config import AcquisitionConfig
from rnipp_geo_data_collector.contours.history import build_historical_contour_proposals
from rnipp_geo_data_collector.contours.materialize import materialize_validated_contours
from rnipp_geo_data_collector.contours.model import (
    DEFAULT_RULES_VERSION,
    write_review_decisions,
)
from rnipp_geo_data_collector.contours.resolution import (
    load_candidate_info,
    resolve_contour_candidates,
)
from rnipp_geo_data_collector.metadata import (
    BooleanColumnDataType,
    DateColumnDataType,
    GeoCSVFileMetadata,
    GeometryColumnDataType,
    GeoParquetFileMetadata,
    InfoCurrentStoredData,
    StringColumnDataType,
)
from rnipp_geo_data_collector.processings.osm_candidates import acquire_osm_candidates

CHAIN_KEYS = (
    "insee_departements",
    "insee_collectivites_outremer",
    "insee_districts",
    "insee_circonscriptions",
    "insee_arrondissements_municipaux",
    "insee_communes",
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


def row(uri: str, code: str, start: str, end: str | None = None, start_event: str | None = None, end_event: str | None = None) -> dict[str, str | None]:
    return {
        "uri": uri,
        "insee_code": code,
        "label": uri,
        "start_date": start,
        "end_date": end,
        "start_event_uri": start_event,
        "end_event_uri": end_event,
    }


def make_registry(
    root: Path,
    connection: duckdb.DuckDBPyConnection,
    *,
    commune_rows: list[dict[str, Any]] | None = None,
    department_rows: list[dict[str, Any]] | None = None,
    pays_rows: list[dict[str, Any]] | None = None,
    missing_uris: set[str] | None = None,
    extra_columns: dict[str, list[Any]] | None = None,
) -> InfoCurrentStoredData:
    registry = InfoCurrentStoredData()
    missing_uris = missing_uris or set()
    extra_columns = extra_columns or {}
    for index, key in enumerate((*CHAIN_KEYS, *IDENTITY_KEYS)):
        path = root / f"{key}.csv"
        if key == "insee_communes" and commune_rows is not None:
            rows = commune_rows
        elif key == "insee_departements" and department_rows is not None:
            rows = department_rows
        elif key == "insee_pays" and pays_rows is not None:
            rows = pays_rows
        else:
            rows = [row(f"uri/{index}", f"{index:03d}", "2020-01-01")]
        columns = [
            StringColumnDataType("uri"),
            StringColumnDataType("insee_code"),
            StringColumnDataType("label"),
            DateColumnDataType("start_date", "%Y-%m-%d"),
            DateColumnDataType("end_date", "%Y-%m-%d"),
            StringColumnDataType("start_event_uri"),
            StringColumnDataType("end_event_uri"),
            # Rule R6 needs the COG membership flags (``parent_uri`` on
            # communes, ``is_france_metropolitaine`` on departments).
            *extra_columns.get(key, []),
        ]
        names = [column.name for column in columns]
        with path.open("w", encoding="utf-8", newline="") as stream:
            writer = csv.writer(stream)
            writer.writerow(names)
            for item in rows:
                writer.writerow([item.get(name) for name in names])
        metadata = GeoCSVFileMetadata(path, True, ",", "utf-8", columns)
        registry.add_data(key, metadata)
        registry.add_data(f"cog_input_{key}", metadata)

    for key in CHAIN_KEYS:
        original = registry.get_data(key)
        if not isinstance(original, GeoCSVFileMetadata):
            raise TypeError(f"Expected CSV metadata for {key}")
        parquet = root / f"{key}_step07.parquet"
        if key == "insee_communes":
            geometry = f"""CASE
                WHEN uri IN ({','.join(repr(value) for value in sorted(missing_uris)) or "NULL"}) THEN NULL
                WHEN end_date IS NULL THEN ST_SetCRS(ST_GeomFromText('POINT(2 48)'), 'OGC:CRS84')
                ELSE NULL END"""
        else:
            geometry = "CASE WHEN end_date IS NULL THEN ST_SetCRS(ST_GeomFromText('POINT(2 48)'), 'OGC:CRS84') ELSE NULL END"
        source = f"""CASE WHEN {geometry} IS NOT NULL THEN 'adminexpress' ELSE NULL END"""
        connection.execute(
            f"""
            COPY (
                SELECT *, {geometry} AS geometry, {source} AS geometry_source
                FROM ({original.get_duckdb_sql_import_query()})
            ) TO '{parquet}' (FORMAT PARQUET)
            """
        )
        metadata = GeoParquetFileMetadata(
            parquet,
            original.colnames + [GeometryColumnDataType("geometry"), StringColumnDataType("geometry_source")],
        )
        registry.replace_data(key, metadata)
        registry.add_data(f"cog_step07_{key}", metadata)
    return registry


class SpatialPipelineTests(unittest.TestCase):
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

    def tearDown(self) -> None:
        self.connection.close()
        self.temporary.cleanup()

    def test_final_exports_preserve_rows_and_provenance(self) -> None:
        registry = make_registry(self.root, self.connection)
        result = resolve_contour_candidates(self.connection, registry, self.root / "16_processing")
        self.assertTrue(result.computation.resolved)
        final = materialize_validated_contours(self.connection, registry, self.root / "18_processing")
        for key in (*CHAIN_KEYS, *IDENTITY_KEYS):
            self.assertTrue(final[key].is_file())
            count_row = self.connection.execute(f"SELECT count(*) FROM read_parquet('{final[key]}')").fetchone()
            assert count_row is not None
            self.assertEqual(count_row[0], 1)
        communes = self.connection.execute(
            f"SELECT geometry IS NOT NULL, geometry_source, provenance_id, review_status FROM read_parquet('{final['insee_communes']}')"
        ).fetchone()
        assert communes is not None
        self.assertEqual(communes[0], True)
        self.assertEqual(communes[1], "adminexpress")
        self.assertIsNotNone(communes[2])
        self.assertEqual(communes[3], "validated")
        pays = self.connection.execute(
            f"SELECT geometry IS NULL, review_status FROM read_parquet('{final['insee_pays']}')"
        ).fetchone()
        assert pays is not None
        self.assertEqual(pays, (True, "needs_review"))
        self.assertTrue((self.root / "18_processing" / "manifest.json").is_file())

    def test_validated_partition_is_materialized(self) -> None:
        registry = make_registry(
            self.root,
            self.connection,
            commune_rows=[row("uri/a", "01001", "2000-01-01", "2001-01-01")],
        )
        partition_dir = self.root / "11_processing"
        partition_dir.mkdir()
        partition_path = partition_dir / "maroc_cog_1943_1956.parquet"
        self.connection.execute(
            f"""
            COPY (
                SELECT
                    '01001' AS insee_code,
                    DATE '2000-01-01' AS start_date,
                    DATE '2001-01-01' AS end_date,
                    false AS needs_review,
                    'validated approximate partition' AS notes,
                    'external_approx_test' AS geometry_source,
                    ST_SetCRS(ST_GeomFromText('POINT(2 48)'), 'OGC:CRS84') AS geometry
            ) TO '{partition_path}' (FORMAT PARQUET)
            """
        )
        (partition_dir / "rapport_qualite.csv").write_text(
            "insee_code,a_valider\n01001,False\n", encoding="utf-8"
        )
        (partition_dir / "gates.json").write_text(
            json.dumps(
                {
                    "checks": {"union_egale_emprise": True},
                    "inputs": {"entites.csv": "input-hash"},
                    "spec": {"registry": "morocco_protectorate_1943_1956"},
                }
            ),
            encoding="utf-8",
        )
        registry.add_data(
            "morocco_protectorate_1943_1956",
            GeoParquetFileMetadata(
                partition_path,
                [
                    StringColumnDataType("insee_code"),
                    DateColumnDataType("start_date", "%Y-%m-%d"),
                    DateColumnDataType("end_date", "%Y-%m-%d"),
                    BooleanColumnDataType("needs_review"),
                    StringColumnDataType("notes"),
                    StringColumnDataType("geometry_source"),
                    GeometryColumnDataType("geometry"),
                ],
            ),
        )
        result = resolve_contour_candidates(
            self.connection, registry, self.root / "16_processing"
        )
        entity_key = "insee_communes|uri/a"
        self.assertIn(entity_key, result.computation.resolved)
        partition_candidate = self.connection.execute(
            f"SELECT match_method, status FROM contour_candidates WHERE entity_key = '{entity_key}'"
        ).fetchone()
        self.assertEqual(partition_candidate, ("partition_validated", "proposed"))
        final = materialize_validated_contours(
            self.connection, registry, self.root / "18_processing"
        )
        status = self.connection.execute(
            f"""SELECT geometry IS NOT NULL, review_status, approximation,
                       source_period, geometry_source, geometry_method
                FROM read_parquet('{final['insee_communes']}') WHERE uri = 'uri/a'"""
        ).fetchone()
        self.assertEqual(
            status,
            (
                True,
                "validated",
                True,
                "2000-01-01/2001-01-01",
                "external_approx_test",
                "external_approx_test:partition",
            ),
        )

        gates_path = partition_dir / "gates.json"
        gates = json.loads(gates_path.read_text(encoding="utf-8"))
        gates["checks"]["union_egale_emprise"] = False
        gates_path.write_text(json.dumps(gates), encoding="utf-8")
        failed = resolve_contour_candidates(
            self.connection, registry, self.root / "16_failed_gates"
        )
        self.assertNotIn(entity_key, failed.computation.resolved)

    def test_historical_proposal_can_be_reviewed(self) -> None:
        commune_rows = [
            row("uri/a", "01001", "2000-01-01", "2001-01-01", end_event="event/a")
        ]
        department_rows = [
            row("uri/b", "01", "2001-01-01", start_event="event/a")
        ]
        registry = make_registry(
            self.root,
            self.connection,
            commune_rows=commune_rows,
            department_rows=department_rows,
        )
        resolve_contour_candidates(self.connection, registry, self.root / "16_processing")
        build_historical_contour_proposals(self.connection, registry, self.root / "17_processing")
        graph_candidates = [item for item in load_candidate_info(self.connection) if item["source"] == "cog_graph"]
        self.assertEqual(len(graph_candidates), 1)
        item = graph_candidates[0]
        decision = {
            "entity_uri": item["entity_uri"],
            "cog_row_hash": item["cog_row_hash"],
            "candidate_id": item["candidate_id"],
            "candidate_hash": item["candidate_hash"],
            "rules_version": DEFAULT_RULES_VERSION,
            "decision": "accept",
            "note": "reviewed cross-type event",
            "reviewer": "test",
            "decided_at": "2026-01-01T00:00:00Z",
        }
        sidecar = self.root / "review.json"
        write_review_decisions(sidecar, [decision])
        final = materialize_validated_contours(
            self.connection, registry, self.root / "18_processing", review_file=sidecar
        )
        commune_statuses = self.connection.execute(
            f"SELECT uri, geometry IS NOT NULL, review_status FROM read_parquet('{final['insee_communes']}') ORDER BY uri"
        ).fetchall()
        pays_statuses = self.connection.execute(
            f"SELECT uri, geometry IS NOT NULL, review_status FROM read_parquet('{final['insee_departements']}') ORDER BY uri"
        ).fetchall()
        statuses = commune_statuses + pays_statuses
        self.assertEqual(statuses, [("uri/a", True, "validated"), ("uri/b", True, "validated")])
        with (self.root / "18_processing" / "quality_report.csv").open(
            encoding="utf-8", newline=""
        ) as stream:
            quality = list(csv.DictReader(stream))
        self.assertFalse(any(item["code"] == "stale_decision" for item in quality))
        with (self.root / "18_processing" / "review_queue.csv").open(
            encoding="utf-8", newline=""
        ) as stream:
            review = list(csv.DictReader(stream))
        self.assertFalse(
            any(item["entity_uri"] in {"uri/a", "uri/b"} for item in review)
        )

        # The next annual run can reuse the exact decision from the manifest
        # without asking the reviewer to supply the sidecar again.
        previous_manifest = json.loads(
            (self.root / "18_processing" / "manifest.json").read_text(encoding="utf-8")
        )
        replay = materialize_validated_contours(
            self.connection,
            registry,
            self.root / "18_replay",
            previous_manifest=previous_manifest,
        )
        replay_commune_statuses = self.connection.execute(
            f"SELECT uri, geometry IS NOT NULL, review_status FROM read_parquet('{replay['insee_communes']}') ORDER BY uri"
        ).fetchall()
        replay_pays_statuses = self.connection.execute(
            f"SELECT uri, geometry IS NOT NULL, review_status FROM read_parquet('{replay['insee_departements']}') ORDER BY uri"
        ).fetchall()
        replay_statuses = replay_commune_statuses + replay_pays_statuses
        self.assertEqual(replay_statuses, statuses)
        with (self.root / "18_replay" / "annual_delta.csv").open(
            encoding="utf-8", newline=""
        ) as stream:
            delta = list(csv.DictReader(stream))
        self.assertTrue(
            any(
                item["change_type"] == "decision"
                and item["decision_status"] == "reused"
                for item in delta
            )
        )

    def test_validated_partition_is_not_replaced_by_country_graph_candidate(self) -> None:
        commune_rows = [
            row(
                "uri/a",
                "95101",
                "1943-01-01",
                "1956-01-01",
                end_event="event/status",
            )
        ]
        pays_rows = [
            row(
                "uri/country",
                "MA",
                "1956-01-01",
                start_event="event/status",
            )
        ]
        registry = make_registry(
            self.root,
            self.connection,
            commune_rows=commune_rows,
            pays_rows=pays_rows,
        )
        partition_dir = self.root / "11_processing"
        partition_dir.mkdir()
        partition_path = partition_dir / "maroc_cog_1943_1956.parquet"
        self.connection.execute(
            f"""
            COPY (
                SELECT
                    '95101' AS insee_code,
                    'Commune test' AS label,
                    DATE '1943-01-01' AS start_date,
                    DATE '1956-01-01' AS end_date,
                    '95' AS region_code,
                    'Maroc' AS region_nom,
                    'Commune' AS statut_1942,
                    'commune' AS niveau,
                    NULL AS parent_code,
                    NULL AS parent_nom,
                    'high' AS seed_confiance,
                    'validated' AS statut_confiance,
                    true AS needs_review,
                    'validated test partition' AS notes,
                    'external_approx_test' AS geometry_source,
                    ST_SetCRS(
                        ST_GeomFromText('POLYGON((0 0,1 0,1 1,0 1,0 0))'),
                        'OGC:CRS84'
                    ) AS geometry
            ) TO '{partition_path}' (FORMAT PARQUET)
            """
        )
        (partition_dir / "rapport_qualite.csv").write_text(
            "insee_code,a_valider\n95101,False\n", encoding="utf-8"
        )
        (partition_dir / "gates.json").write_text(
            json.dumps(
                {
                    "checks": {"union_egale_emprise": True},
                    "inputs": {"entites.csv": "input-hash"},
                    "spec": {"registry": "morocco_protectorate_1943_1956"},
                }
            ),
            encoding="utf-8",
        )
        registry.add_data(
            "morocco_protectorate_1943_1956",
            GeoParquetFileMetadata(
                partition_path,
                [
                    StringColumnDataType("insee_code"),
                    StringColumnDataType("label"),
                    DateColumnDataType("start_date", "%Y-%m-%d"),
                    DateColumnDataType("end_date", "%Y-%m-%d"),
                    StringColumnDataType("region_code"),
                    StringColumnDataType("region_nom"),
                    StringColumnDataType("statut_1942"),
                    StringColumnDataType("niveau"),
                    StringColumnDataType("parent_code"),
                    StringColumnDataType("parent_nom"),
                    StringColumnDataType("seed_confiance"),
                    StringColumnDataType("statut_confiance"),
                    BooleanColumnDataType("needs_review"),
                    StringColumnDataType("notes"),
                    StringColumnDataType("geometry_source"),
                    GeometryColumnDataType("geometry"),
                ],
            ),
        )

        resolve_contour_candidates(
            self.connection, registry, self.root / "16_processing"
        )
        build_historical_contour_proposals(
            self.connection, registry, self.root / "17_processing"
        )
        candidates = load_candidate_info(self.connection)
        partition = [
            item
            for item in candidates
            if item["entity_uri"] == "uri/a"
            and item["match_method"] == "partition_validated"
        ]
        self.assertEqual(len(partition), 1)
        self.assertEqual(
            [item for item in candidates if item["source"] == "cog_graph"], []
        )
        proposal = self.connection.execute(
            f"""SELECT evidence_level, candidate_ids, status
                FROM read_parquet('{self.root / '17_processing' / 'historical_contour_proposals.parquet'}')
                WHERE entity_uri = 'uri/a'"""
        ).fetchone()
        self.assertIsNotNone(proposal)
        assert proposal is not None
        self.assertEqual(proposal[0], "partition_source")
        self.assertEqual(json.loads(proposal[1]), [partition[0]["candidate_id"]])
        self.assertEqual(proposal[2], "needs_review")

        sidecar = self.root / "review.json"
        write_review_decisions(
            sidecar,
            [
                {
                    "entity_uri": "uri/a",
                    "cog_row_hash": partition[0]["cog_row_hash"],
                    "candidate_id": partition[0]["candidate_id"],
                    "candidate_hash": partition[0]["candidate_hash"],
                    "rules_version": DEFAULT_RULES_VERSION,
                    "decision": "accept",
                    "note": "validated Voronoi partition",
                    "reviewer": "test",
                    "decided_at": "2026-01-01T00:00:00Z",
                }
            ],
        )
        final = materialize_validated_contours(
            self.connection,
            registry,
            self.root / "18_processing",
            review_file=sidecar,
        )
        status = self.connection.execute(
            f"""SELECT geometry_source, review_status, geometry_method
                FROM read_parquet('{final['insee_communes']}') WHERE uri = 'uri/a'"""
        ).fetchone()
        self.assertEqual(
            status,
            ("external_approx_test", "validated", "external_approx_test:partition"),
        )
        with (self.root / "18_processing" / "review_queue.csv").open(
            encoding="utf-8", newline=""
        ) as stream:
            review = list(csv.DictReader(stream))
        self.assertFalse(any(item["entity_uri"] == "uri/a" for item in review))
        with (self.root / "18_processing" / "quality_report.csv").open(
            encoding="utf-8", newline=""
        ) as stream:
            quality = list(csv.DictReader(stream))
        self.assertFalse(
            any(
                item["code"] == "stale_decision" and item["entity_uri"] == "uri/a"
                for item in quality
            )
        )
        self.assertFalse(
            any(
                item["code"] == "historical_proposal_review"
                and item["entity_uri"] == "uri/a"
                for item in quality
            )
        )

    def test_rule_resolved_historical_entity_leaves_review_queue(self) -> None:
        commune_rows = [
            row("uri/a", "95101", "1943-01-01", "1956-01-01", end_event="event/a"),
            row("uri/b", "95102", "1943-01-01", "1956-01-01", end_event="event/b"),
        ]
        registry = make_registry(
            self.root, self.connection, commune_rows=commune_rows
        )
        partition_dir = self.root / "11_processing"
        partition_dir.mkdir()
        partition_path = partition_dir / "maroc_cog_1943_1956.parquet"
        self.connection.execute(
            f"""
            COPY (
                SELECT
                    '95101' AS insee_code,
                    'Commune test' AS label,
                    DATE '1943-01-01' AS start_date,
                    DATE '1956-01-01' AS end_date,
                    '95' AS region_code,
                    'Maroc' AS region_nom,
                    'Commune' AS statut_1942,
                    'commune' AS niveau,
                    NULL AS parent_code,
                    NULL AS parent_nom,
                    'high' AS seed_confiance,
                    'validated' AS statut_confiance,
                    false AS needs_review,
                    'validated test partition' AS notes,
                    'external_approx_test' AS geometry_source,
                    ST_SetCRS(
                        ST_GeomFromText('POLYGON((0 0,1 0,1 1,0 1,0 0))'),
                        'OGC:CRS84'
                    ) AS geometry
            ) TO '{partition_path}' (FORMAT PARQUET)
            """
        )
        (partition_dir / "rapport_qualite.csv").write_text(
            "insee_code,a_valider\n95101,False\n", encoding="utf-8"
        )
        (partition_dir / "gates.json").write_text(
            json.dumps(
                {
                    "checks": {"union_egale_emprise": True},
                    "inputs": {"entites.csv": "input-hash"},
                    "spec": {"registry": "morocco_protectorate_1943_1956"},
                }
            ),
            encoding="utf-8",
        )
        registry.add_data(
            "morocco_protectorate_1943_1956",
            GeoParquetFileMetadata(
                partition_path,
                [
                    StringColumnDataType("insee_code"),
                    StringColumnDataType("label"),
                    DateColumnDataType("start_date", "%Y-%m-%d"),
                    DateColumnDataType("end_date", "%Y-%m-%d"),
                    StringColumnDataType("region_code"),
                    StringColumnDataType("region_nom"),
                    StringColumnDataType("statut_1942"),
                    StringColumnDataType("niveau"),
                    StringColumnDataType("parent_code"),
                    StringColumnDataType("parent_nom"),
                    StringColumnDataType("seed_confiance"),
                    StringColumnDataType("statut_confiance"),
                    BooleanColumnDataType("needs_review"),
                    StringColumnDataType("notes"),
                    StringColumnDataType("geometry_source"),
                    GeometryColumnDataType("geometry"),
                ],
            ),
        )

        resolution = resolve_contour_candidates(
            self.connection, registry, self.root / "16_processing"
        )
        # uri/a is settled by its validated partition without any human
        # decision; uri/b, which has no candidate, must stay under review.
        self.assertIn("insee_communes|uri/a", resolution.computation.resolved)
        self.assertNotIn("insee_communes|uri/b", resolution.computation.resolved)

        build_historical_contour_proposals(
            self.connection, registry, self.root / "17_processing"
        )
        proposals = self.connection.execute(
            f"""SELECT entity_uri, status
                FROM read_parquet('{self.root / '17_processing' / 'historical_contour_proposals.parquet'}')
                WHERE entity_uri IN ('uri/a', 'uri/b')
                ORDER BY entity_uri"""
        ).fetchall()
        self.assertEqual(proposals, [("uri/a", "resolved"), ("uri/b", "incomplete")])
        with (self.root / "17_processing" / "review_queue.csv").open(
            encoding="utf-8", newline=""
        ) as stream:
            review = list(csv.DictReader(stream))
        self.assertFalse(any(item["entity_uri"] == "uri/a" for item in review))
        self.assertTrue(any(item["entity_uri"] == "uri/b" for item in review))
        with (self.root / "17_processing" / "quality_report.csv").open(
            encoding="utf-8", newline=""
        ) as stream:
            quality = list(csv.DictReader(stream))
        self.assertFalse(
            any(
                item["entity_uri"] == "uri/a"
                and item["code"]
                in {"historical_proposal_review", "incomplete_historical_proposal"}
                for item in quality
            )
        )

    def test_osm_acquisition_keeps_alternatives_offline(self) -> None:
        registry = make_registry(
            self.root,
            self.connection,
            commune_rows=[row("uri/a", "01001", "2020-01-01")],
            missing_uris={"uri/a"},
        )
        offline = self.root / "offline"
        offline.mkdir()
        elements: list[dict[str, Any]] = [
            {"type": "node", "id": 1, "lon": 0.0, "lat": 0.0},
            {"type": "node", "id": 2, "lon": 1.0, "lat": 0.0},
            {"type": "node", "id": 3, "lon": 1.0, "lat": 1.0},
            {"type": "node", "id": 4, "lon": 0.0, "lat": 0.0},
            {"type": "way", "id": 10, "nodes": [1, 2, 3, 4, 1]},
            {"type": "way", "id": 11, "nodes": [1, 2]},
            {"type": "relation", "id": 1, "tags": {"ref:INSEE": "01001", "boundary": "administrative"}, "members": [{"type": "way", "ref": 10, "role": "outer"}]},
            {"type": "relation", "id": 2, "tags": {"ref:INSEE": "01001", "boundary": "administrative"}, "members": [{"type": "way", "ref": 11, "role": "outer"}]},
        ]
        (offline / "overpass_ref_insee_010.json").write_text(json.dumps({"elements": elements}), encoding="utf-8")
        acquire_osm_candidates(
            self.connection,
            AcquisitionConfig(),
            registry,
            self.root / "08_processing",
            offline=True,
            offline_raw_dir=offline,
        )
        candidates = self.connection.execute(
            "SELECT source_id, status, geometry IS NOT NULL FROM osm_candidates ORDER BY source_id"
        ).fetchall()
        self.assertEqual(candidates, [("relation/1", "proposed", True), ("relation/2", "incomplete", False)])
        self.assertEqual(len(list((self.root / "08_processing" / "raw").glob("*.manifest.json"))), 1)


if __name__ == "__main__":
    unittest.main()
