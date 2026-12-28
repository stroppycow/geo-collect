import csv
import tempfile
import unittest
from pathlib import Path

import duckdb

from rnipp_geo_data_collector.contours.deduction import (
    DERIVED_SOURCE,
    apply_historical_deductions,
    plan_historical_deductions,
)
from rnipp_geo_data_collector.contours.entities import (
    EntityCatalog,
    create_entity_table,
    load_entity_catalog,
)
from rnipp_geo_data_collector.contours.history import build_historical_contour_proposals
from rnipp_geo_data_collector.contours.materialize import materialize_validated_contours
from rnipp_geo_data_collector.contours.model import make_candidate, stable_hash
from rnipp_geo_data_collector.contours.resolution import (
    compute_assignments,
    load_candidate_info,
    resolve_contour_candidates,
)
from rnipp_geo_data_collector.contours.store import (
    candidate_colnames,
    canonicalize_candidate_table,
    create_candidate_table,
    insert_candidates,
    write_candidate_parquet,
)
from rnipp_geo_data_collector.metadata import GeoParquetFileMetadata
from tests.test_contour_pipeline import make_registry

LEFT = "POLYGON((0 0,1 0,1 1,0 1,0 0))"
RIGHT = "POLYGON((1 0,2 0,2 1,1 1,1 0))"
FULL = "POLYGON((0 0,2 0,2 1,0 1,0 0))"
OUTSIDE = "POLYGON((10 10,11 10,11 11,10 11,10 10))"


def row(
    key: str,
    code: str,
    start: str,
    end: str | None = None,
    *,
    start_event: str | None = None,
    end_event: str | None = None,
    entity_type: str = "communes",
) -> dict:
    return {
        "registry_key": f"insee_{entity_type}",
        "entity_type": entity_type,
        "entity_uri": f"uri/{key}",
        "entity_key": key,
        "insee_code": code,
        "label": key,
        "start_date": start,
        "end_date": end,
        "start_event_uri": start_event,
        "end_event_uri": end_event,
        "cog_row_hash": f"hash/{key}",
        "source_path": "test",
    }


def known_candidate(
    entity_row: dict, wkt: str, source_id: str, *, approximation: bool = False
) -> dict:
    end = entity_row.get("end_date")
    start = entity_row.get("start_date")
    return make_candidate(
        {
            "entity_uri": entity_row["entity_uri"],
            "entity_key": entity_row["entity_key"],
            "entity_type": entity_row["entity_type"],
            "cog_row_hash": entity_row["cog_row_hash"],
            "source_entity_key": entity_row["insee_code"],
            "source": "test",
            "source_id": source_id,
            "source_period": "current" if end is None else f"{start}/{end}",
            "source_start_date": None if end is None else start,
            "source_end_date": end,
            "match_method": "insee_code_exact",
            "match_score": 1.0,
            "status": "proposed",
            "geometry": wkt,
            "geometry_hash": stable_hash(wkt),
            "derivation": "test_source",
            "review_key": entity_row["entity_key"],
            "source_snapshot": f"snapshot/{source_id}",
            "source_hash": f"response/{source_id}",
            "approximation": approximation,
            "component_id": source_id,
        }
    )


class DeductionTests(unittest.TestCase):
    def setUp(self) -> None:
        self.connection = duckdb.connect()
        try:
            self.connection.load_extension("spatial")
        except duckdb.Error as error:
            self.connection.close()
            self.skipTest(f"DuckDB spatial extension unavailable: {error}")

    def tearDown(self) -> None:
        self.connection.close()

    def _reset(self) -> None:
        self.connection.close()
        self.connection = duckdb.connect()
        self.connection.load_extension("spatial")

    def _setup(
        self,
        rows: tuple[dict, ...],
        known: list[tuple[dict, str]],
        *,
        approximate: set[str] | None = None,
    ) -> tuple[EntityCatalog, list[dict], dict[str, str]]:
        catalog = EntityCatalog(rows=rows, metadata={})
        create_entity_table(self.connection, catalog)
        create_candidate_table(self.connection)
        insert_candidates(
            self.connection,
            [
                known_candidate(
                    entity_row,
                    wkt,
                    f"known/{entity_row['entity_key']}",
                    approximation=entity_row["entity_key"] in (approximate or set()),
                )
                for entity_row, wkt in known
            ],
        )
        canonicalize_candidate_table(self.connection)
        info = load_candidate_info(self.connection)
        by_key = {candidate["entity_key"]: candidate for candidate in info}
        resolved = {
            entity_row["entity_key"]: by_key[entity_row["entity_key"]]["candidate_id"]
            for entity_row, _ in known
        }
        return catalog, info, resolved

    def _derive(
        self,
        catalog: EntityCatalog,
        info: list[dict],
        resolved: dict[str, str],
        *,
        blocked_targets: set[str] | None = None,
    ):
        specs = plan_historical_deductions(
            catalog, info, resolved, blocked_targets=blocked_targets or set()
        )
        inserted = apply_historical_deductions(self.connection, specs)
        canonicalize_candidate_table(self.connection)
        info = load_candidate_info(self.connection)
        result = compute_assignments(catalog, info)
        return specs, inserted, info, result

    def test_continuity_and_renaming_copy_in_both_directions(self) -> None:
        old = row("old", "01001", "1943-01-01", "1973-01-01", end_event="event")
        new = row("new", "01001", "1973-01-01", start_event="event")
        catalog, info, resolved = self._setup((old, new), [(old, LEFT)])
        specs, inserted, info, result = self._derive(catalog, info, resolved)
        self.assertEqual(inserted, 1)
        self.assertEqual(specs[0].rule, "continuity")
        self.assertEqual(specs[0].target_key, "new")
        self.assertIn("new", result.resolved)
        equals_row = self.connection.execute(
            "SELECT ST_Equals((SELECT geometry FROM contour_candidates WHERE entity_key='old' AND source='test'), (SELECT geometry FROM contour_candidates WHERE entity_key='new' AND source='cog_deduction'))"
        ).fetchone()
        self.assertIsNotNone(equals_row)
        assert equals_row is not None
        self.assertTrue(equals_row[0])

        self._reset()
        old = row("old", "01001", "1943-01-01", "1973-01-01", end_event="rename")
        new = row("new", "01002", "1973-01-01", start_event="rename")
        catalog, info, resolved = self._setup((old, new), [(new, RIGHT)])
        specs, inserted, info, result = self._derive(catalog, info, resolved)
        self.assertEqual(inserted, 1)
        self.assertEqual(specs[0].rule, "renaming")
        self.assertEqual(specs[0].target_key, "old")
        self.assertEqual(specs[0].source_period, "1943-01-01/1973-01-01")
        self.assertIn("old", result.resolved)

    def test_continuity_copy_inherits_approximation(self) -> None:
        old = row("old", "01001", "1943-01-01", "1973-01-01", end_event="event")
        new = row("new", "01001", "1973-01-01", start_event="event")
        catalog, info, resolved = self._setup(
            (old, new), [(old, LEFT)], approximate={"old"}
        )
        specs, inserted, info, result = self._derive(catalog, info, resolved)
        self.assertEqual(inserted, 1)
        self.assertTrue(specs[0].approximation)
        derived = self.connection.execute(
            "SELECT approximation, source_period FROM contour_candidates WHERE source=? AND entity_key='new'",
            [DERIVED_SOURCE],
        ).fetchone()
        self.assertEqual(derived, (True, "current"))
        self.assertIn("new", result.resolved)

    def test_fusion_union_and_single_missing_difference(self) -> None:
        for kind in ("union", "difference"):
            with self.subTest(kind=kind):
                self._reset()
                a = row("a", "01", "1943-01-01", "1973-01-01", end_event="fusion")
                b = row("b", "02", "1943-01-01", "1973-01-01", end_event="fusion")
                new = row("new", "03", "1973-01-01", start_event="fusion")
                if kind == "union":
                    known = [(a, LEFT), (b, RIGHT)]
                else:
                    known = [(a, LEFT), (new, FULL)]
                catalog, info, resolved = self._setup((a, b, new), known)
                specs, inserted, info, result = self._derive(catalog, info, resolved)
                self.assertEqual(inserted, 1)
                self.assertEqual(len(specs), 1)
                if kind == "union":
                    self.assertEqual(specs[0].rule, "fusion_union")
                    self.assertEqual(specs[0].target_key, "new")
                    self.assertIn("new", result.resolved)
                    expected_area = 2.0
                else:
                    self.assertEqual(specs[0].rule, "fusion_difference")
                    self.assertEqual(specs[0].target_key, "b")
                    self.assertIsNotNone(specs[0].base_candidate_id)
                    self.assertIn("b", result.resolved)
                    expected_area = 1.0
                derived = self.connection.execute(
                    "SELECT match_method, ST_Area(geometry), approximation FROM contour_candidates WHERE source=?",
                    [DERIVED_SOURCE],
                ).fetchone()
                assert derived is not None
                self.assertEqual(derived[1], expected_area)
                self.assertTrue(derived[2])

    def test_division_union_and_single_missing_difference(self) -> None:
        for kind in ("union", "difference"):
            with self.subTest(kind=kind):
                self._reset()
                old = row("old", "01", "1943-01-01", "1973-01-01", end_event="division")
                a = row("a", "02", "1973-01-01", start_event="division")
                b = row("b", "03", "1973-01-01", start_event="division")
                if kind == "union":
                    known = [(a, LEFT), (b, RIGHT)]
                else:
                    known = [(old, FULL), (a, LEFT)]
                catalog, info, resolved = self._setup((old, a, b), known)
                specs, inserted, info, result = self._derive(catalog, info, resolved)
                self.assertEqual(inserted, 1)
                self.assertEqual(len(specs), 1)
                if kind == "union":
                    self.assertEqual(specs[0].rule, "division_union")
                    self.assertEqual(specs[0].target_key, "old")
                    self.assertIn("old", result.resolved)
                    expected_area = 2.0
                else:
                    self.assertEqual(specs[0].rule, "division_difference")
                    self.assertEqual(specs[0].target_key, "b")
                    self.assertIn("b", result.resolved)
                    expected_area = 1.0
                derived = self.connection.execute(
                    "SELECT ST_Area(geometry) FROM contour_candidates WHERE source=?",
                    [DERIVED_SOURCE],
                ).fetchone()
                assert derived is not None
                self.assertEqual(derived[0], expected_area)

    def test_incomplete_ambiguous_and_uncovered_cases_stay_unresolved(self) -> None:
        a = row("a", "01", "1943-01-01", "1973-01-01", end_event="fusion")
        b = row("b", "02", "1943-01-01", "1973-01-01", end_event="fusion")
        new = row("new", "03", "1973-01-01", start_event="fusion")
        catalog, info, resolved = self._setup((a, b, new), [(a, LEFT)])
        specs = plan_historical_deductions(catalog, info, resolved)
        self.assertEqual(specs, [])

        self._reset()
        catalog, info, resolved = self._setup((a, b, new), [(a, OUTSIDE), (new, FULL)])
        specs, inserted, info, result = self._derive(catalog, info, resolved)
        self.assertEqual(len(specs), 1)
        self.assertEqual(inserted, 0)
        self.assertNotIn("b", result.resolved)

        self._reset()
        catalog, info, resolved = self._setup((a, b, new), [(a, LEFT), (new, FULL)])
        specs = plan_historical_deductions(
            catalog, info, resolved, blocked_targets={"b"}
        )
        self.assertEqual(specs, [])

    def test_cross_type_and_cycle_are_not_deduction_evidence(self) -> None:
        old = row("old", "01", "1943-01-01", "1973-01-01", end_event="event")
        new = row(
            "new",
            "02",
            "1973-01-01",
            start_event="event",
            entity_type="departements",
        )
        catalog, info, resolved = self._setup((old, new), [(new, LEFT)])
        self.assertEqual(plan_historical_deductions(catalog, info, resolved), [])

        self._reset()
        a = row("a", "01", "1943-01-01", "1973-01-01", end_event="ea")
        b = row("b", "02", "1973-01-01", "1983-01-01", start_event="ea", end_event="eb")
        a_again = row("a_again", "03", "1983-01-01", start_event="eb", end_event="ea")
        catalog, info, resolved = self._setup((a, b, a_again), [(b, LEFT)])
        self.assertEqual(plan_historical_deductions(catalog, info, resolved), [])

    def test_fusion_union_and_difference_through_resolution_pipeline(self) -> None:
        for kind in ("union", "difference"):
            with self.subTest(kind=kind), tempfile.TemporaryDirectory() as directory:
                self._reset()
                root = Path(directory)
                rows = [
                    row("a", "01", "1943-01-01", "1973-01-01", end_event="fusion"),
                    row("b", "02", "1943-01-01", "1973-01-01", end_event="fusion"),
                    row("new", "03", "1973-01-01", start_event="fusion"),
                ]
                pipeline_rows = [
                    {
                        "uri": item["entity_uri"],
                        "insee_code": item["insee_code"],
                        "label": item["label"],
                        "start_date": item["start_date"],
                        "end_date": item["end_date"],
                        "start_event_uri": item["start_event_uri"],
                        "end_event_uri": item["end_event_uri"],
                    }
                    for item in rows
                ]
                registry = make_registry(
                    root,
                    self.connection,
                    commune_rows=pipeline_rows,
                    missing_uris={item["entity_uri"] for item in rows},
                )
                catalog = load_entity_catalog(self.connection, registry)
                by_uri = {item["entity_uri"]: item for item in catalog.rows}
                known = (
                    [(by_uri["uri/a"], LEFT), (by_uri["uri/b"], RIGHT)]
                    if kind == "union"
                    else [(by_uri["uri/a"], LEFT), (by_uri["uri/new"], FULL)]
                )
                create_candidate_table(self.connection, "custom_candidates")
                insert_candidates(
                    self.connection,
                    [
                        known_candidate(entity_row, wkt, f"known/{entity_row['entity_uri']}")
                        for entity_row, wkt in known
                    ],
                    table_name="custom_candidates",
                )
                canonicalize_candidate_table(self.connection, "custom_candidates")
                candidate_path = write_candidate_parquet(
                    self.connection, root / "custom_ohm.parquet", "custom_candidates"
                )
                registry.add_data(
                    "contour_candidates_ohm",
                    GeoParquetFileMetadata(candidate_path, candidate_colnames()),
                )

                result = resolve_contour_candidates(
                    self.connection, registry, root / "16_processing"
                )
                target = "new" if kind == "union" else "b"
                target_key = f"insee_communes|uri/{target}"
                derived = self.connection.execute(
                    "SELECT match_method, ST_Area(geometry), approximation FROM contour_candidates WHERE source=? AND entity_key=?",
                    [DERIVED_SOURCE, target_key],
                ).fetchone()
                self.assertIsNotNone(derived)
                assert derived is not None
                self.assertEqual(
                    derived[0],
                    "cog_fusion_union" if kind == "union" else "cog_fusion_difference",
                )
                self.assertEqual(derived[1], 2.0 if kind == "union" else 1.0)
                self.assertTrue(derived[2])
                self.assertIn(target_key, result.computation.resolved)

    def test_derived_entity_with_other_unresolved_event_stays_in_review(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            rows = [
                row("a", "01001", "1943-01-01", "1963-01-01", end_event="e1"),
                row(
                    "b",
                    "01001",
                    "1963-01-01",
                    "1973-01-01",
                    start_event="e1",
                    end_event="e2",
                ),
                row("c", "01002", "1973-01-01", start_event="e2"),
                row("d", "01003", "1973-01-01", start_event="e2"),
            ]
            pipeline_rows = [
                {
                    "uri": item["entity_uri"],
                    "insee_code": item["insee_code"],
                    "label": item["label"],
                    "start_date": item["start_date"],
                    "end_date": item["end_date"],
                    "start_event_uri": item["start_event_uri"],
                    "end_event_uri": item["end_event_uri"],
                }
                for item in rows
            ]
            registry = make_registry(
                root,
                self.connection,
                commune_rows=pipeline_rows,
                missing_uris={item["entity_uri"] for item in rows},
            )
            catalog = load_entity_catalog(self.connection, registry)
            known_row = next(
                item for item in catalog.rows if item["entity_uri"] == "uri/a"
            )
            create_candidate_table(self.connection, "custom_candidates")
            insert_candidates(
                self.connection,
                [known_candidate(known_row, LEFT, "known/a")],
                table_name="custom_candidates",
            )
            canonicalize_candidate_table(self.connection, "custom_candidates")
            candidate_path = write_candidate_parquet(
                self.connection, root / "custom_ohm.parquet", "custom_candidates"
            )
            registry.add_data(
                "contour_candidates_ohm",
                GeoParquetFileMetadata(candidate_path, candidate_colnames()),
            )
            result = resolve_contour_candidates(
                self.connection, registry, root / "16_processing"
            )
            self.assertIn("insee_communes|uri/b", result.computation.resolved)
            self.assertNotIn("insee_communes|uri/c", result.computation.resolved)
            self.assertNotIn("insee_communes|uri/d", result.computation.resolved)

            build_historical_contour_proposals(
                self.connection, registry, root / "17_processing"
            )
            materialize_validated_contours(
                self.connection, registry, root / "18_processing"
            )
            with (root / "18_processing" / "review_queue.csv").open(
                encoding="utf-8", newline=""
            ) as stream:
                review = list(csv.DictReader(stream))
            self.assertTrue(
                any(item["entity_uri"] == "uri/b" for item in review)
            )
            self.assertFalse(
                any(item["entity_uri"] == "uri/a" for item in review)
            )

    def test_full_pipeline_propagates_chain_and_clears_completed_review(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            rows = [
                row("a", "01001", "1943-01-01", "1963-01-01", end_event="e1"),
                row(
                    "b",
                    "01001",
                    "1963-01-01",
                    "1973-01-01",
                    start_event="e1",
                    end_event="e2",
                ),
                row("c", "01001", "1973-01-01", start_event="e2"),
            ]
            pipeline_rows = [
                {
                    "uri": item["entity_uri"],
                    "insee_code": item["insee_code"],
                    "label": item["label"],
                    "start_date": item["start_date"],
                    "end_date": item["end_date"],
                    "start_event_uri": item["start_event_uri"],
                    "end_event_uri": item["end_event_uri"],
                }
                for item in rows
            ]
            registry = make_registry(
                root,
                self.connection,
                commune_rows=pipeline_rows,
                missing_uris={item["entity_uri"] for item in rows},
            )
            catalog = load_entity_catalog(self.connection, registry)
            known_row = next(
                item for item in catalog.rows if item["entity_uri"] == rows[0]["entity_uri"]
            )
            create_candidate_table(self.connection, "custom_candidates")
            insert_candidates(
                self.connection,
                [known_candidate(known_row, LEFT, "known/a")],
                table_name="custom_candidates",
            )
            canonicalize_candidate_table(self.connection, "custom_candidates")
            candidate_path = write_candidate_parquet(
                self.connection, root / "custom_ohm.parquet", "custom_candidates"
            )
            registry.add_data(
                "contour_candidates_ohm",
                GeoParquetFileMetadata(candidate_path, candidate_colnames()),
            )

            result = resolve_contour_candidates(
                self.connection, registry, root / "16_processing"
            )
            target_keys = {
                item["entity_key"]
                for item in catalog.rows
                if item["entity_uri"] in {row["entity_uri"] for row in rows}
            }
            self.assertTrue(target_keys <= set(result.computation.resolved))
            derived = self.connection.execute(
                "SELECT entity_key, match_method FROM contour_candidates WHERE source=? ORDER BY entity_key",
                [DERIVED_SOURCE],
            ).fetchall()
            self.assertEqual(len(derived), 2)
            self.assertTrue(all(item[1] == "cog_continuity" for item in derived))

            build_historical_contour_proposals(
                self.connection, registry, root / "17_processing"
            )
            final = materialize_validated_contours(
                self.connection, registry, root / "18_processing"
            )
            with (root / "18_processing" / "review_queue.csv").open(
                encoding="utf-8", newline=""
            ) as stream:
                review = list(csv.DictReader(stream))
            target_uris = {item["entity_uri"] for item in rows}
            self.assertFalse(
                [item for item in review if item["entity_uri"] in target_uris]
            )
            final_rows = self.connection.execute(
                f"SELECT uri, geometry IS NOT NULL, review_status FROM read_parquet('{final['insee_communes']}') WHERE uri IN ('uri/a', 'uri/b', 'uri/c') ORDER BY uri"
            ).fetchall()
            self.assertEqual(len(final_rows), 3)
            self.assertTrue(all(item[1] and item[2] == "validated" for item in final_rows))


if __name__ == "__main__":
    unittest.main()
