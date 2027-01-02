"""Contours coherent with the COG movements: seats, sharing and controls."""

import json
import tempfile
import unittest
from pathlib import Path
from typing import Any
from unittest.mock import patch

import duckdb

from rnipp_geo_data_collector.acquisition.config import AcquisitionConfig
from rnipp_geo_data_collector.acquisition.suppliers.wikidata import (
    WikidataSupplierConfig,
)
from rnipp_geo_data_collector.contours.coherence import withhold_incoherent_contours
from rnipp_geo_data_collector.contours.deduction import (
    RULE_SHARED_TERRITORY,
    absorbed_communes,
    shared_territory_events,
)
from rnipp_geo_data_collector.contours.entities import (
    EntityCatalog,
    create_entity_table,
)
from rnipp_geo_data_collector.contours.model import DEFAULT_RULES_VERSION
from rnipp_geo_data_collector.contours.resolution import (
    _derivation_blocked_targets,
    _ingest_partitions,
    compute_assignments,
    held_partition_codes,
    load_candidate_info,
)
from rnipp_geo_data_collector.contours.store import (
    canonicalize_candidate_table,
    create_candidate_table,
    insert_candidates,
)
from rnipp_geo_data_collector.metadata import (
    GeometryColumnDataType,
    GeoParquetFileMetadata,
    InfoCurrentStoredData,
    StringColumnDataType,
)
from rnipp_geo_data_collector.processings import wikidata_places as places_module
from rnipp_geo_data_collector.processings.recursive_commune_contours import (
    _insert_rule_candidate,
    build_recursive_commune_contours,
)
from rnipp_geo_data_collector.processings.shared_territory import (
    build_shared_territories,
    plan_shared_territories,
)
from rnipp_geo_data_collector.processings.wikidata_places import WikidataPlaces
from tests import test_deductions
from tests.test_deductions import row
from tests.test_recursive_commune_contours import (
    _fake_acquire,
    make_fusion_registry,
)
from tests.test_recursive_commune_contours import module as recursive_module


def box(x0: float, y0: float, x1: float, y1: float) -> str:
    return f"POLYGON(({x0} {y0},{x1} {y0},{x1} {y1},{x0} {y1},{x0} {y0}))"


class _SpatialTests(unittest.TestCase):
    connection: duckdb.DuckDBPyConnection
    setUp_connection = test_deductions.DeductionTests.setUp
    _setup = test_deductions.DeductionTests._setup

    def setUp(self) -> None:
        self.setUp_connection()
        self.connection.execute("SET geometry_always_xy = true")
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.addCleanup(self.connection.close)
        self.root = Path(temporary.name)

    def places(self, *rows: tuple[str, str, float, float]) -> WikidataPlaces:
        raw = self.root / "wikidata"
        raw.mkdir(exist_ok=True)
        lines = ["code,item,point"] + [
            f"{code},http://www.wikidata.org/entity/{item},POINT({lon} {lat})"
            for code, item, lon, lat in rows
        ]
        (raw / places_module.RESPONSE_NAME).write_text("\n".join(lines) + "\n")
        return WikidataPlaces(WikidataSupplierConfig(), raw, offline=True)

    def area(self, sql: str) -> float:
        found = self.connection.execute(f"SELECT ST_Area(({sql}))").fetchone()
        assert found is not None
        return found[0]


class WikidataPlacesTests(_SpatialTests):
    AREA = f"ST_GeomFromText('{box(0, 48, 1, 49)}')"

    def test_only_an_unambiguous_seat_inside_the_area_is_used(self) -> None:
        places = self.places(
            ("01001", "Q1", 0.5, 48.5),
            ("01001", "Q20", 0.501, 48.5),
            ("01001", "Q3", 7.0, 48.5),
            ("01002", "Q4", 0.2, 48.5),
            ("01002", "Q5", 0.8, 48.5),
            ("1003", "Q6", 0.3, 48.3),
            # A copy of the coordinates of 01001.
            ("01005", "Q300", 0.5, 48.5),
        )
        for code, item in (
            ("01001", "Q1"),
            ("01002", None),
            ("01003", "Q6"),
            ("01004", None),
            ("01005", None),
        ):
            with self.subTest(code):
                place = places.locate(self.connection, code, self.AREA)
                self.assertEqual(place[0] if place else None, item)

    def test_response_is_cached_and_truncated_ones_are_ignored(self) -> None:
        body = b"code,item,point\n01001,http://x/Q1,POINT(0.5 48.5)\n"
        for min_rows, kept in ((5, False), (1, True)):
            with (
                self.subTest(min_rows),
                patch.object(places_module, "post_with_policy") as post,
            ):
                post.return_value.content = body
                raw = self.root / f"raw{min_rows}"
                config = WikidataSupplierConfig(min_rows=min_rows)
                place = WikidataPlaces(config, raw).locate(
                    self.connection, "01001", self.AREA
                )
                self.assertEqual(place is not None, kept)
                self.assertEqual((raw / places_module.RESPONSE_NAME).is_file(), kept)
                again = WikidataPlaces(config, raw, offline=True)
                found = again.locate(self.connection, "01001", self.AREA)
                self.assertEqual(found is not None, kept)
                self.assertEqual(post.call_count, 1)

    def test_recursive_rule_seeds_unnamed_and_absorbed_communes(self) -> None:
        registry = make_fusion_registry(self.root, self.connection)
        # Alpha is unknown to OSM; it had absorbed P9, whose seat lies east.
        places = self.places(("P1".zfill(5), "Q1", 0.3, 48.5), ("000P9", "Q9", 1.2, 48.5))
        places.load(self.connection)
        assert places._places is not None
        places._places = {"P1": places._places["000P1"], "P9": places._places["000P9"]}
        nodes = {"Beta": {"node_id": 1, "lon": 1.8, "lat": 48.5, "ref": "P2"}}
        with (
            patch.object(
                recursive_module, "_acquire_place_candidates", _fake_acquire(nodes)
            ),
            patch.object(
                recursive_module,
                "absorbed_communes",
                return_value={"insee_communes|uri/alpha": frozenset({"P9"})},
            ),
        ):
            path = build_recursive_commune_contours(
                self.connection,
                registry,
                self.root / "out",
                acquisition_config=AcquisitionConfig(),
                offline=True,
                wikidata_places=places,
            )
        rows = self.connection.execute(
            "SELECT entity_key, ST_Contains(geometry, ST_Point(1.45, 48.5)), "
            "ST_Contains(geometry, ST_Point(1.55, 48.5)), derivation "
            f"FROM read_parquet('{path}') ORDER BY 1"
        ).fetchall()
        self.assertEqual(len(rows), 2)
        alpha, beta = rows
        # The limit runs between P9 (1.2) and Beta (1.8), not P1 and Beta.
        self.assertEqual(alpha[1:3], (True, False))
        self.assertEqual(beta[1:3], (False, True))
        self.assertEqual(
            [seed["seed_id"] for seed in json.loads(alpha[3])["sources"]],
            ["wikidata/Q1", "wikidata/Q9"],
        )


class MovementTests(_SpatialTests):
    def _chain(self) -> tuple[dict[str, Any], ...]:
        """``a`` absorbs ``b``, then ``n`` absorbs ``a`` and ``c``."""
        return (
            row("a1", "A", "1943-01-01", "1960-01-01", end_event="e1"),
            row("b1", "B", "1943-01-01", "1960-01-01", end_event="e1"),
            row("a2", "A", "1960-01-01", "1970-01-01", start_event="e1", end_event="e2"),
            row("c1", "C", "1943-01-01", "1970-01-01", end_event="e2"),
            row("n", "N", "1970-01-01", start_event="e2"),
        )

    def test_absorbed_communes_follow_the_history(self) -> None:
        absorbed = absorbed_communes(EntityCatalog(rows=self._chain(), metadata={}))
        self.assertEqual(absorbed.get("a2"), frozenset({"B"}))
        self.assertFalse(absorbed.get("a1"))
        self.assertEqual(absorbed.get("n"), frozenset({"A", "B", "C"}))

    def test_remainder_goes_to_the_commune_that_had_absorbed_others(self) -> None:
        """Airvault: its associated contour is the former seat alone."""
        rows = self._chain()
        n_contour = box(0, 0, 4, 1)
        catalog, _, resolved = self._setup(rows, [(rows[4], n_contour)])
        insert_candidates(
            self.connection,
            [
                test_deductions.associated_candidate(rows[2], box(0, 0, 1, 1), "seat"),
                test_deductions.associated_candidate(rows[3], box(3, 0, 4, 1), "c"),
            ],
        )
        canonicalize_candidate_table(self.connection)
        info = load_candidate_info(self.connection)
        test_deductions.DeductionTests._derive_rounds(
            self, catalog, info, resolved  # type: ignore[arg-type]
        )
        info = load_candidate_info(self.connection)
        result = compute_assignments(catalog, info)
        areas = dict(
            self.connection.execute(
                "SELECT candidate_id, ST_Area(geometry) FROM contour_candidates"
            ).fetchall()
        )
        self.assertAlmostEqual(areas[result.resolved["a2"]], 3.0)
        self.assertAlmostEqual(areas[result.resolved["c1"]], 1.0)

    def test_rejections_do_not_block_the_rules(self) -> None:
        rows = self._chain()
        catalog, info, _ = self._setup(rows, [(rows[4], box(0, 0, 1, 1)), (rows[3], box(0, 0, 1, 1))])
        candidate = next(c for c in info if c["entity_key"] == "c1")
        for decision, blocked in (("reject", False), ("accept", True)):
            with self.subTest(decision):
                decisions = [
                    {
                        "decision": decision,
                        "entity_key": "c1",
                        "entity_uri": "uri/c1",
                        "candidate_id": candidate["candidate_id"],
                        "candidate_hash": candidate["candidate_hash"],
                        "cog_row_hash": "hash/c1",
                        "rules_version": DEFAULT_RULES_VERSION,
                    }
                ]
                computation = compute_assignments(catalog, info, decisions=decisions)
                self.assertEqual(
                    "c1"
                    in _derivation_blocked_targets(catalog, info, computation, decisions),
                    blocked,
                )

    def test_an_accepted_rule_contour_can_be_derived_again(self) -> None:
        rows = self._chain()
        catalog, info, _ = self._setup(rows, [(rows[4], box(0, 0, 1, 1))])
        decisions = [
            {"decision": "accept", "entity_uri": "uri/c1", "candidate_id": "derived"}
        ]
        computation = compute_assignments(catalog, info)
        self.assertNotIn(
            "c1", _derivation_blocked_targets(catalog, info, computation, decisions)
        )

    def test_a_later_divided_commune_holds_the_cells_of_all_parts(self) -> None:
        rows = (
            row("m1", "91001", "1943-01-01", "1950-01-01", end_event="name"),
            row("m2", "91001", "1950-01-01", "1957-01-01", start_event="name", end_event="div"),
            row("m3", "91001", "1957-01-01", "1962-07-03", start_event="div"),
            row("k", "91002", "1957-01-01", "1962-07-03", start_event="div"),
            # Essonne reuses the code after the partition.
            row("fr", "91001", "1968-01-01"),
        )
        catalog = EntityCatalog(rows=rows, metadata={})
        self.assertEqual(
            held_partition_codes(catalog),
            {"m1": {"91001", "91002"}, "m2": {"91001", "91002"}},
        )
        create_entity_table(self.connection, catalog)
        create_candidate_table(self.connection)
        path = self.root / "algeria.parquet"
        self.connection.execute(
            "COPY (SELECT code AS insee_code, DATE '1943-01-01' AS start_date, "
            "DATE '1962-07-05' AS end_date, 'x' AS geometry_source, "
            "true AS needs_review, 'n' AS notes, ST_GeomFromText(wkt) AS geometry "
            f"FROM (VALUES ('91001', '{box(0, 0, 1, 1)}'), ('91002', '{box(1, 0, 3, 1)}')) "
            f"t(code, wkt)) TO '{path}' (FORMAT PARQUET)"
        )
        registry = InfoCurrentStoredData()
        registry.add_data(
            "algeria_departments_1943_1962",
            GeoParquetFileMetadata(
                path, [StringColumnDataType("insee_code"), GeometryColumnDataType("geometry")]
            ),
        )
        _ingest_partitions(self.connection, registry, catalog)
        areas = dict(
            self.connection.execute(
                "SELECT entity_key, ST_Area(geometry) FROM contour_candidates"
            ).fetchall()
        )
        self.assertEqual(areas, {"m1": 3.0, "m2": 3.0, "m3": 1.0, "k": 2.0})


class SharedTerritoryTests(_SpatialTests):
    def _run(self, rows, known, places=None):
        catalog, info, resolved = self._setup(rows, known)
        plans = plan_shared_territories(catalog, info, resolved)

        def insert(**values: Any) -> None:
            _insert_rule_candidate(self.connection, **values)

        report = build_shared_territories(self.connection, plans, places, insert)
        canonicalize_candidate_table(self.connection)
        info = load_candidate_info(self.connection)
        result = compute_assignments(catalog, info)
        shapes = dict(
            self.connection.execute(
                "SELECT entity_key, ST_Area(geometry) FROM contour_candidates "
                "WHERE match_method = 'cog_shared_territory'"
            ).fetchall()
        )
        return report, shapes, result, info

    def _suppressed(self):
        rows = (
            row("a1", "00A01", "1943-01-01", "1965-01-01", end_event="e"),
            row("b1", "00B01", "1943-01-01", "1965-01-01", end_event="e"),
            row("s1", "00S01", "1943-01-01", "1965-01-01", end_event="e"),
            row("a2", "00A01", "1965-01-01", start_event="e"),
            row("b2", "00B01", "1965-01-01", start_event="e"),
        )
        return rows, [(rows[3], box(0, 48, 0.1, 48.1)), (rows[4], box(0.1, 48, 0.2, 48.1))]

    def test_suppressed_commune_is_cut_out_of_its_heirs(self) -> None:
        rows, known = self._suppressed()
        places = self.places(
            ("00A01", "Q1", 0.02, 48.05),
            ("00B01", "Q2", 0.18, 48.05),
            ("00S01", "Q3", 0.098, 48.05),
        )
        report, shapes, result, info = self._run(rows, known, places)
        self.assertEqual([item["mode"] for item in report], ["shared"])
        self.assertEqual(set(shapes), {"a1", "b1", "s1"})
        self.assertAlmostEqual(sum(shapes.values()), 0.02, places=6)
        self.assertAlmostEqual(shapes["s1"], 0.008, places=3)
        self.assertEqual(set(result.resolved), {"a1", "b1", "s1", "a2", "b2"})
        shared = [c for c in info if c["match_method"] == "cog_shared_territory"]
        self.assertTrue(all(c["approximation"] for c in shared))
        self.assertEqual(
            {json.loads(c["derivation"])["rule"] for c in shared}, {RULE_SHARED_TERRITORY}
        )

    def test_without_seat_the_event_stays_in_review(self) -> None:
        rows, known = self._suppressed()
        for places in (None, self.places(("00A01", "Q1", 0.02, 48.05))):
            with self.subTest(places is None):
                test_deductions.DeductionTests._reset(self)  # type: ignore[arg-type]
                self.connection.execute("SET geometry_always_xy = true")
                report, shapes, result, _ = self._run(rows, known, places)
                self.assertEqual([item["mode"] for item in report], ["shared_incomplete"])
                self.assertFalse(shapes)
                self.assertNotIn("s1", result.resolved)

    def test_created_commune_returns_to_its_neighbours(self) -> None:
        rows = (
            row("a1", "00A01", "1943-01-01", "1977-01-01", end_event="e"),
            row("b1", "00B01", "1943-01-01", "1977-01-01", end_event="e"),
            row("a2", "00A01", "1977-01-01", start_event="e"),
            row("b2", "00B01", "1977-01-01", start_event="e"),
            row("c", "00C01", "1977-01-01", start_event="e"),
        )
        event = shared_territory_events(EntityCatalog(rows=rows, metadata={}))[0]
        self.assertEqual([item["entity_key"] for item in event.created], ["c"])
        report, shapes, result, _ = self._run(
            rows,
            [
                (rows[2], box(0, 48, 0.1, 48.1)),
                (rows[3], box(0.2, 48, 0.3, 48.1)),
                (rows[4], box(0.1, 48, 0.2, 48.1)),
            ],
        )
        self.assertEqual([item["mode"] for item in report], ["shared"])
        self.assertAlmostEqual(shapes["a1"], 0.015, places=4)
        self.assertAlmostEqual(shapes["b1"], 0.015, places=4)
        self.assertIn("a1", result.resolved)


class CoherenceTests(_SpatialTests):
    def _check(self, rows, known, decisions=()):
        catalog, info, _ = self._setup(rows, known)
        decisions = [
            {
                "decision": "accept",
                "entity_key": c["entity_key"],
                "entity_uri": c["entity_uri"],
                "candidate_id": c["candidate_id"],
                "candidate_hash": c["candidate_hash"],
                "cog_row_hash": c["cog_row_hash"],
                "rules_version": DEFAULT_RULES_VERSION,
            }
            for c in info
            if c["entity_key"] in decisions
        ]
        computation = compute_assignments(catalog, info, decisions=decisions)
        return withhold_incoherent_contours(self.connection, catalog, computation)

    FUSION = (
        row("a1", "00A01", "1943-01-01", "1965-01-01", end_event="e"),
        row("b1", "00B01", "1943-01-01", "1965-01-01", end_event="e"),
        row("a2", "00A01", "1965-01-01", start_event="e"),
    )

    def test_coherent_event_is_left_alone(self) -> None:
        a1, b1, a2 = self.FUSION
        result = self._check(
            self.FUSION,
            [(a1, box(0, 48, 0.1, 48.1)), (b1, box(0.1, 48, 0.2, 48.1)),
             (a2, box(0, 48, 0.2, 48.1))],
        )
        self.assertEqual(set(result.resolved), {"a1", "b1", "a2"})
        self.assertFalse(result.quality_issues)

    def test_lost_territory_is_withheld_with_its_reason(self) -> None:
        a1, b1, a2 = self.FUSION
        known = [(a1, box(0, 48, 0.1, 48.1)), (b1, box(0.1, 48, 0.15, 48.1)),
                 (a2, box(0, 48, 0.2, 48.1))]
        result = self._check(self.FUSION, known)
        self.assertEqual(set(result.resolved), {"a2"})
        self.assertIn("territory_not_conserved", result.entity_reasons["a1"])
        decisions = {r["entity_key"]: r["decision"] for r in result.assignments}
        self.assertEqual(
            decisions, {"a1": "needs_review", "b1": "needs_review", "a2": "auto_accept"}
        )
        self.assertEqual({r["entity_key"] for r in result.review_queue}, {"a1", "b1"})
        self.assertEqual(len(result.provenance), 1)
        self.assertEqual({r["severity"] for r in result.quality_issues}, {"BLOQUANT"})

    def test_human_acceptance_is_only_reported(self) -> None:
        a1, b1, a2 = self.FUSION
        known = [(a1, box(0, 48, 0.1, 48.1)), (b1, box(0.1, 48, 0.15, 48.1)),
                 (a2, box(0, 48, 0.2, 48.1))]
        result = self._check(self.FUSION, known, decisions=("a1",))
        self.assertEqual(set(result.resolved), {"a1", "b1", "a2"})
        self.assertEqual({r["severity"] for r in result.quality_issues}, {"REVUE"})

    def test_merged_commune_must_contain_what_it_absorbed(self) -> None:
        a1, b1, a2 = self.FUSION
        # The absorbed commune is resolved, and lies elsewhere.
        result = self._check(
            self.FUSION, [(b1, box(0.1, 48, 0.2, 48.1)), (a2, box(0, 48, 0.1, 48.1))]
        )
        self.assertEqual(set(result.resolved), {"b1"})
        self.assertIn("absorbed_commune_outside", result.entity_reasons["a2"])
        # It is unresolved: its seat decides, unless it lies outside the
        # current commune too (homonym, misplaced item).
        later = row("n", "00A01", "1970-01-01", start_event="e3")
        ended = {**a2, "end_date": "1970-01-01", "end_event_uri": "e3"}
        beside = row("x", "00X01", "1943-01-01", "1970-01-01", end_event="e3")
        rows = (a1, b1, ended, beside, later)
        known = [
            (ended, box(0, 48, 0.1, 48.1)),
            (beside, box(0.1, 48, 0.2, 48.1)),
            (later, box(0, 48, 0.2, 48.1)),
        ]
        for lon, kept in ((0.05, True), (0.12, False), (0.25, True), (5.0, True)):
            with self.subTest(lon):
                test_deductions.DeductionTests._reset(self)  # type: ignore[arg-type]
                self.connection.execute("SET geometry_always_xy = true")
                self.places(("00B01", "Q1", lon, 48.05)).load(self.connection)
                result = self._check(rows, known)
                self.assertEqual("a2" in result.resolved, kept)


if __name__ == "__main__":
    unittest.main()
