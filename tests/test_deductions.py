import csv
import json
import tempfile
import unittest
from pathlib import Path
from typing import Any

import duckdb

from rnipp_geo_data_collector.contours.deduction import (
    DEPARTMENT_COMMUNE_UNION_METHOD,
    DERIVED_SOURCE,
    RULE_ASSOCIATED_PREDECESSOR,
    RULE_DEPARTMENT_COMMUNE_UNION,
    apply_historical_deductions,
    completed_event_uris,
    department_commune_union_targets,
    plan_department_commune_unions,
    plan_historical_deductions,
)
from rnipp_geo_data_collector.contours.entities import (
    EntityCatalog,
    create_entity_table,
    load_entity_catalog,
)
from rnipp_geo_data_collector.contours.history import build_historical_contour_proposals
from rnipp_geo_data_collector.contours.materialize import materialize_validated_contours
from rnipp_geo_data_collector.contours.model import (
    DEFAULT_RULES_VERSION,
    make_candidate,
    stable_hash,
)
from rnipp_geo_data_collector.contours.resolution import (
    _derivation_blocked_targets,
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
from rnipp_geo_data_collector.metadata import (
    BooleanColumnDataType,
    GeoParquetFileMetadata,
    StringListColumnDataType,
)
from tests.test_contour_pipeline import make_registry

LEFT = "POLYGON((0 0,1 0,1 1,0 1,0 0))"
RIGHT = "POLYGON((1 0,2 0,2 1,1 1,1 0))"
FULL = "POLYGON((0 0,2 0,2 1,0 1,0 0))"
OUTSIDE = "POLYGON((10 10,11 10,11 11,10 11,10 10))"


def row(
    key: str,
    code: str,
    start: str | None,
    end: str | None = None,
    *,
    start_event: str | None = None,
    end_event: str | None = None,
    entity_type: str = "communes",
    **extra: Any,
) -> dict:
    result = {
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
    # Rule R6 tests attach COG-only fields (``parent_uri`` on communes,
    # ``is_france_metropolitaine`` on departments) without changing the
    # shared helper signature of every other test.
    result.update(extra)
    return result


def known_candidate(
    entity_row: dict,
    wkt: str,
    source_id: str,
    *,
    approximation: bool = False,
    match_method: str = "insee_code_exact",
    status: str = "proposed",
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
            "match_method": match_method,
            "match_score": 1.0,
            "status": status,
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


def associated_candidate(entity_row: dict, wkt: str, source_id: str) -> dict:
    """Admin Express associated/delegated candidate in its step-09 shape.

    This is the rule R1 evidence: a ``current``-period, review-flagged
    candidate that is never accepted on its own but determines the target
    period contour of a direct predecessor of an active terminal.
    """

    return make_candidate(
        {
            "entity_uri": entity_row["entity_uri"],
            "entity_key": entity_row["entity_key"],
            "entity_type": entity_row["entity_type"],
            "cog_row_hash": entity_row["cog_row_hash"],
            "source_entity_key": entity_row["insee_code"],
            "source": "adminexpress_associee_ou_deleguee",
            "source_id": source_id,
            "source_period": "current",
            "match_method": "adminexpress_associated_exact",
            "match_score": 1.0,
            "status": "needs_review",
            "geometry": wkt,
            "geometry_hash": stable_hash(wkt),
            "derivation": "adminexpress_associated",
            "review_key": entity_row["entity_key"],
            "source_snapshot": f"snapshot/{source_id}",
            "source_hash": f"response/{source_id}",
            "approximation": False,
            "component_id": source_id,
        }
    )


def difference_candidate(entity_row: dict, wkt: str, source_id: str) -> dict:
    """Precomputed Admin Express difference candidate in its step-09 shape.

    This is the rule R2 consistency control: a ``current``-period hint kept
    beside the dynamically recomputed deduction, never a competing contour.
    """

    return make_candidate(
        {
            "entity_uri": entity_row["entity_uri"],
            "entity_key": entity_row["entity_key"],
            "entity_type": entity_row["entity_type"],
            "cog_row_hash": entity_row["cog_row_hash"],
            "source_entity_key": entity_row["insee_code"],
            "source": "adminexpress_difference",
            "source_id": source_id,
            "source_period": "current",
            "match_method": "adminexpress_difference",
            "match_score": 0.75,
            "status": "proposed",
            "geometry": wkt,
            "geometry_hash": stable_hash(wkt),
            "derivation": "adminexpress_current_minus_associated",
            "review_key": entity_row["entity_key"],
            "source_snapshot": f"snapshot/{source_id}",
            "source_hash": f"response/{source_id}",
            "approximation": True,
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

    def _derive_rounds(
        self,
        catalog: EntityCatalog,
        info: list[dict],
        resolved: dict[str, str],
    ):
        """Mimic the resolution fixed-point loop across deduction rounds.

        Round 1 applies the first winning rule per entity; later rounds
        reconsider entities that stayed unresolved and plan rule-consistency
        checks for entities a deduction already resolved.  The final state
        mirrors the pipeline: canonicalize once more, then recompute.
        """

        attempted: set[str] = set()
        all_specs = []
        while True:
            specs = plan_historical_deductions(
                catalog, info, resolved, attempted=attempted
            )
            if not specs:
                break
            all_specs.extend(specs)
            attempted.update(spec.spec_id for spec in specs)
            inserted = apply_historical_deductions(self.connection, specs)
            if not inserted:
                break
            canonicalize_candidate_table(self.connection)
            info = load_candidate_info(self.connection)
            result = compute_assignments(catalog, info)
            if set(result.resolved) == set(resolved):
                break
            resolved = result.resolved
        canonicalize_candidate_table(self.connection)
        info = load_candidate_info(self.connection)
        result = compute_assignments(catalog, info)
        return all_specs, info, result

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

    def test_code_reuse_after_interruption_does_not_block_qualified_events(self) -> None:
        # The real Aigueblanche situation: INSEE 73024 is used by Les
        # Avanchers (1943-1972) and reused after an interruption by Les
        # Avanchers-Valmorel (1988-active).  Qualified events identify
        # their entities by URI and event membership, so the reuse is a
        # reported diagnostic only and never disqualifies a deduction.
        parent = row("parent", "73003", "1972-07-18", "1988-01-01", end_event="div")
        left = row("left", "73003", "1988-01-01", "2019-01-01", start_event="div")
        right = row("right", "73024", "1988-01-01", start_event="div")
        reused = row("reused", "73024", "1943-01-01", "1972-07-18")
        catalog, info, resolved = self._setup(
            (parent, left, right, reused), [(left, LEFT), (right, RIGHT)]
        )
        specs = plan_historical_deductions(catalog, info, resolved)
        self.assertEqual(len(specs), 1)
        self.assertEqual(specs[0].rule, "division_union")
        self.assertEqual(specs[0].target_key, "parent")
        inserted = apply_historical_deductions(self.connection, specs)
        self.assertEqual(inserted, 1)
        canonicalize_candidate_table(self.connection)
        info = load_candidate_info(self.connection)
        result = compute_assignments(catalog, info)
        self.assertIn("parent", result.resolved)
        # Once the whole frontier is resolved the event leaves the review
        # queue, code reuse notwithstanding.
        self.assertIn("div", completed_event_uris(catalog, result.resolved))

    def test_duplicate_identity_still_blocks_qualified_events(self) -> None:
        a = row("a", "01", "1943-01-01", "1973-01-01", end_event="fusion")
        b = row("b", "02", "1943-01-01", "1973-01-01", end_event="fusion")
        new = row("new", "03", "1973-01-01", start_event="fusion")
        duplicate = {
            **a,
            "entity_key": "a-duplicate",
            "cog_row_hash": "hash/a-duplicate",
        }
        catalog, info, resolved = self._setup(
            (a, b, new, duplicate), [(a, LEFT), (b, RIGHT)]
        )
        # A duplicated global URI is an identity ambiguity: the event it
        # participates in stays out of every deduction.
        self.assertEqual(plan_historical_deductions(catalog, info, resolved), [])

    def test_associated_predecessor_adopts_unique_step09_evidence(self) -> None:
        a = row("a", "01", "1943-01-01", "1973-01-01", end_event="fusion")
        b = row("b", "02", "1943-01-01", "1973-01-01", end_event="fusion")
        new = row("new", "03", "1973-01-01", start_event="fusion")
        catalog, info, resolved = self._setup((a, b, new), [(b, RIGHT), (new, FULL)])
        insert_candidates(self.connection, [associated_candidate(a, LEFT, "assoc/a")])
        canonicalize_candidate_table(self.connection)
        info = load_candidate_info(self.connection)
        specs = plan_historical_deductions(catalog, info, resolved)
        self.assertEqual(len(specs), 1)
        self.assertEqual(specs[0].rule, RULE_ASSOCIATED_PREDECESSOR)
        self.assertEqual(specs[0].kind, "adopt")
        self.assertEqual(specs[0].match_method, "cog_associated_predecessor")
        self.assertEqual(specs[0].target_key, "a")
        self.assertFalse(specs[0].approximation)
        self.assertEqual(specs[0].source_period, "1943-01-01/1973-01-01")
        self.assertEqual(str(specs[0].source_start_date), "1943-01-01")
        self.assertEqual(str(specs[0].source_end_date), "1973-01-01")
        self.assertIsNotNone(specs[0].coverage_candidate_id)
        derivation = json.loads(specs[0].derivation)
        self.assertEqual(derivation["rule"], RULE_ASSOCIATED_PREDECESSOR)
        self.assertEqual(
            derivation["coverage_candidate_id"], specs[0].coverage_candidate_id
        )
        self.assertEqual(derivation["sources"][0]["role"], "adopt")
        # The original Admin Express period stays in the provenance identity.
        self.assertEqual(derivation["sources"][0]["source_period"], "current")
        inserted = apply_historical_deductions(self.connection, specs)
        self.assertEqual(inserted, 1)
        canonicalize_candidate_table(self.connection)
        info = load_candidate_info(self.connection)
        result = compute_assignments(catalog, info)
        self.assertIn("a", result.resolved)
        derived = self.connection.execute(
            "SELECT source_period, source_start_date, source_end_date,"
            " approximation, ST_Equals(geometry, ST_GeomFromText(?))"
            " FROM contour_candidates WHERE source=? AND entity_key='a'",
            [LEFT, DERIVED_SOURCE],
        ).fetchone()
        assert derived is not None
        self.assertEqual(derived[0], "1943-01-01/1973-01-01")
        self.assertEqual(str(derived[1]), "1943-01-01")
        self.assertEqual(str(derived[2]), "1973-01-01")
        self.assertFalse(derived[3])
        self.assertTrue(derived[4])

    def test_associated_predecessor_requires_active_terminal(self) -> None:
        a = row("a", "01", "1943-01-01", "1973-01-01", end_event="fusion")
        b = row("b", "02", "1943-01-01", "1973-01-01", end_event="fusion")
        new = row(
            "new",
            "03",
            "1973-01-01",
            "1993-01-01",
            start_event="fusion",
            end_event="fusion2",
        )
        catalog, info, resolved = self._setup((a, b, new), [(new, FULL)])
        insert_candidates(self.connection, [associated_candidate(a, LEFT, "assoc/a")])
        canonicalize_candidate_table(self.connection)
        info = load_candidate_info(self.connection)
        # R1 needs an active terminal; R2 needs every other predecessor known.
        self.assertEqual(plan_historical_deductions(catalog, info, resolved), [])

    def test_associated_predecessor_rejects_ambiguous_evidence(self) -> None:
        a = row("a", "01", "1943-01-01", "1973-01-01", end_event="fusion")
        b = row("b", "02", "1943-01-01", "1973-01-01", end_event="fusion")
        new = row("new", "03", "1973-01-01", start_event="fusion")
        catalog, info, resolved = self._setup((a, b, new), [(new, FULL)])
        insert_candidates(
            self.connection,
            [
                associated_candidate(a, LEFT, "assoc/a1"),
                associated_candidate(a, RIGHT, "assoc/a2"),
            ],
        )
        canonicalize_candidate_table(self.connection)
        info = load_candidate_info(self.connection)
        self.assertEqual(plan_historical_deductions(catalog, info, resolved), [])

    def test_associated_predecessor_requires_coverage_by_terminal(self) -> None:
        a = row("a", "01", "1943-01-01", "1973-01-01", end_event="fusion")
        b = row("b", "02", "1943-01-01", "1973-01-01", end_event="fusion")
        new = row("new", "03", "1973-01-01", start_event="fusion")
        catalog, info, resolved = self._setup((a, b, new), [(b, RIGHT), (new, FULL)])
        insert_candidates(self.connection, [associated_candidate(a, OUTSIDE, "assoc/a")])
        canonicalize_candidate_table(self.connection)
        info = load_candidate_info(self.connection)
        specs = plan_historical_deductions(catalog, info, resolved)
        self.assertEqual(len(specs), 1)
        self.assertEqual(specs[0].rule, RULE_ASSOCIATED_PREDECESSOR)
        inserted = apply_historical_deductions(self.connection, specs)
        self.assertEqual(inserted, 0)
        canonicalize_candidate_table(self.connection)
        info = load_candidate_info(self.connection)
        result = compute_assignments(catalog, info)
        self.assertNotIn("a", result.resolved)
        count = self.connection.execute(
            "SELECT count(*) FROM contour_candidates WHERE source=?",
            [DERIVED_SOURCE],
        ).fetchone()
        assert count is not None
        self.assertEqual(count[0], 0)

    def test_rule_consistency_merges_equivalent_rules(self) -> None:
        a = row("a", "01", "1943-01-01", "1973-01-01", end_event="fusion")
        b = row("b", "02", "1943-01-01", "1973-01-01", end_event="fusion")
        new = row("new", "03", "1973-01-01", start_event="fusion")
        catalog, info, resolved = self._setup((a, b, new), [(b, RIGHT), (new, FULL)])
        insert_candidates(self.connection, [associated_candidate(a, LEFT, "assoc/a")])
        canonicalize_candidate_table(self.connection)
        info = load_candidate_info(self.connection)
        specs, info, result = self._derive_rounds(catalog, info, resolved)
        # Round 1 adopts the associated contour (R1); round 2 re-derives it
        # from the known target and siblings (R2) as a consistency check.
        self.assertEqual(
            [spec.rule for spec in specs],
            [RULE_ASSOCIATED_PREDECESSOR, "fusion_difference"],
        )
        self.assertTrue(json.loads(specs[1].derivation)["consistency_check"])
        derived = self.connection.execute(
            "SELECT match_method, derivation FROM contour_candidates"
            " WHERE source=? AND entity_key='a'",
            [DERIVED_SOURCE],
        ).fetchall()
        self.assertEqual(len(derived), 1)
        self.assertEqual(derived[0][0], "cog_associated_predecessor")
        derivation = json.loads(derived[0][1])
        self.assertIn("consistency", derivation)
        entry = derivation["consistency"][0]
        self.assertEqual(entry["rule"], "fusion_difference")
        self.assertEqual(entry["status"], "equivalent")
        self.assertIn("a", result.resolved)

    def test_rule_consistency_divergence_goes_to_review(self) -> None:
        partial = "POLYGON((0 0,0.5 0,0.5 1,0 1,0 0))"
        a = row("a", "01", "1943-01-01", "1973-01-01", end_event="fusion")
        b = row("b", "02", "1943-01-01", "1973-01-01", end_event="fusion")
        new = row("new", "03", "1973-01-01", start_event="fusion")
        catalog, info, resolved = self._setup((a, b, new), [(b, RIGHT), (new, FULL)])
        insert_candidates(self.connection, [associated_candidate(a, partial, "assoc/a")])
        canonicalize_candidate_table(self.connection)
        info = load_candidate_info(self.connection)
        specs, info, result = self._derive_rounds(catalog, info, resolved)
        self.assertEqual(
            [spec.rule for spec in specs],
            [RULE_ASSOCIATED_PREDECESSOR, "fusion_difference"],
        )
        derived = self.connection.execute(
            "SELECT match_method FROM contour_candidates"
            " WHERE source=? AND entity_key='a' ORDER BY match_method",
            [DERIVED_SOURCE],
        ).fetchall()
        self.assertEqual(
            [item[0] for item in derived],
            ["cog_associated_predecessor", "cog_fusion_difference"],
        )
        # Divergent rules keep both candidates and route the entity to human
        # review instead of silently picking one geometry.
        self.assertNotIn("a", result.resolved)
        review = [item for item in result.review_queue if item["entity_key"] == "a"]
        self.assertTrue(review)
        self.assertEqual(
            {item["reason"] for item in review},
            {"multiple possible contour candidates"},
        )

    def test_dynamic_difference_records_precomputed_evidence(self) -> None:
        a = row("a", "01", "1943-01-01", "1973-01-01", end_event="fusion")
        b = row("b", "02", "1943-01-01", "1973-01-01", end_event="fusion")
        new = row("new", "03", "1973-01-01", start_event="fusion")
        catalog, info, resolved = self._setup((a, b, new), [(b, RIGHT), (new, FULL)])
        insert_candidates(
            self.connection,
            [difference_candidate(a, LEFT, "difference/new:b")],
        )
        canonicalize_candidate_table(self.connection)
        info = load_candidate_info(self.connection)
        specs, info, result = self._derive_rounds(catalog, info, resolved)
        self.assertEqual([spec.rule for spec in specs], ["fusion_difference"])
        self.assertIn("a", result.resolved)
        evidence_id = self.connection.execute(
            "SELECT candidate_id FROM contour_candidates"
            " WHERE match_method = 'adminexpress_difference'"
        ).fetchone()
        assert evidence_id is not None
        derived = self.connection.execute(
            "SELECT derivation FROM contour_candidates"
            " WHERE source = ? AND entity_key = 'a'"
            " AND match_method = 'cog_fusion_difference'",
            [DERIVED_SOURCE],
        ).fetchone()
        assert derived is not None
        derivation = json.loads(derived[0])
        evidence_check = derivation["evidence_check"]
        self.assertEqual(evidence_check["status"], "equivalent")
        self.assertEqual(
            evidence_check["evidence_candidate_id"], evidence_id[0]
        )
        self.assertIsNotNone(evidence_check["geometry_hash"])

    def test_dynamic_difference_records_divergent_evidence(self) -> None:
        partial = "POLYGON((0 0,0.5 0,0.5 1,0 1,0 0))"
        a = row("a", "01", "1943-01-01", "1973-01-01", end_event="fusion")
        b = row("b", "02", "1943-01-01", "1973-01-01", end_event="fusion")
        new = row("new", "03", "1973-01-01", start_event="fusion")
        catalog, info, resolved = self._setup((a, b, new), [(b, RIGHT), (new, FULL)])
        insert_candidates(
            self.connection,
            [difference_candidate(a, partial, "difference/new:b")],
        )
        canonicalize_candidate_table(self.connection)
        info = load_candidate_info(self.connection)
        specs, info, result = self._derive_rounds(catalog, info, resolved)
        self.assertEqual([spec.rule for spec in specs], ["fusion_difference"])
        # Divergent evidence is recorded for audit but never blocks the rule
        # result: the precomputed hint is period-incompatible and cannot
        # compete with the target-period deduction candidate.
        self.assertIn("a", result.resolved)
        derived = self.connection.execute(
            "SELECT derivation FROM contour_candidates"
            " WHERE source = ? AND entity_key = 'a'"
            " AND match_method = 'cog_fusion_difference'",
            [DERIVED_SOURCE],
        ).fetchone()
        assert derived is not None
        derivation = json.loads(derived[0])
        self.assertEqual(derivation["evidence_check"]["status"], "divergent")

    def test_evidence_candidates_do_not_block_derivation(self) -> None:
        a = row("a", "01", "1943-01-01", "1973-01-01", end_event="fusion")
        b = row("b", "02", "1943-01-01", "1973-01-01", end_event="fusion")
        new = row("new", "03", "1973-01-01", start_event="fusion")
        c = row("c", "04", "1943-01-01", "1973-01-01")
        catalog, info, _resolved = self._setup((a, b, new, c), [(new, FULL)])
        insert_candidates(
            self.connection,
            [
                associated_candidate(a, LEFT, "assoc/a"),
                associated_candidate(b, RIGHT, "assoc/b1"),
                associated_candidate(b, OUTSIDE, "assoc/b2"),
                known_candidate(
                    c,
                    LEFT,
                    "fuzzy/c",
                    match_method="name_fuzzy",
                    status="proposed",
                ),
            ],
        )
        canonicalize_candidate_table(self.connection)
        info = load_candidate_info(self.connection)
        computation = compute_assignments(catalog, info)
        blocked = _derivation_blocked_targets(catalog, info, computation, decisions=[])
        # A single Admin Express associated candidate is rule evidence, not a
        # blocking review requirement; ambiguous evidence and fuzzy candidates
        # still block.
        self.assertNotIn("a", blocked)
        self.assertNotIn("new", blocked)
        self.assertIn("b", blocked)
        self.assertIn("c", blocked)
        blocked_with_decision = _derivation_blocked_targets(
            catalog,
            info,
            computation,
            decisions=[{"entity_uri": "uri/a"}],
        )
        # An explicit human decision on the entity still blocks deduction.
        self.assertIn("a", blocked_with_decision)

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

    def test_derived_entity_leaves_review_while_unresolved_successors_stay(self) -> None:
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
            # uri/b's own contour is settled by the deduction rule, so its
            # event-e2 proposal is satisfied and leaves the queue even though
            # the event is not complete yet.
            self.assertFalse(
                any(item["entity_uri"] == "uri/b" for item in review)
            )
            # The unresolved successors of the same event stay visible with
            # their own review rows.
            self.assertTrue(
                any(item["entity_uri"] == "uri/c" for item in review)
            )
            self.assertTrue(
                any(item["entity_uri"] == "uri/d" for item in review)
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

    # Rule R6 — department_commune_union.

    def test_department_union_scope_membership_and_period(self) -> None:
        dep = row(
            "dep",
            "01",
            "1943-01-01",
            "1970-01-01",
            end_event="dep-end",
            entity_type="departements",
            is_france_metropolitaine=True,
        )
        overseas = row(
            "overseas",
            "02",
            "1943-01-01",
            "1970-01-01",
            end_event="overseas-end",
            entity_type="departements",
            is_france_metropolitaine=False,
        )
        active = row(
            "active",
            "03",
            "1943-01-01",
            entity_type="departements",
            is_france_metropolitaine=True,
        )
        # Members of the target department: one closed historical row and one
        # open row whose ``parent_uri`` also lists another department.
        c1 = row("c1", "01001", "1943-01-01", "1960-01-01", parent_uri="uri/dep")
        c2 = row("c2", "01002", "1950-01-01", parent_uri="uri/dep|uri/other")
        # Out of the end-exclusive department period, undated, or unrelated.
        after = row("after", "01003", "1975-01-01", parent_uri="uri/dep")
        undated = row("undated", "01004", None, parent_uri="uri/dep")
        orphan = row("orphan", "01005", "1943-01-01", "1960-01-01")
        catalog, info, resolved = self._setup(
            (dep, overseas, active, c1, c2, after, undated, orphan),
            [(c1, LEFT), (c2, RIGHT)],
        )
        # Only the historical metropolitan department row is in scope.
        self.assertEqual(department_commune_union_targets(catalog), {"dep"})
        specs = plan_department_commune_unions(catalog, info, resolved)
        self.assertEqual(len(specs), 1)
        spec = specs[0]
        self.assertEqual(spec.target_key, "dep")
        self.assertEqual(spec.rule, RULE_DEPARTMENT_COMMUNE_UNION)
        self.assertEqual(spec.kind, "union")
        self.assertEqual(spec.match_method, DEPARTMENT_COMMUNE_UNION_METHOD)
        self.assertEqual(spec.event_uri, "dep-end")
        self.assertEqual(spec.source_period, "1943-01-01/1970-01-01")
        self.assertTrue(spec.approximation)
        self.assertEqual(spec.status, "proposed")
        self.assertIsNone(spec.review_reason)
        derivation = json.loads(spec.derivation)
        self.assertEqual(derivation["member_count"], 2)
        self.assertEqual(
            {item["entity_key"] for item in derivation["sources"]}, {"c1", "c2"}
        )
        self.assertEqual(
            set(spec.source_candidate_ids), {resolved["c1"], resolved["c2"]}
        )
        inserted = apply_historical_deductions(self.connection, specs)
        self.assertEqual(inserted, 1)
        derived = self.connection.execute(
            "SELECT ST_Area(geometry), approximation, match_method, source_period"
            " FROM contour_candidates WHERE source=? AND entity_key='dep'",
            [DERIVED_SOURCE],
        ).fetchone()
        assert derived is not None
        self.assertEqual(derived[0], 2.0)
        self.assertTrue(derived[1])
        self.assertEqual(derived[2], DEPARTMENT_COMMUNE_UNION_METHOD)
        self.assertEqual(derived[3], "1943-01-01/1970-01-01")

    def test_department_union_substitutes_resolved_successor_terminals(self) -> None:
        dep = row(
            "dep",
            "01",
            "1943-01-01",
            "1970-01-01",
            end_event="dep-end",
            entity_type="departements",
            is_france_metropolitaine=True,
        )
        c1 = row(
            "c1", "01001", "1943-01-01", "1960-01-01", end_event="fus",
            parent_uri="uri/dep",
        )
        c2 = row(
            "c2", "01002", "1943-01-01", "1960-01-01", end_event="fus",
            parent_uri="uri/dep",
        )
        c3 = row("c3", "01003", "1960-01-01", start_event="fus")
        catalog, info, resolved = self._setup(
            (dep, c1, c2, c3), [(c2, RIGHT), (c3, LEFT)]
        )
        specs = plan_department_commune_unions(catalog, info, resolved)
        self.assertEqual(len(specs), 1)
        spec = specs[0]
        # c1 has no contour of its own: its branch follows the qualified
        # fusion into the resolved c3 contour.
        self.assertEqual(
            set(spec.source_candidate_ids), {resolved["c2"], resolved["c3"]}
        )
        self.assertEqual(spec.status, "proposed")
        derivation = json.loads(spec.derivation)
        self.assertEqual(derivation["member_count"], 2)
        self.assertNotIn("incomplete_members", derivation)
        graph = json.loads(spec.graph_path)
        self.assertIn(["c1", "c3"], graph)
        self.assertIn(["c2", "c2"], graph)
        inserted = apply_historical_deductions(self.connection, specs)
        self.assertEqual(inserted, 1)
        canonicalize_candidate_table(self.connection)
        derived = self.connection.execute(
            "SELECT ST_Area(geometry), match_method FROM contour_candidates"
            " WHERE source=? AND entity_key='dep'",
            [DERIVED_SOURCE],
        ).fetchone()
        assert derived is not None
        self.assertEqual(derived[0], 2.0)
        self.assertEqual(derived[1], DEPARTMENT_COMMUNE_UNION_METHOD)

    def test_department_union_incomplete_branch_stays_review_evidence(self) -> None:
        dep = row(
            "dep",
            "01",
            "1943-01-01",
            "1970-01-01",
            end_event="dep-end",
            entity_type="departements",
            is_france_metropolitaine=True,
        )
        c1 = row("c1", "01001", "1943-01-01", "1960-01-01", parent_uri="uri/dep")
        # c4 dead-ends: no candidate and no qualified successor event.
        c4 = row("c4", "01004", "1943-01-01", "1960-01-01", parent_uri="uri/dep")
        catalog, info, resolved = self._setup((dep, c1, c4), [(c1, LEFT)])
        specs = plan_department_commune_unions(catalog, info, resolved)
        self.assertEqual(len(specs), 1)
        spec = specs[0]
        # The union of the available terminals is exported as review evidence,
        # never as an auto-acceptable contour.
        self.assertEqual(spec.status, "incomplete")
        review_reason = spec.review_reason
        assert isinstance(review_reason, str)
        self.assertIn(RULE_DEPARTMENT_COMMUNE_UNION, review_reason)
        derivation = json.loads(spec.derivation)
        self.assertEqual(derivation["member_count"], 2)
        self.assertEqual(derivation["incomplete_members"], ["c4"])
        self.assertEqual(set(spec.source_candidate_ids), {resolved["c1"]})
        inserted = apply_historical_deductions(self.connection, specs)
        self.assertEqual(inserted, 1)
        canonicalize_candidate_table(self.connection)
        info = load_candidate_info(self.connection)
        result = compute_assignments(catalog, info)
        self.assertNotIn("dep", result.resolved)
        incomplete = [
            issue
            for issue in result.quality_issues
            if issue["code"] == "incomplete_candidate"
        ]
        self.assertEqual(len(incomplete), 1)
        self.assertIn(RULE_DEPARTMENT_COMMUNE_UNION, incomplete[0]["message"])
        self.assertTrue(
            any(item["entity_key"] == "dep" for item in result.review_queue)
        )

    def test_department_union_without_resolvable_member_is_not_planned(self) -> None:
        dep = row(
            "dep",
            "01",
            "1943-01-01",
            "1970-01-01",
            end_event="dep-end",
            entity_type="departements",
            is_france_metropolitaine=True,
        )
        c5 = row("c5", "01005", "1943-01-01", "1960-01-01", parent_uri="uri/dep")
        catalog, info, resolved = self._setup((dep, c5), [])
        specs = plan_department_commune_unions(catalog, info, resolved)
        self.assertEqual(specs, [])

    def test_department_union_supersedes_review_grade_candidates(self) -> None:
        dep = row(
            "dep",
            "01",
            "1943-01-01",
            "1970-01-01",
            end_event="dep-end",
            entity_type="departements",
            is_france_metropolitaine=True,
        )
        c1 = row("c1", "01001", "1943-01-01", "1960-01-01", parent_uri="uri/dep")
        catalog, info, resolved = self._setup((dep, c1), [(c1, LEFT)])
        fuzzy = known_candidate(
            dep, RIGHT, "fuzzy/dep", match_method="ohm_name_fuzzy"
        )
        insert_candidates(self.connection, [fuzzy])
        canonicalize_candidate_table(self.connection)
        info = load_candidate_info(self.connection)
        specs = plan_department_commune_unions(catalog, info, resolved)
        self.assertEqual(len(specs), 1)
        inserted = apply_historical_deductions(self.connection, specs)
        self.assertEqual(inserted, 1)
        canonicalize_candidate_table(self.connection)
        info = load_candidate_info(self.connection)
        result = compute_assignments(catalog, info)
        # The deterministic union wins over the fuzzy alternative, which
        # stays visible as a non-selected candidate.
        self.assertIn("dep", result.resolved)
        department_assignments = [
            item
            for item in result.assignments
            if item["entity_key"] == "dep"
        ]
        selected = [
            item
            for item in department_assignments
            if item["decision"] == "auto_accept"
        ]
        self.assertEqual(len(selected), 1)
        self.assertEqual(selected[0]["candidate_id"], result.resolved["dep"])
        alternatives = [
            item
            for item in department_assignments
            if item["decision"] == "needs_review"
        ]
        self.assertEqual(len(alternatives), 1)
        # Canonicalization re-binds the candidate identity, so the fuzzy
        # alternative is looked up by method rather than by its pre-insert
        # candidate_id.
        fuzzy_in_table = next(
            item
            for item in info
            if item["entity_key"] == "dep"
            and item["match_method"] == "ohm_name_fuzzy"
        )
        self.assertEqual(alternatives[0]["candidate_id"], fuzzy_in_table["candidate_id"])
        self.assertEqual(alternatives[0]["reason"], "not selected")

    def test_department_union_does_not_supersede_exact_candidates(self) -> None:
        dep = row(
            "dep",
            "01",
            "1943-01-01",
            "1970-01-01",
            end_event="dep-end",
            entity_type="departements",
            is_france_metropolitaine=True,
        )
        c1 = row("c1", "01001", "1943-01-01", "1960-01-01", parent_uri="uri/dep")
        catalog, info, resolved = self._setup((dep, c1), [(c1, LEFT)])
        exact = known_candidate(dep, RIGHT, "exact/dep")
        insert_candidates(self.connection, [exact])
        canonicalize_candidate_table(self.connection)
        info = load_candidate_info(self.connection)
        specs = plan_department_commune_unions(catalog, info, resolved)
        self.assertEqual(len(specs), 1)
        inserted = apply_historical_deductions(self.connection, specs)
        self.assertEqual(inserted, 1)
        canonicalize_candidate_table(self.connection)
        info = load_candidate_info(self.connection)
        result = compute_assignments(catalog, info)
        # Two deterministic derivations of the same row remain a genuine
        # review question: the union never supersedes an exact candidate.
        self.assertNotIn("dep", result.resolved)
        self.assertTrue(
            any(
                item["entity_key"] == "dep"
                and item["reason"] == "multiple possible contour candidates"
                for item in result.review_queue
            )
        )

    def test_derivation_block_exempts_r6_targets_but_not_human_decisions(
        self,
    ) -> None:
        dep = row(
            "dep",
            "01",
            "1943-01-01",
            "1970-01-01",
            end_event="dep-end",
            entity_type="departements",
            is_france_metropolitaine=True,
        )
        c1 = row("c1", "01001", "1943-01-01", "1960-01-01", parent_uri="uri/dep")
        catalog, info, _resolved = self._setup((dep, c1), [(c1, LEFT)])
        # Two review-grade direct candidates: ambiguous direct evidence
        # blocks derivation planning by default.
        insert_candidates(
            self.connection,
            [
                known_candidate(
                    dep, RIGHT, "fuzzy/dep", match_method="ohm_name_fuzzy"
                ),
                known_candidate(
                    dep,
                    LEFT,
                    "graph/dep",
                    match_method="cog_graph",
                    status="needs_review",
                ),
            ],
        )
        canonicalize_candidate_table(self.connection)
        info = load_candidate_info(self.connection)
        computation = compute_assignments(catalog, info)
        blocked = _derivation_blocked_targets(catalog, info, computation, [])
        self.assertIn("dep", blocked)
        blocked = _derivation_blocked_targets(
            catalog, info, computation, [], exempt={"dep"}
        )
        self.assertNotIn("dep", blocked)
        # An explicit human decision still blocks every entity, exempt or not.
        fuzzy = next(
            item
            for item in info
            if item["entity_key"] == "dep"
            and item["match_method"] == "ohm_name_fuzzy"
        )
        decision = {
            "entity_uri": dep["entity_uri"],
            "cog_row_hash": dep["cog_row_hash"],
            "candidate_id": fuzzy["candidate_id"],
            "candidate_hash": fuzzy["candidate_hash"],
            "rules_version": DEFAULT_RULES_VERSION,
            "decision": "accept",
            "note": "reviewed",
            "reviewer": "reviewer",
            "decided_at": "2026-01-01T00:00:00Z",
        }
        blocked = _derivation_blocked_targets(
            catalog, info, computation, [decision], exempt={"dep"}
        )
        self.assertIn("dep", blocked)

    def test_department_union_through_resolution_pipeline(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)

            def pipeline(item: dict, **extra: Any) -> dict:
                result = {
                    "uri": item["entity_uri"],
                    "insee_code": item["insee_code"],
                    "label": item["label"],
                    "start_date": item["start_date"],
                    "end_date": item["end_date"],
                    "start_event_uri": item["start_event_uri"],
                    "end_event_uri": item["end_event_uri"],
                }
                result.update(extra)
                return result

            department_rows = [
                pipeline(
                    row(
                        "dep",
                        "01",
                        "1943-01-01",
                        "1970-01-01",
                        end_event="dep-end",
                        entity_type="departements",
                    ),
                    is_france_metropolitaine=True,
                ),
                pipeline(
                    row(
                        "dep-inc",
                        "02",
                        "1943-01-01",
                        "1970-01-01",
                        end_event="dep-inc-end",
                        entity_type="departements",
                    ),
                    is_france_metropolitaine=True,
                ),
            ]
            commune_items = [
                row("c1", "01001", "1943-01-01", "1960-01-01", end_event="fus"),
                row("c2", "01002", "1943-01-01", "1960-01-01", end_event="fus"),
                row("c3", "01003", "1960-01-01", start_event="fus"),
                row("c5", "01005", "1943-01-01", "1960-01-01"),
                row("c6", "01006", "1943-01-01", "1960-01-01"),
            ]
            parents = {
                "uri/c1": "uri/dep",
                "uri/c2": "uri/dep",
                "uri/c3": "uri/dep2",
                "uri/c5": "uri/dep-inc",
                "uri/c6": "uri/dep-inc",
            }
            commune_rows = [
                pipeline(item, parent_uri=parents[item["entity_uri"]])
                for item in commune_items
            ]
            registry = make_registry(
                root,
                self.connection,
                commune_rows=commune_rows,
                department_rows=department_rows,
                missing_uris={item["uri"] for item in (*commune_rows, *department_rows)},
                extra_columns={
                    "insee_communes": [
                        StringListColumnDataType(name="parent_uri", sep="|")
                    ],
                    "insee_departements": [
                        BooleanColumnDataType(name="is_france_metropolitaine")
                    ],
                },
            )
            catalog = load_entity_catalog(self.connection, registry)
            by_uri = {item["entity_uri"]: item for item in catalog.rows}
            create_candidate_table(self.connection, "custom_candidates")
            insert_candidates(
                self.connection,
                [
                    known_candidate(by_uri["uri/c2"], RIGHT, "known/c2"),
                    known_candidate(by_uri["uri/c3"], LEFT, "known/c3"),
                    known_candidate(by_uri["uri/c5"], LEFT, "known/c5"),
                    known_candidate(
                        by_uri["uri/dep"],
                        RIGHT,
                        "fuzzy/dep",
                        match_method="ohm_name_fuzzy",
                    ),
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
            dep_key = "insee_departements|uri/dep"
            dep_inc_key = "insee_departements|uri/dep-inc"
            # The complete membership resolves; the fuzzy alternative stays
            # a non-selected candidate of the accepted union.
            self.assertIn(dep_key, result.computation.resolved)
            derived = self.connection.execute(
                "SELECT match_method, ST_Area(geometry), approximation, status"
                " FROM contour_candidates WHERE source=? AND entity_key=?",
                [DERIVED_SOURCE, dep_key],
            ).fetchone()
            assert derived is not None
            self.assertEqual(derived[0], DEPARTMENT_COMMUNE_UNION_METHOD)
            self.assertEqual(derived[1], 2.0)
            self.assertTrue(derived[2])
            self.assertEqual(derived[3], "proposed")
            fuzzy_id = next(
                item["candidate_id"]
                for item in result.computation.assignments
                if item["entity_key"] == dep_key
                and item["decision"] == "needs_review"
            )
            fuzzy_row = next(
                item
                for item in self.connection.execute(
                    "SELECT match_method FROM contour_candidates WHERE candidate_id=?",
                    [fuzzy_id],
                ).fetchall()
            )
            self.assertEqual(fuzzy_row[0], "ohm_name_fuzzy")
            # The department with a dead-end member stays review evidence:
            # the partial union is incomplete, never accepted.
            self.assertNotIn(dep_inc_key, result.computation.resolved)
            incomplete = self.connection.execute(
                "SELECT status, review_reason FROM contour_candidates"
                " WHERE source=? AND entity_key=?",
                [DERIVED_SOURCE, dep_inc_key],
            ).fetchone()
            assert incomplete is not None
            self.assertEqual(incomplete[0], "incomplete")
            incomplete_reason = incomplete[1]
            assert isinstance(incomplete_reason, str)
            self.assertIn(RULE_DEPARTMENT_COMMUNE_UNION, incomplete_reason)
            self.assertTrue(
                any(item["entity_key"] == dep_inc_key for item in result.computation.review_queue)
            )
            self.assertFalse(
                any(item["entity_key"] == dep_key for item in result.computation.review_queue)
            )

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
            self.assertFalse(
                any(item["entity_uri"] == "uri/dep" for item in review)
            )
            self.assertTrue(
                any(item["entity_uri"] == "uri/dep-inc" for item in review)
            )
            department_state = self.connection.execute(
                f"SELECT uri, geometry IS NOT NULL, geometry_source, review_status"
                f" FROM read_parquet('{final['insee_departements']}') ORDER BY uri"
            ).fetchall()
            self.assertEqual(
                department_state,
                [
                    ("uri/dep", True, "cog_deduction", "validated"),
                    ("uri/dep-inc", False, None, "needs_review"),
                ],
            )


if __name__ == "__main__":
    unittest.main()
