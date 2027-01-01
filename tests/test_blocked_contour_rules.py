"""Rules releasing computed contours that used to wait for a human review."""

import unittest
from pathlib import Path
from typing import Any

import duckdb

from rnipp_geo_data_collector.contours.deduction import (
    apply_historical_deductions,
    completed_event_uris,
    plan_historical_deductions,
    plan_reinstated_communes,
)
from rnipp_geo_data_collector.contours.entities import (
    EntityCatalog,
    create_entity_table,
)
from rnipp_geo_data_collector.contours.resolution import (
    compute_assignments,
    load_candidate_info,
)
from rnipp_geo_data_collector.contours.store import (
    canonicalize_candidate_table,
    create_candidate_table,
    insert_candidates,
)
from rnipp_geo_data_collector.processings.french_commune_candidates import (
    build_french_commune_candidates,
)
from tests import test_french_commune_candidates as french
from tests.test_deductions import (
    FULL,
    LEFT,
    associated_candidate,
    known_candidate,
    row,
)


def _box(x0: float, x1: float) -> str:
    return f"POLYGON(({x0} 0,{x1} 0,{x1} 1,{x0} 1,{x0} 0))"


class _Base(unittest.TestCase):
    def setUp(self) -> None:
        self.connection = duckdb.connect()
        self.addCleanup(self.connection.close)
        try:
            self.connection.load_extension("spatial")
        except duckdb.Error as error:
            self.skipTest(f"DuckDB spatial extension unavailable: {error}")

    def _resolve(
        self, rows: list[dict[str, Any]], candidates: list[dict[str, Any]]
    ) -> dict[str, tuple[str, bool]]:
        """Run the deduction loop; return entity -> (method, approximation)."""

        self.catalog = EntityCatalog(rows=tuple(rows), metadata={})
        create_entity_table(self.connection, self.catalog)
        create_candidate_table(self.connection)
        insert_candidates(self.connection, candidates)
        attempted: set[str] = set()
        while True:
            canonicalize_candidate_table(self.connection)
            info = load_candidate_info(self.connection)
            self.computation = compute_assignments(self.catalog, info)
            specs = plan_historical_deductions(
                self.catalog, info, self.computation.resolved, attempted=attempted
            )
            if not specs:
                specs = plan_reinstated_communes(
                    self.catalog, info, self.computation.resolved, attempted=attempted
                )
            if not specs:
                break
            attempted.update(spec.spec_id for spec in specs)
            apply_historical_deductions(self.connection, specs)
        by_id = {item["candidate_id"]: item for item in info}
        return {
            key: (by_id[value]["match_method"], by_id[value]["approximation"])
            for key, value in self.computation.resolved.items()
        }


class CommuneRuleTests(_Base):
    def test_sliver_keeps_the_surveyed_contours(self) -> None:
        rows = [
            row("a", "1", "1943-01-01", "2016-01-01", end_event="e"),
            row("b", "2", "1943-01-01", "2016-01-01", end_event="e"),
            row("new", "1", "2016-01-01", start_event="e"),
        ]
        for right, accepted in ((1.99, True), (1.9, False)):
            with self.subTest(right=right):
                found = self._resolve(
                    rows,
                    [
                        known_candidate(rows[2], FULL, "new"),
                        associated_candidate(rows[0], LEFT, "a"),
                        associated_candidate(rows[1], _box(1, right), "b"),
                    ],
                )
                self.assertEqual("a" in found and "b" in found, accepted)
                if accepted:
                    self.assertEqual(
                        found["a"], ("cog_associated_predecessor", False)
                    )

    def _department_change(self, label: str) -> dict[str, tuple[str, bool]]:
        rows = [
            row("old", "38119", "1943-01-01", "1971-04-01", end_event="e", label=label),
            row("new", "69299", "1971-04-01", start_event="e", label="Colombier"),
            row("d1", "38", "1943-01-01", "1971-04-01", end_event="e",
                entity_type="departements"),
            row("d2", "38", "1971-04-01", start_event="e", entity_type="departements"),
        ]
        return self._resolve(rows, [known_candidate(rows[1], LEFT, "new")])

    def test_department_change_keeps_the_commune_contour(self) -> None:
        found = self._department_change("Colombier")
        self.assertEqual(found["old"], ("cog_continuity", False))
        # The departments of the event are not deduced from each other, and
        # their pending proposals must stay in the review queue.
        self.assertNotIn("d1", found)
        self.assertEqual(
            completed_event_uris(self.catalog, self.computation.resolved), set()
        )
        self.assertNotIn("old", self._department_change("Autre"))

    def test_territory_exchange_is_an_approximate_copy(self) -> None:
        def rows(last: str) -> list[dict[str, Any]]:
            return [
                row("dole-1", "39198", "1943-01-01", "2018-03-30", end_event="e", label="Dole"),
                row("brevans-1", "39078", "1943-01-01", "2018-03-30", end_event="e", label="Brevans"),
                row("dole-2", "39198", "2018-03-30", start_event="e", label="Dole"),
                row("brevans-2", "39078", "2018-03-30", start_event="e", label=last),
            ]

        for last, expected in (("Brevans", True), ("Commune nouvelle", False)):
            with self.subTest(last):
                items = rows(last)
                found = self._resolve(
                    items,
                    [
                        known_candidate(items[2], LEFT, "dole"),
                        known_candidate(items[3], _box(1, 2), "brevans"),
                    ],
                )
                self.assertEqual("dole-1" in found, expected)
                if expected:
                    self.assertEqual(
                        found["dole-1"], ("cog_territory_exchange", True)
                    )
                    area = self.connection.execute(
                        "SELECT ST_XMin(geometry) FROM contour_candidates "
                        "WHERE entity_key = 'brevans-1'"
                    ).fetchall()
                    self.assertEqual(area, [(1.0,)])

    def _reinstated(
        self, label: str, *, code: str = "47033", division: str = "split"
    ) -> dict[str, tuple[str, bool]]:
        rows = [
            row("boudy", "47033", "1943-01-01", "1968-02-15", end_event="name", label="Boudy"),
            row("old", "47033", "1968-02-15", "1972-08-04", start_event="name",
                end_event="merge", label="Pretz"),
            row("cancon-1", "47048", "1943-01-01", "1972-08-04", end_event="merge", label="Cancon"),
            row("lestapel-1", "47259", "1943-01-01", "1972-08-04", end_event="merge", label="Lestapel"),
            row("merged", "47048", "1972-08-04", "1979-04-16", start_event="merge",
                end_event="split", label="Cancon"),
            row("cancon-2", "47048", "1979-04-16", start_event="split", label="Cancon"),
            row("lestapel-2", "47259", "1979-04-16", start_event="split", label="Autre nom"),
            row("new", code, "1979-04-16", start_event=division, label=label),
        ]
        return self._resolve(
            rows,
            [
                known_candidate(rows[5], LEFT, "cancon"),
                known_candidate(rows[6], _box(2, 3), "lestapel"),
                known_candidate(rows[7], _box(1, 2), "new"),
            ],
        )

    def test_reinstated_commune_takes_back_its_contour(self) -> None:
        for label in ("Pretz", "PRETZ", "Pretz-en-Argonne"):
            with self.subTest(label):
                found = self._reinstated(label)
                self.assertEqual(found["old"], ("cog_reinstated_commune", True))
                # The renaming carries the contour further back in time.
                self.assertEqual(found["boudy"], ("cog_continuity", True))
                bounds = self.connection.execute(
                    "SELECT ST_XMin(geometry), ST_XMax(geometry) "
                    "FROM contour_candidates WHERE entity_key = 'boudy'"
                ).fetchall()
                self.assertEqual(bounds, [(1.0, 2.0)])

    def test_reinstated_commune_needs_the_same_identity(self) -> None:
        for case, options in {
            "second commune": {"label": "Pretz-Lamarche"},
            "other name": {"label": "Brignancourt"},
            "other code": {"label": "Pretz", "code": "47034"},
            "unrelated event": {"label": "Pretz", "division": "elsewhere"},
        }.items():
            with self.subTest(case):
                found = self._reinstated(**options)
                self.assertNotIn("old", found)
                self.assertNotIn("boudy", found)

    def test_territory_exchange_across_a_department_boundary(self) -> None:
        for last, expected in (("Mouais", True), ("Commune nouvelle", False)):
            with self.subTest(last):
                items = [
                    row("fougeray-1", "35124", "1943-01-01", "2019-01-01", end_event="e", label="Grand-Fougeray"),
                    row("mouais-1", "44105", "1943-01-01", "2019-01-01", end_event="e", label="Mouais"),
                    row("fougeray-2", "35124", "2019-01-01", start_event="e", label="Grand-Fougeray"),
                    row("mouais-2", "44105", "2019-01-01", start_event="e", label=last),
                    row("d1", "35", "1943-01-01", "2019-01-01", end_event="e",
                        entity_type="departements"),
                    row("d2", "35", "2019-01-01", start_event="e", entity_type="departements"),
                ]
                found = self._resolve(
                    items,
                    [
                        known_candidate(items[2], LEFT, "fougeray"),
                        known_candidate(items[3], _box(1, 2), "mouais"),
                    ],
                )
                exchange = ("cog_territory_exchange", True)
                self.assertEqual(found.get("fougeray-1") == exchange, expected)
                self.assertEqual(found.get("mouais-1") == exchange, expected)
                self.assertNotIn("d1", found)
                # The departments' own proposals stay in the review queue.
                self.assertEqual(
                    completed_event_uris(self.catalog, self.computation.resolved),
                    set(),
                )


class IndependentAgreementTests(_Base):
    def _accepted(
        self, drawings: list[tuple[str, str | None, str | None]], status: str = "proposed"
    ) -> bool:
        entity = row("iran", "99204", "1943-01-01", "1979-04-01", entity_type="pays")
        candidates = [
            known_candidate(
                entity, FULL, "cshapes", match_method="partition_validated", status=status
            )
        ]
        for index, (wkt, start, end) in enumerate(drawings):
            source = {**entity, "start_date": start, "end_date": end or "2999-01-01"}
            item = known_candidate(source, wkt, f"ohm{index}", match_method="ohm_name_fuzzy")
            item["source_end_date"] = end
            candidates.append(item)
        found = self._resolve([entity], candidates)
        return found == {"iran": ("partition_validated", False)}

    def test_partition_confirmed_over_its_whole_period(self) -> None:
        near = _box(0, 1.98)
        other = _box(0, 1.5)
        self.assertTrue(self._accepted([(near, "1828-02-22", None)]))
        # A drawing of another period neither confirms nor contradicts.
        self.assertTrue(
            self._accepted([(near, "1828-02-22", None), (other, "1813-01-01", "1828-02-22")])
        )
        self.assertFalse(
            self._accepted([(near, "1813-01-01", "1950-01-01"), (other, "1900-01-01", None)])
        )
        self.assertFalse(self._accepted([(near, None, "1990-01-01")]))
        self.assertFalse(
            self._accepted([(near, "1828-02-22", None), (other, "1900-01-01", None)])
        )
        # A reservation noted in the source partition still needs a human.
        self.assertFalse(
            self._accepted([(near, "1828-02-22", None)], status="needs_review")
        )


class TwoStageMergerTests(unittest.TestCase):
    """Seat S absorbed X in 1974; S and B merged in 2016 (Lys-Haut-Layon)."""

    setUp = french.FrenchCommuneCandidateTests.setUp
    tearDown = french.FrenchCommuneCandidateTests.tearDown
    _registry = french.FrenchCommuneCandidateTests._registry
    connection: duckdb.DuckDBPyConnection
    root: Path

    def _evidence(self, absorbed_right: float) -> dict[str, float]:
        rows = [
            french.cog_row("uri/s1", "S", "Seat", "1943-01-01", "1974-01-01", "event/1974"),
            french.cog_row("uri/x", "X", "Absorbed", "1943-01-01", "1974-01-01", "event/1974"),
            french.cog_row("uri/b", "B", "Other", "1943-01-01", "2016-01-01", "event/2016"),
            french.cog_row("uri/s2", "S", "Seat", "1974-01-01", "2016-01-01", "event/2016"),
            french.cog_row("uri/new", "N", "New", "2016-01-01", None, "event/2016"),
        ]
        rows[3]["start_event_uri"] = "event/1974"
        registry = self._registry(
            rows,
            [{"cleabs": "NEW", "code": "N", "label": "New", "wkt": _box(0, 4)}],
            [
                {"cleabs": key, "code": code, "label": label, "parent": "N", "wkt": wkt}
                for key, code, label, wkt in (
                    ("AS", "S", "Seat", _box(0, 1)),
                    ("AX", "X", "Absorbed", _box(1, absorbed_right)),
                    ("AB", "B", "Other", _box(3, 4)),
                )
            ],
        )
        output = build_french_commune_candidates(
            self.connection, registry, self.root / "09_processing"
        )
        path = str(output).replace("'", "''")
        return dict(
            self.connection.execute(
                f"SELECT entity_uri, round(ST_Area(geometry), 6) "
                f"FROM read_parquet('{path}')"
            ).fetchall()
        )

    def test_absorbed_communes_complete_the_seat(self) -> None:
        self.assertEqual(self._evidence(3), {"uri/s2": 3.0, "uri/b": 1.0})

    def test_unexplained_gap_changes_nothing(self) -> None:
        self.assertEqual(self._evidence(2), {"uri/s2": 1.0, "uri/b": 1.0})


if __name__ == "__main__":
    unittest.main()
