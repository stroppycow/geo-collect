import unittest
from typing import Any

import duckdb

from rnipp_geo_data_collector.contours.deduction import plan_historical_deductions
from rnipp_geo_data_collector.contours.entities import EntityCatalog
from rnipp_geo_data_collector.contours.spatial_quality import spatial_quality_issues
from tests.test_deductions import known_candidate, row

SERBIA = "POLYGON((0 0,1 0,1 1,0 1,0 0))"
YUGOSLAVIA = "POLYGON((0 0,3 0,3 1,0 1,0 0))"


def _history() -> list[dict[str, Any]]:
    return [
        row("serbia-1943", "99121", "1943-01-01", "1945-11-29", end_event="e/1",
            entity_type="pays", label="Serbie"),
        row("yugoslavia", "99121", "1945-11-29", "1991-06-25", start_event="e/1",
            entity_type="pays", label="Yougoslavie"),
        row("serbia", "99121", "2007-02-08", entity_type="pays", label="Serbie"),
    ]


class ForeignContourGuardTests(unittest.TestCase):
    def _targets(self, rows: list[dict[str, Any]], wkts: dict[str, str]) -> list[str]:
        candidates = [
            known_candidate(item, wkts[item["entity_key"]], item["entity_key"])
            for item in rows
            if item["entity_key"] in wkts
        ]
        resolved = {item["entity_key"]: item["candidate_id"] for item in candidates}
        specs = plan_historical_deductions(
            EntityCatalog(rows=tuple(rows), metadata={}), candidates, resolved
        )
        return [spec.target_key for spec in specs]

    def test_namesake_contour_refuses_the_successor_copy(self) -> None:
        rows = _history()
        self.assertEqual(
            self._targets(rows, {"yugoslavia": YUGOSLAVIA, "serbia": SERBIA}), []
        )
        # Without contradicting evidence, a plain renaming is still deduced.
        self.assertEqual(
            self._targets(rows[:2], {"yugoslavia": YUGOSLAVIA}), ["serbia-1943"]
        )

    def test_overlaps_and_area_jumps_are_reported(self) -> None:
        connection = duckdb.connect()
        self.addCleanup(connection.close)
        try:
            connection.load_extension("spatial")
        except duckdb.Error as error:
            self.skipTest(f"DuckDB spatial extension unavailable: {error}")
        rows = [
            *_history(),
            row("neighbour", "99999", "1950-01-01", entity_type="territoire",
                label="Voisin"),
        ]
        wkts = {
            "serbia-1943": YUGOSLAVIA,
            "yugoslavia": YUGOSLAVIA,
            "serbia": SERBIA,
            "neighbour": "POLYGON((2 0,4 0,4 1,2 1,2 0))",
        }
        connection.execute(
            "CREATE TABLE contour_candidates (candidate_id VARCHAR, geometry GEOMETRY)"
        )
        connection.executemany(
            "INSERT INTO contour_candidates VALUES (?, ST_GeomFromText(?))",
            list(wkts.items()),
        )
        issues = spatial_quality_issues(
            connection, EntityCatalog(rows=tuple(rows), metadata={}), {key: key for key in wkts}
        )
        self.assertEqual(
            [(item["code"], item["entity_uri"]) for item in issues],
            [("contour_overlap", "uri/neighbour"), ("contour_area_jump", "uri/serbia")],
        )
        self.assertIn("50%", issues[0]["message"])


if __name__ == "__main__":
    unittest.main()
