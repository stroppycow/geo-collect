"""Department unions in the annotation application: light and actionable."""

import json
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Any

from rnipp_geo_data_collector.annotation.data import summarise_derivation
from rnipp_geo_data_collector.annotation.server import AnnotationApplication
from tests import test_annotation


def _item(key: str, label: str, candidate: dict[str, Any] | None) -> dict[str, Any]:
    registry, uri = key.split("|")
    return {
        "item_id": f"item-{label}",
        "entity_key": key,
        "entity_uri": uri,
        "cog_row_hash": f"row-{label}",
        "candidate_id": f"candidate-{label}" if candidate else "",
        "candidate_hash": f"hash-{label}" if candidate else "",
        "stale_binding": False,
        "conflicting_hashes": [],
        "reasons": [],
        "proposals": [],
        "alertes": [],
        "can_accept": False,
        "entity": {"label": label, "insee_code": label, "entity_type": registry},
        "candidate": candidate,
    }


class UnionSummaryTests(unittest.TestCase):
    def test_large_derivation_becomes_a_short_summary(self) -> None:
        text = json.dumps(
            {
                "rule": "department_commune_union",
                "member_count": 720,
                "incomplete_members": ["insee_communes|orsay"],
                "sources": [{"candidate_id": "x" * 64}] * 712,
            }
        )
        summary = summarise_derivation(text)
        self.assertEqual(summary["derivation"], "department_commune_union")
        self.assertIsNone(summary["derivation_detail"])
        self.assertEqual(
            summary["composition"],
            {
                "source_count": 712,
                "member_count": 720,
                "incomplete_members": ["insee_communes|orsay"],
            },
        )
        self.assertLess(len(json.dumps(summary)), 400)

    def test_plain_short_and_broken_derivations(self) -> None:
        self.assertEqual(summarise_derivation("exact")["derivation"], "exact")
        self.assertIsNone(summarise_derivation(None)["derivation"])
        short = '{"rule": "fusion_union", "sources": []}'
        self.assertEqual(summarise_derivation(short)["derivation_detail"], short)
        self.assertEqual(len(summarise_derivation("{" * 9000)["derivation"]), 200)

    def test_blocking_communes_follow_their_successors(self) -> None:
        orsay, later, lost = (f"insee_communes|{k}" for k in ("orsay", "orsay68", "lost"))
        department = _item(
            "insee_departements|78",
            "78",
            {
                "source": "cog_deduction",
                "composition": {
                    "source_count": 1,
                    "member_count": 3,
                    "incomplete_members": [orsay, lost],
                },
            },
        )
        data = {
            "items": [
                department,
                _item(orsay, "orsay", None),
                _item(later, "orsay68", {"source": "cog_graph"}),
            ],
            "graph": {
                "nodes": {
                    key: {"label": key.split("|")[1], "insee_code": "1"}
                    for key in (orsay, later, lost)
                },
                # A department change is ambiguous in the graph, yet it links
                # the two rows of the same commune.
                "edges": [{"source": orsay, "target": later, "qualified": False}],
            },
        }
        with TemporaryDirectory() as folder:
            application = AnnotationApplication(
                data, review_file=Path(folder) / "review.json", reviewer="alice"
            )
            case_id = application._review_case_by_entity["insee_departements|78"]
            payload = application.case(case_id)["case"]
            blocking = payload["proposals"][0]["candidate"]["composition"]["blocking"]
        self.assertEqual(
            [(entry["label"], entry["status"]) for entry in blocking],
            [("lost", None), ("orsay68", "undecided")],
        )
        self.assertIsNone(blocking[0]["case_id"])
        self.assertEqual(
            blocking[1]["case_id"], application._review_case_by_entity[later]
        )


class BlockedAcceptanceTests(unittest.TestCase):
    def _blocked(self, successor: dict[str, Any] | None) -> dict[str, Any]:
        boudy, later = "insee_communes|boudy", "insee_communes|boudy68"
        item = _item(
            boudy,
            "boudy",
            {
                "source": "cog_graph",
                "status": "incomplete",
                "geometry_present": True,
                "geometry_valid": True,
            },
        )
        data = {
            "items": [item, *([successor] if successor else [])],
            "graph": {
                "nodes": {key: {"label": key.split("|")[1]} for key in (boudy, later)},
                "edges": [{"source": boudy, "target": later, "qualified": True}],
            },
        }
        with TemporaryDirectory() as folder:
            application = AnnotationApplication(
                data, review_file=Path(folder) / "review.json", reviewer="alice"
            )
            case_id = application._review_case_by_entity[boudy]
            return application.case(case_id)["case"]["proposals"][0]["blocked"]

    def test_missing_successor_is_named(self) -> None:
        key = "insee_communes|boudy68"
        for successor, linked in (
            (_item(key, "boudy68", None), False),
            (_item(key, "boudy68", {"source": "cog_graph"}), True),
        ):
            with self.subTest(linked=linked):
                blocked = self._blocked(successor)
                self.assertEqual(blocked["reason"], "incomplete")
                entry = blocked["entities"][0]
                self.assertEqual(entry["label"], "boudy68")
                self.assertEqual(bool(entry["case_id"]), linked)
        self.assertEqual(self._blocked(None)["entities"], [])


class SharedConnectionTests(unittest.TestCase):
    """Geometry requests share one connection, closed with the application."""

    def setUp(self) -> None:
        fixture = test_annotation.AnnotationDataTests()
        fixture.setUp()
        self.addCleanup(fixture.tearDown)
        self.root, self.connection = fixture.root, fixture.connection

    def test_connection_is_reused_then_closed(self) -> None:
        data = test_annotation.prepare_annotation_data(
            self.root, connection=self.connection, load_geometries=False
        )
        application = AnnotationApplication(
            data, review_file=self.root / "review.json", reviewer="alice"
        )
        first = next(item for item in data["items"] if item["candidate_id"])
        self.assertEqual(
            application.geometry(first["item_id"])["geometry"]["type"], "Polygon"
        )
        shared = application._connection
        application.entity_geometries("insee_communes|uri/b")
        self.assertIs(application._connection, shared)
        application.close()
        self.assertIsNone(application._connection)


if __name__ == "__main__":
    unittest.main()
