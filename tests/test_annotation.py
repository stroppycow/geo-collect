from __future__ import annotations

import csv
import gzip
import json
import tempfile
import threading
import unittest
import urllib.error
import urllib.request
from pathlib import Path
from typing import Any
from urllib.parse import quote

import duckdb
from typer.testing import CliRunner

from rnipp_geo_data_collector.annotation.data import (
    CANDIDATE_COLUMNS,
    _build_items,
    case_identity,
    load_candidate_details,
    prepare_annotation_data,
)
from rnipp_geo_data_collector.annotation.graph import (
    _component_index,
    _edge_payload,
    build_component_payload,
)
from rnipp_geo_data_collector.annotation.server import (
    AnnotationApplication,
    create_annotation_server,
)
from rnipp_geo_data_collector.annotation.sidecar import (
    apply_decision,
    apply_decisions,
    empty_payload,
    read_payload,
    update_sidecar,
    update_sidecar_decisions,
)
from rnipp_geo_data_collector.cli import app
from rnipp_geo_data_collector.contours.history import EventEdge
from rnipp_geo_data_collector.contours.model import (
    DEFAULT_RULES_VERSION,
    load_review_decisions,
)

POLYGON_WKT = "POLYGON((2 48, 2.01 48, 2.01 48.01, 2 48.01, 2 48))"


def sql_literal(value: Any) -> str:
    if value is None:
        return "NULL"
    if isinstance(value, bool):
        return "TRUE" if value else "FALSE"
    if isinstance(value, (int, float)):
        return str(value)
    return "'" + str(value).replace("'", "''") + "'"


def review_item(**overrides: Any) -> dict[str, Any]:
    item: dict[str, Any] = {
        "item_id": "item-a",
        "entity_key": "insee_communes|uri/a",
        "entity_uri": "uri/a",
        "cog_row_hash": "row-hash-a",
        "candidate_id": "candidate-a",
        "candidate_hash": "candidate-hash-a",
        "can_accept": True,
        "candidate": {
            "candidate_id": "candidate-a",
            "geometry": {"type": "Point", "coordinates": [2, 48]},
        },
        "alertes": [],
    }
    item.update(overrides)
    return item


def decision_record(**overrides: Any) -> dict[str, Any]:
    record: dict[str, Any] = {
        "entity_uri": "uri/a",
        "cog_row_hash": "row-hash-a",
        "candidate_id": "candidate-a",
        "candidate_hash": "candidate-hash-a",
        "rules_version": DEFAULT_RULES_VERSION,
        "decision": "reject",
        "note": "ancienne décision",
        "reviewer": "test",
        "decided_at": "2025-01-01T00:00:00Z",
    }
    record.update(overrides)
    return record


class SidecarTests(unittest.TestCase):
    def test_accept_reject_clear_and_exact_binding(self) -> None:
        item = review_item()
        payload = apply_decision(
            empty_payload(), item, decision="validee", note="contour vérifié", reviewer="alice"
        )
        self.assertEqual(len(payload["decisions"]), 1)
        record = payload["decisions"][0]
        self.assertEqual(record["decision"], "accept")
        self.assertEqual(record["note"], "contour vérifié")
        self.assertEqual(record["reviewer"], "alice")
        for field in ("entity_uri", "cog_row_hash", "candidate_id", "candidate_hash", "rules_version"):
            self.assertIn(field, record)

        rejected = apply_decision(payload, item, decision="rejetee", note="source anachronique")
        self.assertEqual(len(rejected["decisions"]), 1)
        self.assertEqual(rejected["decisions"][0]["decision"], "reject")
        cleared = apply_decision(rejected, item, decision=None)
        self.assertEqual(cleared["decisions"], [])

        other = decision_record(rules_version="another-rules", candidate_id="other")
        mixed = apply_decision(
            {"schema_version": 1, "rules_version": "another-rules", "decisions": [other]},
            item,
            decision="accept",
        )
        self.assertIn(other, mixed["decisions"])
        self.assertEqual(mixed["rules_version"], DEFAULT_RULES_VERSION)
        self.assertEqual(len(mixed["decisions"]), 2)

    def test_atomic_write_and_legacy_rejection(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            path = root / "nested" / "contour_review.json"
            update_sidecar(path, review_item(), decision="accept", reviewer="alice")
            self.assertTrue(path.is_file())
            self.assertEqual(list(path.parent.glob(".*.tmp")), [])
            self.assertEqual(read_payload(path)["decisions"][0]["decision"], "accept")
            pipeline_decisions = load_review_decisions(path)
            self.assertEqual(len(pipeline_decisions), 1)
            self.assertEqual(pipeline_decisions[0]["decision"], "accept")

            legacy = root / "legacy.json"
            legacy.write_text(json.dumps({"entites": {}, "final": {}}), encoding="utf-8")
            with self.assertRaisesRegex(ValueError, "legacy"):
                read_payload(legacy)

    def test_candidate_less_proposal_cannot_be_decided(self) -> None:
        with self.assertRaisesRegex(ValueError, "candidat arbitrable"):
            apply_decision(
                empty_payload(),
                review_item(candidate_id="", candidate_hash=""),
                decision="reject",
            )

    def test_batch_decisions_keep_full_bindings_and_fail_atomically(self) -> None:
        first = review_item()
        second = review_item(
            item_id="item-b",
            candidate_id="candidate-b",
            candidate_hash="candidate-hash-b",
        )
        payload = apply_decisions(
            empty_payload(),
            [(first, "accept", "ok"), (second, "reject", "à revoir")],
            reviewer="alice",
        )
        self.assertEqual(len(payload["decisions"]), 2)
        bindings = {
            (record["candidate_id"], record["decision"]) for record in payload["decisions"]
        }
        self.assertEqual(bindings, {("candidate-a", "accept"), ("candidate-b", "reject")})
        for record in payload["decisions"]:
            for field in ("entity_uri", "cog_row_hash", "candidate_id", "candidate_hash", "rules_version"):
                self.assertIn(field, record)

        with tempfile.TemporaryDirectory() as temporary:
            path = Path(temporary) / "review.json"
            update_sidecar_decisions(
                path,
                [(first, "accept", "ok"), (second, "reject", "à revoir")],
                reviewer="alice",
            )
            written = read_payload(path)
            self.assertEqual(len(written["decisions"]), 2)
            self.assertEqual(list(path.parent.glob(".*.tmp")), [])

            # A failing update raises before anything is written.
            other = Path(temporary) / "other.json"
            update_sidecar_decisions(other, [(first, "accept", "")], reviewer="alice")
            with self.assertRaises(ValueError):
                update_sidecar_decisions(
                    other,
                    [
                        (second, "reject", ""),
                        (review_item(item_id="broken", candidate_id="", candidate_hash=""), "reject", ""),
                    ],
                )
            self.assertEqual(len(read_payload(other)["decisions"]), 1)

    def test_stale_binding_blocks_new_decisions_but_allows_clear(self) -> None:
        item = review_item(stale_binding=True)
        with self.assertRaisesRegex(ValueError, "obsolète"):
            apply_decision(empty_payload(), item, decision="reject")
        cleared = apply_decision(empty_payload(), item, decision=None)
        self.assertEqual(cleared["decisions"], [])

    def test_invalid_human_acceptance_is_blocked(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            path = Path(temporary) / "review.json"
            application = AnnotationApplication(
                {"items": [review_item(can_accept=False)], "counts": {}},
                review_file=path,
                reviewer="alice",
            )
            with self.assertRaisesRegex(ValueError, "Acceptation impossible"):
                application.decide("item-a", decision="accept")
            self.assertFalse(path.exists())


class AnnotationHTTPTests(unittest.TestCase):
    def setUp(self) -> None:
        self.temporary = tempfile.TemporaryDirectory()
        self.root = Path(self.temporary.name)
        self.sidecar = self.root / "contour_review.json"
        items = [
            review_item(),
            review_item(item_id="blocked", candidate_id="candidate-b", candidate_hash="hash-b", can_accept=False),
            review_item(item_id="item-c", candidate_id="candidate-c", candidate_hash="hash-c"),
        ]
        self.server = create_annotation_server(
            {"items": items, "counts": {"items": 3}},
            review_file=self.sidecar,
            host="127.0.0.1",
            port=0,
            reviewer="alice",
        )
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        self.thread.start()
        self.base = f"http://127.0.0.1:{self.server.server_address[1]}"

    def tearDown(self) -> None:
        self.server.shutdown()
        self.server.server_close()
        self.thread.join(timeout=5)
        self.temporary.cleanup()

    def get(self, path: str) -> tuple[int, bytes, str]:
        with urllib.request.urlopen(self.base + path, timeout=5) as response:
            return response.status, response.read(), response.headers.get("Content-Type", "")

    def post(self, path: str, payload: dict[str, Any]) -> tuple[int, dict[str, Any]]:
        request = urllib.request.Request(
            self.base + path,
            data=json.dumps(payload).encode(),
            headers={"Content-Type": "application/json"},
            method="POST",
        )
        try:
            with urllib.request.urlopen(request, timeout=5) as response:
                return response.status, json.loads(response.read())
        except urllib.error.HTTPError as error:
            body = error.read()
            error.close()
            return error.code, json.loads(body)

    def test_get_post_and_proxy_routes(self) -> None:
        status, body, content_type = self.get("/")
        self.assertEqual(status, 200)
        self.assertIn("text/html", content_type)
        self.assertIn("Arbitrage d’un cas de contour COG".encode(), body)
        self.assertEqual(self.get("/static/app.js")[0], 200)
        self.assertEqual(self.get("/static/graph-layout.js")[0], 200)
        self.assertTrue(self.get("/ping")[1].startswith(b"pong"))
        self.assertEqual(self.get("/proxy/5004/api/entities")[0], 200)
        status, body, _ = self.get("/api/categories")
        self.assertEqual(status, 200)
        self.assertIn("categories", json.loads(body))
        status, body, _ = self.get("/api/case/next?category=autres")
        self.assertEqual(status, 200)
        self.assertEqual(json.loads(body)["filters"]["category"], "autres")
        request = urllib.request.Request(
            self.base + "/api/entities", headers={"Accept-Encoding": "gzip"}
        )
        with urllib.request.urlopen(request, timeout=5) as response:
            self.assertEqual(response.headers.get("Content-Encoding"), "gzip")
            compressed_payload = json.loads(gzip.decompress(response.read()))
        self.assertEqual(len(compressed_payload["items"]), 3)

        status, payload = self.post("/api/decision", {"item_id": "item-a", "decision": "accept", "note": "ok"})
        self.assertEqual(status, 200)
        self.assertEqual(payload["decision"], "accept")
        _, body, _ = self.get("/api/entities")
        entities = json.loads(body)["items"]
        self.assertEqual(entities[0]["decision"], "accept")
        self.assertEqual(entities[0]["note"], "ok")
        self.assertNotIn("geometry", entities[0]["candidate"])
        _, geometry_body, _ = self.get("/api/geometry/item-a")
        self.assertEqual(json.loads(geometry_body)["geometry"]["type"], "Point")

        status, payload = self.post("/api/decision", {"item_id": "item-a", "decision": "reject", "note": "à revoir"})
        self.assertEqual(status, 200)
        self.assertEqual(payload["decision"], "reject")
        status, payload = self.post("/api/decision", {"item_id": "item-a", "decision": None, "note": ""})
        self.assertEqual(status, 200)
        self.assertIsNone(payload["decision"])
        _, body, _ = self.get("/api/entities")
        self.assertIsNone(json.loads(body)["items"][0]["decision"])

        status, payload = self.post("/api/decision", {"item_id": "blocked", "decision": "accept"})
        self.assertEqual(status, 400)
        self.assertIn("Acceptation impossible", payload["error"])
        status, _ = self.post("/does-not-exist", {})
        self.assertEqual(status, 404)

    def test_case_grouping_bulk_decision_and_second_acceptance_block(self) -> None:
        case_id = case_identity("insee_communes|uri/a")
        status, body, _ = self.get(f"/api/case/{quote(case_id, safe='')}")
        self.assertEqual(status, 200)
        payload = json.loads(body)
        case = payload["case"]
        self.assertEqual(case["case_id"], case_id)
        self.assertEqual(case["status"], "undecided")
        self.assertEqual(case["proposal_count"], 3)
        self.assertEqual(
            [proposal["item_id"] for proposal in case["proposals"]],
            ["item-a", "blocked", "item-c"],
        )
        self.assertNotIn("item", payload)
        self.assertIn("previous_case_id", payload["navigation"])
        self.assertIn("next_case_id", payload["navigation"])

        # Bulk accept: item-a accepted, the other undecided arbitrable
        # proposals rejected with the same note, in one atomic write.
        status, payload = self.post(
            f"/api/cases/{quote(case_id, safe='')}/decision",
            {"item_id": "item-a", "decision": "accept", "note": "bulk", "reject_others": True},
        )
        self.assertEqual(status, 200)
        self.assertEqual(payload["rejected_others"], 2)
        self.assertEqual(payload["skipped"], [])

        _, body, _ = self.get(f"/api/case/{quote(case_id, safe='')}")
        case = json.loads(body)["case"]
        self.assertEqual(case["status"], "accept")
        self.assertEqual(case["accepted"], 1)
        self.assertEqual(case["rejected"], 2)
        decisions = {
            proposal["item_id"]: proposal["decision"] for proposal in case["proposals"]
        }
        self.assertEqual(
            decisions, {"item-a": "accept", "blocked": "reject", "item-c": "reject"}
        )

        # A second acceptance in the same case is blocked on both endpoints.
        status, payload = self.post("/api/decision", {"item_id": "item-c", "decision": "accept"})
        self.assertEqual(status, 400)
        self.assertIn("déjà acceptée", payload["error"])
        status, payload = self.post(
            f"/api/cases/{quote(case_id, safe='')}/decision",
            {"item_id": "item-c", "decision": "accept"},
        )
        self.assertEqual(status, 400)
        self.assertIn("déjà acceptée", payload["error"])

        # Every decision keeps its full sidecar binding.
        sidecar = json.loads(self.sidecar.read_text(encoding="utf-8"))
        self.assertEqual(len(sidecar["decisions"]), 3)
        for record in sidecar["decisions"]:
            for field in ("entity_uri", "cog_row_hash", "candidate_id", "candidate_hash", "rules_version"):
                self.assertIn(field, record)

        # Unknown case or foreign item: 404.
        status, _ = self.post("/api/cases/nope/decision", {"item_id": "item-a", "decision": "reject"})
        self.assertEqual(status, 404)
        status, _ = self.post(
            f"/api/cases/{quote(case_id, safe='')}/decision",
            {"item_id": "foreign-item", "decision": "reject"},
        )
        self.assertEqual(status, 404)


class CaseApplicationTests(unittest.TestCase):
    """Case grouping, aggregated statuses, navigation and bulk decisions."""

    def setUp(self) -> None:
        self.temporary = tempfile.TemporaryDirectory()
        self.sidecar = Path(self.temporary.name) / "review.json"
        self.items = [
            review_item(),
            review_item(
                item_id="item-b",
                candidate_id="candidate-b",
                candidate_hash="candidate-hash-b",
            ),
            review_item(
                item_id="item-c",
                candidate_id="",
                candidate_hash="",
                can_accept=False,
                proposals=[
                    {
                        "proposal_id": "proposal-c",
                        "operation": "replace",
                        "status": "needs_review",
                        "reason": "historical",
                    }
                ],
            ),
            review_item(
                item_id="item-d",
                entity_key="insee_communes|uri/d",
                entity_uri="uri/d",
                candidate_id="",
                candidate_hash="",
                can_accept=False,
            ),
        ]
        self.application = AnnotationApplication(
            {"items": self.items, "counts": {}},
            review_file=self.sidecar,
            reviewer="alice",
        )

    def tearDown(self) -> None:
        self.temporary.cleanup()

    def test_case_groups_all_proposals_of_one_entity(self) -> None:
        payload = self.application.case()
        case = payload["case"]
        self.assertEqual(case["entity_key"], "insee_communes|uri/a")
        self.assertEqual(
            [proposal["item_id"] for proposal in case["proposals"]],
            ["item-a", "item-b"],
        )
        self.assertEqual(case["proposal_count"], 2)
        self.assertEqual(case["non_arbitrable_count"], 1)
        self.assertEqual(case["status"], "undecided")
        # Candidate-less proposals stay as case context, not arbitrable cards.
        self.assertEqual(
            [proposal["proposal_id"] for proposal in case["historical_proposals"]],
            ["proposal-c"],
        )
        # Navigation is case-level; non-arbitrable cases are excluded by default.
        self.assertEqual(payload["navigation"]["total"], 1)
        self.assertEqual(payload["counts"]["cases"], 2)
        self.assertEqual(payload["counts"]["cases_arbitrable"], 1)
        self.assertEqual(payload["counts"]["cases_non_arbitrable"], 1)
        self.assertEqual(payload["counts"]["undecided_cases"], 1)

        included = self.application.case(include_non_arbitrable=True)
        self.assertEqual(included["navigation"]["total"], 2)

    def test_status_aggregation_and_second_acceptance_block(self) -> None:
        case_id = case_identity("insee_communes|uri/a")
        self.application.decide("item-a", decision="accept", note="ok")
        case = self.application.case(case_id)["case"]
        self.assertEqual(case["status"], "accept")
        self.assertEqual(case["accepted"], 1)
        self.assertEqual(case["undecided"], 1)

        with self.assertRaisesRegex(ValueError, "déjà acceptée"):
            self.application.decide("item-b", decision="accept")
        with self.assertRaisesRegex(ValueError, "déjà acceptée"):
            self.application.decide_case(case_id, "item-b", decision="accept")

        # Clearing the acceptance re-enables a new one on another proposal.
        self.application.decide("item-a", decision=None)
        self.application.decide("item-b", decision="accept")
        case = self.application.case(case_id)["case"]
        self.assertEqual(case["status"], "accept")
        self.assertEqual(case["accepted"], 1)

    def test_bulk_decision_keeps_existing_decisions(self) -> None:
        case_id = case_identity("insee_communes|uri/a")
        # An existing rejection must not be overwritten by the bulk action.
        self.application.decide("item-b", decision="reject", note="ancienne")
        result = self.application.decide_case(
            case_id, "item-a", decision="accept", note="validée", reject_others=True
        )
        self.assertEqual(result["rejected_others"], 0)
        self.assertEqual(result["skipped"], [])

        case = self.application.case(case_id)["case"]
        decisions = {proposal["item_id"]: proposal["decision"] for proposal in case["proposals"]}
        self.assertEqual(decisions, {"item-a": "accept", "item-b": "reject"})
        self.assertEqual(case["status"], "accept")
        notes = {
            proposal["item_id"]: proposal["note"]
            for proposal in self.application.case(case_id)["case"]["proposals"]
        }
        self.assertEqual(notes, {"item-a": "validée", "item-b": "ancienne"})

    def test_bulk_decision_rejects_undecided_siblings(self) -> None:
        case_id = case_identity("insee_communes|uri/a")
        result = self.application.decide_case(
            case_id, "item-a", decision="accept", note="validée", reject_others=True
        )
        self.assertEqual(result["rejected_others"], 1)
        case = self.application.case(case_id)["case"]
        decisions = {proposal["item_id"]: proposal["decision"] for proposal in case["proposals"]}
        self.assertEqual(decisions, {"item-a": "accept", "item-b": "reject"})
        self.assertEqual(case["status"], "accept")
        sidecar = json.loads(self.sidecar.read_text(encoding="utf-8"))
        self.assertEqual(len(sidecar["decisions"]), 2)
        for record in sidecar["decisions"]:
            self.assertEqual(record["note"], "validée")


class GraphComponentTests(unittest.TestCase):
    def test_qualified_component_excludes_ambiguous_edges_but_all_includes_them(self) -> None:
        rows = {
            "a": {"start_date": "2000-01-01"},
            "b": {"start_date": "2001-01-01"},
            "c": {"start_date": "2002-01-01"},
        }
        qualified = EventEdge("event-q", "a", "b", "continuity", True)
        ambiguous = EventEdge("event-a", "b", "c", "unknown", False)
        keys = ["a", "b", "c"]
        graph = {
            "nodes": {
                key: {
                    "id": key,
                    "label": key.upper(),
                    "start_date": rows[key]["start_date"],
                    "entity_type": "communes",
                }
                for key in keys
            },
            "edges": [
                _edge_payload(qualified, 0, rows),
                _edge_payload(ambiguous, 1, rows),
            ],
            "qualified": _component_index(keys, [qualified]),
            "all": _component_index(keys, [qualified, ambiguous]),
        }
        qualified_payload = build_component_payload(
            graph, mode="qualified", entity_key="a"
        )
        self.assertEqual([node["id"] for node in qualified_payload["nodes"]], ["a", "b"])
        self.assertEqual(len(qualified_payload["edges"]), 1)
        self.assertEqual(qualified_payload["ambiguous_edge_count"], 0)

        all_payload = build_component_payload(graph, mode="all", entity_key="a")
        self.assertEqual([node["id"] for node in all_payload["nodes"]], ["a", "b", "c"])
        self.assertEqual(len(all_payload["edges"]), 2)
        self.assertEqual(all_payload["ambiguous_edge_count"], 1)
        self.assertNotIn("geometry", all_payload["nodes"][0])
        self.assertEqual(
            all_payload["component_id"],
            build_component_payload(graph, mode="all", entity_key="a")["component_id"],
        )

    def test_edge_payload_exposes_department_change_without_mixed_edge(self) -> None:
        source = {
            "entity_type": "communes",
            "parent_uri": "http://id.insee.fr/geo/departement/44",
            "start_date": "1943-01-01",
        }
        target = {
            "entity_type": "communes",
            "parent_uri": "http://id.insee.fr/geo/departement/49",
            "start_date": "2015-12-31",
        }
        rows = {"source": source, "target": target}
        rows_by_uri = {
            "http://id.insee.fr/geo/departement/44": {"entity_type": "departements", "insee_code": "44"},
            "http://id.insee.fr/geo/departement/49": {"entity_type": "departements", "insee_code": "49"},
        }
        edge = EventEdge("event", "source", "target", "renaming", True)
        payload = _edge_payload(edge, 0, rows, rows_by_uri)
        self.assertEqual(payload["department_change"], "44 → 49")
        self.assertEqual(payload["source"], "source")
        self.assertEqual(payload["target"], "target")

        same_department = dict(target, parent_uri="http://id.insee.fr/geo/departement/44")
        self.assertIsNone(_edge_payload(edge, 0, dict(rows, target=same_department), rows_by_uri)["department_change"])

    def test_component_payload_is_bounded(self) -> None:
        edge = EventEdge("event", "a", "b", "continuity", True)
        rows = {"a": {"start_date": "2000-01-01"}, "b": {"start_date": "2001-01-01"}}
        graph = {
            "nodes": {
                key: {"id": key, "label": key, "start_date": rows[key]["start_date"], "entity_type": "communes"}
                for key in rows
            },
            "edges": [_edge_payload(edge, 0, rows)],
            "qualified": _component_index(list(rows), [edge]),
            "all": _component_index(list(rows), [edge]),
        }
        payload = build_component_payload(
            graph, mode="qualified", entity_key="a", max_nodes=1, max_edges=1
        )
        self.assertTrue(payload["truncated"])
        self.assertEqual(payload["total_nodes"], 2)
        self.assertEqual(payload["returned_nodes"], 1)
        self.assertEqual(payload["returned_edges"], 0)

    def test_truncated_component_retains_connected_ambiguous_context(self) -> None:
        rows = {
            "a": {"start_date": "2000-01-01"},
            "b": {"start_date": "2001-01-01"},
            "c": {"start_date": "2002-01-01"},
            "z": {"start_date": "2003-01-01"},
        }
        ambiguous = EventEdge("event-ambiguous", "a", "z", "unknown", False)
        qualified_zb = EventEdge("event-zb", "z", "b", "continuity", True)
        qualified_bc = EventEdge("event-bc", "b", "c", "continuity", True)
        keys = list(rows)
        graph = {
            "nodes": {
                key: {
                    "id": key,
                    "label": key,
                    "start_date": rows[key]["start_date"],
                    "entity_type": "communes",
                }
                for key in keys
            },
            "edges": [
                _edge_payload(ambiguous, 0, rows),
                _edge_payload(qualified_zb, 1, rows),
                _edge_payload(qualified_bc, 2, rows),
            ],
            "qualified": _component_index(
                keys, [qualified_zb, qualified_bc]
            ),
            "all": _component_index(
                keys, [ambiguous, qualified_zb, qualified_bc]
            ),
        }

        payload = build_component_payload(
            graph,
            mode="all",
            entity_key="a",
            max_nodes=2,
            max_edges=10,
        )

        self.assertTrue(payload["truncated"])
        self.assertEqual(payload["total_nodes"], 4)
        self.assertEqual(payload["returned_nodes"], 2)
        self.assertEqual(payload["returned_edges"], 1)
        self.assertFalse(payload["edges"][0]["qualified"])
        self.assertEqual(
            {node["id"] for node in payload["nodes"]}, {"a", "z"}
        )


class ProposalLinkTests(unittest.TestCase):
    def test_graph_candidate_is_linked_by_target_binding_not_source_id(self) -> None:
        row = {
            "entity_key": "insee_communes|uri/target",
            "entity_uri": "uri/target",
            "cog_row_hash": "row-target",
            "candidate_id": "",
            "candidate_hash": "",
            "review_key": "proposal-b",
            "reason": "historical",
        }
        source = {
            "candidate_id": "source-b",
            "entity_key": "insee_communes|uri/other",
            "entity_uri": "uri/other",
            "cog_row_hash": "row-other",
            "candidate_hash": "hash-source",
            "source": "adminexpress",
            "source_id": "source-b",
        }
        graph = {
            "candidate_id": "graph-b",
            "entity_key": row["entity_key"],
            "entity_uri": row["entity_uri"],
            "cog_row_hash": row["cog_row_hash"],
            "candidate_hash": "hash-graph",
            "source": "cog_graph",
            "source_id": "graph:proposal-b:source-b",
        }
        proposal = {
            "proposal_id": "proposal-b",
            "operation": "replace",
            "status": "needs_review",
            "reason": "historical",
            "graph_path": "",
            "candidate_ids": ["source-b"],
        }
        items = _build_items(
            [row],
            {"proposal-b": proposal},
            {"source-b": source, "graph-b": graph},
        )
        self.assertEqual(len(items), 1)
        item = next(iter(items.values()))
        self.assertEqual(item["candidate_id"], "graph-b")
        self.assertEqual(item["candidate_hash"], "hash-graph")
        self.assertEqual(item["proposals"][0]["proposal_id"], "proposal-b")


class AnnotationDataTests(unittest.TestCase):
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
        self._make_fixture()

    def tearDown(self) -> None:
        self.connection.close()
        self.temporary.cleanup()

    def _make_fixture(self) -> None:
        processing17 = self.root / "17_processing"
        processing18 = self.root / "18_processing"
        cleaned = self.root / "01_processing" / "cleaned"
        processing17.mkdir(parents=True)
        processing18.mkdir(parents=True)
        cleaned.mkdir(parents=True)

        with (cleaned / "communes.csv").open("w", encoding="utf-8", newline="") as stream:
            writer = csv.DictWriter(
                stream,
                fieldnames=["uri", "insee_code", "label", "start_date", "end_date"],
            )
            writer.writeheader()
            for suffix, start, end in (("a", "2020-01-01", None), ("b", "1943-01-01", "1950-01-01"), ("c", "2020-01-01", None)):
                writer.writerow(
                    {
                        "uri": f"uri/{suffix}",
                        "insee_code": suffix,
                        "label": f"Commune {suffix}",
                        "start_date": start,
                        "end_date": end or "",
                    }
                )

        processing04 = self.root / "04_processing"
        processing04.mkdir(parents=True)
        with (processing04 / "communes.csv").open("w", encoding="utf-8", newline="") as stream:
            writer = csv.DictWriter(stream, fieldnames=["uri", "location_typology"])
            writer.writeheader()
            writer.writerows(
                [
                    {"uri": "uri/a", "location_typology": "france_metropolitaine"},
                    {"uri": "uri/b", "location_typology": "maroc"},
                    {"uri": "uri/c", "location_typology": "france_metropolitaine"},
                ]
            )

        queue_fields = [
            "entity_key", "entity_uri", "cog_row_hash", "candidate_id",
            "candidate_hash", "review_key", "reason",
        ]
        queue_rows = [
            {
                "entity_key": "insee_communes|uri/a", "entity_uri": "uri/a",
                "cog_row_hash": "row-hash-a", "candidate_id": "candidate-a",
                "candidate_hash": "hash-a", "review_key": "review-a", "reason": "fuzzy",
            },
            {
                "entity_key": "insee_communes|uri/b", "entity_uri": "uri/b",
                "cog_row_hash": "row-hash-b", "candidate_id": "", "candidate_hash": "",
                "review_key": "proposal-b", "reason": "historical",
            },
            {
                "entity_key": "insee_communes|uri/c", "entity_uri": "uri/c",
                "cog_row_hash": "row-hash-c", "candidate_id": "", "candidate_hash": "",
                "review_key": "proposal-c", "reason": "no source",
            },
        ]
        with (processing18 / "review_queue.csv").open("w", encoding="utf-8", newline="") as stream:
            writer = csv.DictWriter(stream, fieldnames=queue_fields)
            writer.writeheader()
            writer.writerows(queue_rows)

        definitions = []
        for column in CANDIDATE_COLUMNS:
            if column == "match_score":
                definitions.append(f"{column} DOUBLE")
            elif column == "approximation":
                definitions.append(f"{column} BOOLEAN")
            else:
                definitions.append(f"{column} VARCHAR")
        self.connection.execute(
            f"CREATE TABLE candidate_source ({', '.join(definitions)}, geometry GEOMETRY)"
        )
        for suffix, start, end in (("a", "2020-01-01", None), ("b", "1943-01-01", "1950-01-01")):
            candidate: dict[str, Any] = {column: "" for column in CANDIDATE_COLUMNS}
            candidate.update(
                {
                    "candidate_id": f"candidate-{suffix}",
                    "entity_key": f"insee_communes|uri/{suffix}",
                    "entity_uri": f"uri/{suffix}",
                    "cog_row_hash": f"row-hash-{suffix}",
                    "entity_type": "insee_communes",
                    "source": "test-source",
                    "source_id": f"source-{suffix}",
                    "source_period": f"{start}/{end or '..'}",
                    "match_method": "exact",
                    "match_score": 1.0,
                    "status": "proposed",
                    "geometry_hash": f"geometry-hash-{suffix}",
                    "derivation": "exact",
                    "graph_path": "",
                    "review_key": f"review-{suffix}" if suffix == "a" else "proposal-b",
                    "source_snapshot": "snapshot",
                    "source_hash": "source-hash",
                    "candidate_hash": f"hash-{suffix}",
                    "review_reason": "review",
                    "approximation": False,
                    "source_start_date": start,
                    "source_end_date": end,
                }
            )
            wkt = POLYGON_WKT.replace("'", "''")
            values = [sql_literal(candidate[column]) for column in CANDIDATE_COLUMNS]
            values.append(f"ST_GeomFromText('{wkt}')")
            self.connection.execute(
                f"INSERT INTO candidate_source ({', '.join(CANDIDATE_COLUMNS)}, geometry) VALUES ({', '.join(values)})"
            )
        candidate_path = processing17 / "contour_candidates.parquet"
        self.connection.execute(f"COPY (SELECT * FROM candidate_source) TO '{candidate_path}' (FORMAT PARQUET)")

        self.connection.execute(
            "CREATE TABLE proposal_source (proposal_id VARCHAR, operation VARCHAR, status VARCHAR, reason VARCHAR, graph_path VARCHAR, candidate_ids VARCHAR)"
        )
        self.connection.execute(
            "INSERT INTO proposal_source VALUES ('proposal-b', 'replace', 'proposed', 'historical', '', '[\"candidate-b\"]')"
        )
        proposal_path = processing17 / "historical_contour_proposals.parquet"
        self.connection.execute(f"COPY (SELECT * FROM proposal_source) TO '{proposal_path}' (FORMAT PARQUET)")

    def test_prepare_reads_candidates_and_expands_historical_proposals(self) -> None:
        data = prepare_annotation_data(self.root, connection=self.connection)
        self.assertEqual(data["counts"]["items"], 3)
        self.assertEqual(data["counts"]["candidates"], 2)
        self.assertEqual(data["counts"]["with_geometry"], 2)
        items = {item["entity_uri"]: item for item in data["items"]}
        self.assertEqual(items["uri/a"]["category"], "communes_metro")
        self.assertEqual(items["uri/b"]["category"], "anciennes_communes_maghreb")
        self.assertTrue(items["uri/b"]["historical"])
        self.assertEqual(
            data["graph"]["nodes"]["insee_communes|uri/b"]["category"],
            "anciennes_communes_maghreb",
        )
        self.assertTrue(items["uri/a"]["can_accept"])
        self.assertEqual(items["uri/a"]["candidate"]["geometry"]["type"], "Polygon")
        self.assertIsNotNone(items["uri/a"]["candidate"]["area_km2"])
        self.assertEqual(items["uri/b"]["candidate_id"], "candidate-b")
        self.assertEqual(items["uri/b"]["candidate_hash"], "hash-b")
        self.assertEqual(items["uri/b"]["proposals"][0]["proposal_id"], "proposal-b")
        self.assertTrue(items["uri/b"]["can_accept"])
        self.assertFalse(items["uri/c"]["can_accept"])
        self.assertIn("proposition_sans_candidat", items["uri/c"]["alertes"])

        # One case per COG entity; candidate-less proposals stay case context.
        self.assertEqual(data["counts"]["cases"], 3)
        self.assertEqual(data["counts"]["cases_arbitrable"], 2)
        self.assertEqual(data["counts"]["cases_non_arbitrable"], 1)
        cases = {case["entity_key"]: case for case in data["cases"]}
        self.assertEqual(len(cases["insee_communes|uri/a"]["proposal_ids"]), 1)
        self.assertEqual(len(cases["insee_communes|uri/b"]["proposal_ids"]), 1)
        self.assertEqual(cases["insee_communes|uri/c"]["proposal_ids"], [])
        self.assertEqual(len(cases["insee_communes|uri/c"]["non_arbitrable_ids"]), 1)
        self.assertEqual(
            cases["insee_communes|uri/b"]["historical_proposals"][0]["proposal_id"],
            "proposal-b",
        )
        for item in data["items"]:
            self.assertEqual(item["case_id"], case_identity(item["entity_key"]))

    def test_metadata_mode_defers_full_geometry_until_detail_request(self) -> None:
        data = prepare_annotation_data(
            self.root, connection=self.connection, load_geometries=False
        )
        item = next(item for item in data["items"] if item["entity_uri"] == "uri/a")
        self.assertTrue(item["can_accept"])
        self.assertIsNone(item["candidate"]["geometry"])
        self.assertIsNone(item["candidate"]["area_km2"])
        self.assertFalse(item["candidate"]["geometry_loaded"])
        self.assertIn("graph", data)

        details = load_candidate_details(
            self.connection,
            self.root / "17_processing" / "contour_candidates.parquet",
            [item["candidate_id"]],
        )
        detail = details[item["candidate_id"]]
        self.assertEqual(detail["geometry"]["type"], "Polygon")
        self.assertIsNotNone(detail["area_km2"])
        self.assertTrue(detail["geometry_loaded"])
        self.assertFalse(detail["geometry_simplified"])

    def test_case_component_and_entity_geometry_routes(self) -> None:
        data = prepare_annotation_data(
            self.root, connection=self.connection, load_geometries=False
        )
        server = create_annotation_server(
            data,
            review_file=self.root / "case-review.json",
            host="127.0.0.1",
            port=0,
            reviewer="alice",
        )
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        base = f"http://127.0.0.1:{server.server_address[1]}"
        try:
            with urllib.request.urlopen(base + "/api/case/next", timeout=30) as response:
                payload = json.loads(response.read())
            self.assertIsInstance(payload["case"], dict)
            self.assertNotIn("items", payload)
            # uri/c has no arbitrable candidate: excluded from the default queue.
            self.assertEqual(payload["navigation"]["total"], 2)
            case = payload["case"]
            self.assertEqual(case["status"], "undecided")
            self.assertEqual(case["proposal_count"], 1)
            proposal = case["proposals"][0]
            self.assertEqual(case["entity_key"], "insee_communes|uri/a")
            self.assertEqual(proposal["case_id"], case["case_id"])
            self.assertEqual(proposal["candidate_id"], "candidate-a")

            with urllib.request.urlopen(
                base + "/api/case/next?include_non_arbitrable=true", timeout=30
            ) as response:
                included = json.loads(response.read())
            self.assertEqual(included["navigation"]["total"], 3)
            self.assertEqual(included["counts"]["cases_non_arbitrable"], 1)

            # Case payloads defer geometry; it loads per proposal on demand.
            self.assertIsNone(proposal["candidate"].get("geometry"))
            geometry_url = (
                base + "/api/geometry/" + quote(proposal["item_id"], safe="")
            )
            with urllib.request.urlopen(geometry_url, timeout=30) as response:
                geometry = json.loads(response.read())
            self.assertEqual(geometry["geometry"]["type"], "Polygon")

            component_url = (
                base
                + "/api/cases/"
                + quote(case["case_id"], safe="")
                + "/component?mode=qualified"
            )
            with urllib.request.urlopen(component_url, timeout=30) as response:
                component = json.loads(response.read())
            self.assertEqual(component["mode"], "qualified")
            self.assertEqual(component["total_nodes"], 1)
            self.assertEqual(component["nodes"][0]["id"], case["entity_key"])
            self.assertEqual(component["nodes"][0]["case_id"], case["case_id"])

            entity_url = (
                base
                + "/api/entities/"
                + quote(case["entity_key"], safe="")
                + "/geometries"
            )
            with urllib.request.urlopen(entity_url, timeout=30) as response:
                geometries = json.loads(response.read())
            self.assertFalse(geometries["geometry_simplified"])
            self.assertEqual(
                geometries["candidates"][0]["geometry"]["type"], "Polygon"
            )
        finally:
            server.shutdown()
            server.server_close()
            thread.join(timeout=5)

    def test_conflicting_hashes_remain_blocking_after_finalization(self) -> None:
        path = self.root / "18_processing" / "review_queue.csv"
        with path.open(encoding="utf-8", newline="") as stream:
            reader = csv.DictReader(stream)
            fields = reader.fieldnames or []
            rows = list(reader)
        conflict = dict(rows[0])
        conflict["candidate_hash"] = "wrong-hash"
        rows.append(conflict)
        with path.open("w", encoding="utf-8", newline="") as stream:
            writer = csv.DictWriter(stream, fieldnames=fields)
            writer.writeheader()
            writer.writerows(rows)

        data = prepare_annotation_data(self.root, connection=self.connection)
        item = next(item for item in data["items"] if item["entity_uri"] == "uri/a")
        self.assertTrue(item["stale_binding"])
        self.assertTrue(item["conflicting_hashes"])
        self.assertFalse(item["can_accept"])
        self.assertIn("liaison_obsolete", item["alertes"])


class CliTests(unittest.TestCase):
    def test_annotate_command_is_registered(self) -> None:
        result = CliRunner().invoke(app, ["annotate", "--help"])
        self.assertEqual(result.exit_code, 0, result.output)
        self.assertIn("prepare-only", result.output)
        self.assertIn("review-file", result.output)


if __name__ == "__main__":
    unittest.main()
