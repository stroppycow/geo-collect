from __future__ import annotations

import json
import tempfile
import unittest
from datetime import UTC, datetime, timedelta
from pathlib import Path

from rnipp_geo_data_collector.contours.acquisition import (
    cache_paths,
    cached_error_is_fresh,
    cached_response_is_current,
    request_identity,
    write_json_response,
    write_response_manifest,
)
from rnipp_geo_data_collector.contours.entities import EntityCatalog
from rnipp_geo_data_collector.contours.history import (
    build_event_model,
    make_historical_proposals,
)
from rnipp_geo_data_collector.contours.model import (
    DEFAULT_RULES_VERSION,
    cog_row_hash,
    decision_matches,
    load_review_decisions,
    make_candidate,
    merge_review_decisions,
    previous_review_decisions,
    stable_hash,
    write_review_decisions,
)
from rnipp_geo_data_collector.contours.resolution import compute_assignments


def entity(
    key: str = "communes|a",
    *,
    entity_type: str = "communes",
    code: str = "01001",
    start: str = "2000-01-01",
    end: str | None = None,
    start_event: str | None = None,
    end_event: str | None = None,
) -> dict:
    registry = "insee_territoire" if entity_type == "territoires" else f"insee_{entity_type}"
    return {
        "registry_key": registry,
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
    }


def candidate(
    row: dict,
    *,
    source_id: str = "relation/1",
    method: str = "insee_code_exact",
    status: str = "proposed",
    geometry_valid: bool = True,
    crs: str = "OGC:CRS84",
    geometry_type: str = "POLYGON",
    source_period: str = "current",
    source_start: str | None = None,
    source_end: str | None = None,
    with_provenance: bool = True,
) -> dict:
    result = make_candidate(
        {
            "entity_uri": row["entity_uri"],
            "entity_key": row["entity_key"],
            "entity_type": row["entity_type"],
            "cog_row_hash": row["cog_row_hash"],
            "source": "osm",
            "source_id": source_id,
            "source_period": source_period,
            "source_start_date": source_start,
            "source_end_date": source_end,
            "match_method": method,
            "match_score": 1.0 if method == "insee_code_exact" else 80.0,
            "status": status,
            "geometry": "POLYGON((0 0,1 0,1 1,0 0))",
            "geometry_hash": stable_hash(source_id),
            "derivation": "test_method",
            "source_snapshot": "snapshot" if with_provenance else None,
            "source_hash": "response" if with_provenance else None,
        }
    )
    result.update(
        {
            "geometry_present": True,
            "geometry_valid": geometry_valid,
            "crs": crs,
            "geometry_type": geometry_type,
        }
    )
    return result


class ModelTests(unittest.TestCase):
    def test_cog_hash_ignores_derived_geometry_columns(self) -> None:
        self.assertEqual(
            cog_row_hash({"uri": "u", "label": "A", "geometry": "one"}),
            cog_row_hash({"uri": "u", "label": "A", "geometry": "two", "osm_id": "relation/1"}),
        )
        self.assertNotEqual(
            cog_row_hash({"uri": "u", "label": "A"}),
            cog_row_hash({"uri": "u", "label": "B"}),
        )

    def test_decision_requires_every_binding(self) -> None:
        decision = {
            "entity_uri": "u",
            "cog_row_hash": "h",
            "candidate_id": "c",
            "candidate_hash": "ch",
            "rules_version": DEFAULT_RULES_VERSION,
        }
        self.assertTrue(decision_matches(decision, entity_uri="u", row_hash="h", candidate_id="c", candidate_hash="ch", rules_version=DEFAULT_RULES_VERSION))
        self.assertFalse(decision_matches(decision, entity_uri="u", row_hash="changed", candidate_id="c", candidate_hash="ch", rules_version=DEFAULT_RULES_VERSION))
        self.assertFalse(decision_matches(decision, entity_uri="u", row_hash="h", candidate_id="c", candidate_hash="ch", rules_version="other"))

    def test_review_sidecar_roundtrip_and_legacy_rejection(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "review.json"
            decision = {
                "entity_uri": "u",
                "cog_row_hash": "h",
                "candidate_id": "c",
                "candidate_hash": "ch",
                "rules_version": DEFAULT_RULES_VERSION,
                "decision": "validee",
                "note": "checked",
                "reviewer": "reviewer",
                "decided_at": "2026-01-01T00:00:00Z",
            }
            write_review_decisions(path, [decision])
            loaded = load_review_decisions(path)
            self.assertEqual(loaded[0]["decision"], "accept")
            path.write_text(json.dumps({"entites": {"u": {"decision": "validee"}}}), encoding="utf-8")
            self.assertEqual(load_review_decisions(path), [])
            with self.assertRaises(FileNotFoundError):
                load_review_decisions(Path(directory) / "missing.json")


class AssignmentTests(unittest.TestCase):
    def setUp(self) -> None:
        self.row = entity(end=None)
        self.catalog = EntityCatalog(rows=(self.row,), metadata={})

    def test_unique_exact_candidate_is_auto_accepted(self) -> None:
        result = compute_assignments(self.catalog, [candidate(self.row)])
        self.assertEqual(len(result.resolved), 1)
        self.assertEqual(result.assignments[0]["decision"], "auto_accept")
        self.assertEqual(len(result.provenance), 1)

    def test_step09_voronoi_cell_is_accepted_only_when_unique(self) -> None:
        row = entity(end="1973-01-01")
        catalog = EntityCatalog(rows=(row,), metadata={})
        period = {
            "source_period": f"{row['start_date']}/1973-01-01",
            "source_start": row["start_date"],
            "source_end": "1973-01-01",
        }
        cell = candidate(row, method="osm_voronoi_approx", **period)
        rival = candidate(row, source_id="relation/2", method="name_fuzzy", **period)
        self.assertEqual(
            compute_assignments(catalog, [cell]).resolved,
            {row["entity_key"]: cell["candidate_id"]},
        )
        self.assertEqual(compute_assignments(catalog, [cell, rival]).resolved, {})

    def test_multiple_candidates_are_not_collapsed(self) -> None:
        result = compute_assignments(
            self.catalog,
            [candidate(self.row), candidate(self.row, source_id="relation/2")],
        )
        self.assertFalse(result.resolved)
        self.assertEqual(len(result.review_queue), 2)
        self.assertTrue(all(row["reason"] == "multiple possible contour candidates" for row in result.review_queue))

    def test_empty_placeholder_does_not_block_unique_valid_candidate(self) -> None:
        valid = candidate(self.row)
        placeholder = candidate(
            self.row,
            source_id="relation/missing",
            status="incomplete",
            geometry_valid=False,
        )
        placeholder.update(
            {
                "geometry_present": False,
                "geometry_hash": None,
                "source_period": "unknown",
            }
        )
        result = compute_assignments(self.catalog, [valid, placeholder])
        self.assertEqual(
            result.resolved,
            {self.row["entity_key"]: valid["candidate_id"]},
        )
        self.assertTrue(
            any(
                row["candidate_id"] == placeholder["candidate_id"]
                and row["decision"] == "needs_review"
                for row in result.assignments
            )
        )

    def test_fuzzy_and_invalid_candidates_stay_in_review(self) -> None:
        fuzzy = compute_assignments(self.catalog, [candidate(self.row, method="name_fuzzy")])
        self.assertFalse(fuzzy.resolved)
        invalid = compute_assignments(self.catalog, [candidate(self.row, geometry_valid=False)])
        self.assertFalse(invalid.resolved)

    def test_missing_provenance_and_period_are_blocking_for_auto_acceptance(self) -> None:
        missing = compute_assignments(self.catalog, [candidate(self.row, with_provenance=False)])
        self.assertFalse(missing.resolved)
        historical = entity(end="2001-01-01")
        catalog = EntityCatalog(rows=(historical,), metadata={})
        wrong_period = candidate(
            historical,
            source_period="1950-01-01/1960-01-01",
            source_start="1950-01-01",
            source_end="1960-01-01",
        )
        result = compute_assignments(catalog, [wrong_period])
        self.assertFalse(result.resolved)

    def test_human_decision_is_exact_and_can_review_period(self) -> None:
        historical = entity(end="2001-01-01")
        catalog = EntityCatalog(rows=(historical,), metadata={})
        item = candidate(
            historical,
            method="name_fuzzy",
            source_period="1950-01-01/1960-01-01",
            source_start="1950-01-01",
            source_end="1960-01-01",
        )
        decision = {
            "entity_uri": historical["entity_uri"],
            "cog_row_hash": historical["cog_row_hash"],
            "candidate_id": item["candidate_id"],
            "candidate_hash": item["candidate_hash"],
            "rules_version": DEFAULT_RULES_VERSION,
            "decision": "accept",
            "note": "reviewed",
            "reviewer": "reviewer",
            "decided_at": "2026-01-01T00:00:00Z",
        }
        result = compute_assignments(catalog, [item], decisions=[decision])
        self.assertEqual(len(result.resolved), 1)
        self.assertEqual(result.assignments[0]["decision"], "human_accept")
        stale = dict(decision, candidate_hash="stale")
        self.assertFalse(compute_assignments(catalog, [item], decisions=[stale]).resolved)

    def test_previous_decision_reuse_requires_exact_binding(self) -> None:
        item = candidate(self.row, method="name_fuzzy")
        decision = {
            "entity_uri": self.row["entity_uri"],
            "cog_row_hash": self.row["cog_row_hash"],
            "candidate_id": item["candidate_id"],
            "candidate_hash": item["candidate_hash"],
            "rules_version": DEFAULT_RULES_VERSION,
            "decision": "accept",
            "note": "reviewed",
            "reviewer": "reviewer",
            "decided_at": "2026-01-01T00:00:00Z",
        }
        manifest = {"decisions": {"bindings": {"key": decision}}}
        annual = previous_review_decisions(manifest)
        reused = compute_assignments(
            self.catalog,
            [item],
            decisions=merge_review_decisions([], annual),
        )
        self.assertTrue(reused.resolved)
        self.assertEqual(reused.matched_decisions, [decision])
        self.assertEqual(reused.applied_decisions, [decision])

        stale_current = dict(decision, candidate_hash="stale-current")
        with_stale_current = compute_assignments(
            self.catalog,
            [item],
            decisions=merge_review_decisions([stale_current], annual),
        )
        self.assertTrue(with_stale_current.resolved)
        self.assertEqual(with_stale_current.applied_decisions, [decision])
        self.assertTrue(
            any(issue["code"] == "stale_decision" for issue in with_stale_current.quality_issues)
        )

        stale = dict(decision, candidate_hash="stale")
        stale_manifest = {"decisions": {"bindings": {"key": stale}}}
        invalidated = compute_assignments(
            self.catalog,
            [item],
            decisions=merge_review_decisions(
                [], previous_review_decisions(stale_manifest)
            ),
        )
        self.assertFalse(invalidated.resolved)
        self.assertEqual(invalidated.matched_decisions, [])
        self.assertEqual(invalidated.applied_decisions, [])


class HistoryTests(unittest.TestCase):
    def test_ain_isere_rhone_frontier_and_missing_geometry(self) -> None:
        ain = entity("ain", code="01", end="2001-01-01", end_event="event")
        isere = entity("isere", code="38", start="2001-01-01", start_event="event")
        rhone = entity("rhone", code="69", start="2001-01-01", start_event="event")
        catalog = EntityCatalog(rows=(ain, isere, rhone), metadata={})
        proposals, _ = make_historical_proposals(catalog, [candidate(isere)])
        proposal = next(row for row in proposals if row["entity_key"] == "ain")
        self.assertEqual(proposal["operation"], "division")
        self.assertEqual(proposal["status"], "incomplete")
        self.assertEqual(proposal["missing_successor_count"], 1)
        incomplete_proposal_id = proposal["proposal_id"]
        complete, _ = make_historical_proposals(
            catalog,
            [candidate(isere, source_id="relation/2"), candidate(rhone, source_id="relation/3")],
        )
        proposal = next(row for row in complete if row["entity_key"] == "ain")
        self.assertEqual(proposal["status"], "needs_review")
        self.assertEqual(proposal["missing_successor_count"], 0)
        self.assertNotEqual(proposal["proposal_id"], incomplete_proposal_id)

    def test_resolved_entity_proposal_leaves_review(self) -> None:
        ain = entity("ain", code="01", end="2001-01-01", end_event="event")
        isere = entity("isere", code="38", start="2001-01-01", start_event="event")
        rhone = entity("rhone", code="69", start="2001-01-01", start_event="event")
        catalog = EntityCatalog(rows=(ain, isere, rhone), metadata={})
        candidates = [
            candidate(isere, source_id="relation/2"),
            candidate(rhone, source_id="relation/3"),
        ]
        proposals, issues = make_historical_proposals(catalog, candidates)
        unresolved = next(row for row in proposals if row["entity_key"] == "ain")
        self.assertEqual(unresolved["status"], "needs_review")
        self.assertTrue(
            any(issue["entity_uri"] == "uri/ain" for issue in issues)
        )

        resolved_proposals, resolved_issues = make_historical_proposals(
            catalog, candidates, resolved={"ain": "selected-candidate"}
        )
        resolved = next(row for row in resolved_proposals if row["entity_key"] == "ain")
        self.assertEqual(resolved["status"], "resolved")
        self.assertEqual(
            resolved["reason"], "contour already resolved by rule or human decision"
        )
        # The satisfied question keeps a traceable identity of its own.
        self.assertNotEqual(resolved["proposal_id"], unresolved["proposal_id"])
        self.assertFalse(
            any(issue["entity_uri"] == "uri/ain" for issue in resolved_issues)
        )

    def test_commune_fusion_reuses_former_commune_source_candidates(self) -> None:
        former_a = entity(
            "former_a",
            code="55002",
            start="1943-01-01",
            end="1973-01-01",
            end_event="event/fusion",
        )
        former_h = entity(
            "former_h",
            code="55240",
            start="1943-01-01",
            end="1973-01-01",
            end_event="event/fusion",
        )
        successor = entity(
            "successor",
            code="55002",
            start="1973-01-01",
            start_event="event/fusion",
        )
        catalog = EntityCatalog(rows=(former_a, former_h, successor), metadata={})
        difference = candidate(
            former_a,
            source_id="difference:a",
            method="adminexpress_difference",
            status="needs_review",
        )
        associated = candidate(
            former_h,
            source_id="associated:h",
            method="adminexpress_associated_exact",
            status="needs_review",
        )
        successor_candidate = candidate(successor, source_id="adminexpress:successor")
        proposals, _ = make_historical_proposals(
            catalog, [difference, associated, successor_candidate]
        )
        by_entity = {row["entity_key"]: row for row in proposals}

        abaucourt = by_entity["former_a"]
        hautecourt = by_entity["former_h"]
        self.assertEqual(abaucourt["operation"], "fusion")
        self.assertEqual(abaucourt["evidence_level"], "commune_fusion_source")
        self.assertEqual(json.loads(abaucourt["candidate_ids"]), [difference["candidate_id"]])
        self.assertNotIn(successor_candidate["candidate_id"], json.loads(abaucourt["candidate_ids"]))
        self.assertEqual(json.loads(hautecourt["candidate_ids"]), [associated["candidate_id"]])
        self.assertEqual(abaucourt["status"], "needs_review")
        self.assertEqual(hautecourt["status"], "needs_review")

    def test_commune_fusion_without_source_candidate_stays_incomplete(self) -> None:
        former_a = entity(
            "former_a",
            code="55002",
            start="1943-01-01",
            end="1973-01-01",
            end_event="event/fusion",
        )
        former_h = entity(
            "former_h",
            code="55240",
            start="1943-01-01",
            end="1973-01-01",
            end_event="event/fusion",
        )
        successor = entity(
            "successor",
            code="55002",
            start="1973-01-01",
            start_event="event/fusion",
        )
        catalog = EntityCatalog(rows=(former_a, former_h, successor), metadata={})
        successor_candidate = candidate(successor, source_id="adminexpress:successor")
        proposals, _ = make_historical_proposals(catalog, [successor_candidate])

        for former in (former_a, former_h):
            proposal = next(row for row in proposals if row["entity_key"] == former["entity_key"])
            self.assertEqual(proposal["status"], "incomplete")
            self.assertEqual(json.loads(proposal["candidate_ids"]), [])
            self.assertEqual(
                proposal["reason"],
                "no valid source contour candidate for the former commune",
            )

    def test_partition_candidate_replaces_country_graph_proposal(self) -> None:
        former = entity(
            "former",
            code="95101",
            start="1943-01-01",
            end="1956-01-01",
            end_event="event/status",
        )
        former["location_typology"] = "maroc"
        country = entity(
            "country",
            entity_type="pays",
            code="MA",
            start="1956-01-01",
            start_event="event/status",
        )
        catalog = EntityCatalog(rows=(former, country), metadata={})
        partition = candidate(
            former,
            source_id="partition:former",
            method="partition_candidate",
            status="proposed",
        )
        country_candidate = candidate(country, source_id="country")
        proposals, _ = make_historical_proposals(
            catalog, [partition, country_candidate]
        )
        proposal = next(row for row in proposals if row["entity_key"] == "former")
        self.assertEqual(proposal["operation"], "changement_de_statut")
        self.assertEqual(proposal["evidence_level"], "partition_source")
        self.assertEqual(json.loads(proposal["candidate_ids"]), [partition["candidate_id"]])
        self.assertNotIn(country_candidate["candidate_id"], json.loads(proposal["candidate_ids"]))

    def test_former_colony_commune_without_partition_does_not_inherit_country(self) -> None:
        former = entity(
            "former",
            code="96001",
            start="1943-01-01",
            end="1956-01-01",
            end_event="event/status",
        )
        former["location_typology"] = "tunisie"
        country = entity(
            "country",
            entity_type="pays",
            code="TN",
            start="1956-01-01",
            start_event="event/status",
        )
        catalog = EntityCatalog(rows=(former, country), metadata={})
        country_candidate = candidate(country, source_id="country")
        proposals, _ = make_historical_proposals(catalog, [country_candidate])
        proposal = next(row for row in proposals if row["entity_key"] == "former")
        self.assertEqual(proposal["evidence_level"], "partition_source")
        self.assertEqual(proposal["status"], "incomplete")
        self.assertEqual(json.loads(proposal["candidate_ids"]), [])

    def test_former_colony_renaming_without_partition_keeps_event_only(self) -> None:
        former = entity(
            "former",
            code="95101",
            start="1943-01-01",
            end="1956-01-01",
            end_event="event/rename",
        )
        former["location_typology"] = "maroc"
        successor = entity(
            "successor",
            code="95102",
            start="1956-01-01",
            start_event="event/rename",
        )
        catalog = EntityCatalog(rows=(former, successor), metadata={})
        successor_candidate = candidate(successor, source_id="successor")
        proposals, _ = make_historical_proposals(catalog, [successor_candidate])
        proposal = next(row for row in proposals if row["entity_key"] == "former")
        self.assertEqual(proposal["operation"], "renaming")
        self.assertEqual(proposal["evidence_level"], "event_only")
        self.assertEqual(json.loads(proposal["candidate_ids"]), [successor_candidate["candidate_id"]])

    def test_non_commune_fusion_keeps_event_only_successor_candidates(self) -> None:
        former_a = entity(
            "former_a",
            entity_type="departements",
            code="01",
            start="1943-01-01",
            end="1973-01-01",
            end_event="event/fusion",
        )
        former_h = entity(
            "former_h",
            entity_type="departements",
            code="38",
            start="1943-01-01",
            end="1973-01-01",
            end_event="event/fusion",
        )
        successor = entity(
            "successor",
            entity_type="departements",
            code="01",
            start="1973-01-01",
            start_event="event/fusion",
        )
        catalog = EntityCatalog(rows=(former_a, former_h, successor), metadata={})
        successor_candidate = candidate(successor, source_id="adminexpress:successor")
        former_partition = candidate(
            former_a,
            source_id="partition:former_departement",
            method="partition_candidate",
        )
        proposals, _ = make_historical_proposals(
            catalog, [successor_candidate, former_partition]
        )
        proposal = next(row for row in proposals if row["entity_key"] == former_a["entity_key"])
        self.assertEqual(proposal["operation"], "fusion")
        self.assertEqual(proposal["evidence_level"], "event_only")
        self.assertEqual(json.loads(proposal["candidate_ids"]), [successor_candidate["candidate_id"]])

    def test_no_successor_partition_keeps_legacy_proposal(self) -> None:
        former = entity("former", end="2001-01-01")
        catalog = EntityCatalog(rows=(former,), metadata={})
        partition = candidate(
            former,
            source_id="partition:former",
            method="partition_validated",
        )
        proposals, _ = make_historical_proposals(catalog, [partition])
        proposal = next(row for row in proposals if row["entity_key"] == "former")
        self.assertEqual(proposal["operation"], "no_successor")
        self.assertEqual(proposal["evidence_level"], "none")
        self.assertEqual(json.loads(proposal["candidate_ids"]), [])

    def test_cross_type_events_do_not_create_mixed_edges(self) -> None:
        source = entity("source", end="2001-01-01", end_event="event")
        target = entity("target", entity_type="departements", start="2001-01-01", start_event="event")
        catalog = EntityCatalog(rows=(source, target), metadata={})
        model = build_event_model(catalog)
        self.assertEqual(model.edges, [])
        self.assertTrue(any(issue["code"] == "inter_type_event" for issue in model.issues))

        proposals, _ = make_historical_proposals(catalog, [])
        proposal = next(row for row in proposals if row["entity_key"] == "source")
        self.assertEqual(proposal["operation"], "changement_de_statut")
        self.assertEqual(proposal["status"], "needs_review")

    def test_mixed_event_keeps_qualified_same_type_edges(self) -> None:
        former = entity("former", code="44060", end="2001-01-01", end_event="event")
        successor = entity("successor", code="49382", start="2001-01-01", start_event="event")
        old_department = entity(
            "old_department",
            entity_type="departements",
            code="44",
            end="2001-01-01",
            end_event="event",
        )
        new_department = entity(
            "new_department",
            entity_type="departements",
            code="44",
            start="2001-01-01",
            start_event="event",
        )
        catalog = EntityCatalog(rows=(former, successor, old_department, new_department), metadata={})
        model = build_event_model(catalog)
        self.assertEqual(
            [(edge.source_key, edge.target_key, edge.operation, edge.qualified) for edge in model.edges],
            [
                ("former", "successor", "renaming", True),
                ("old_department", "new_department", "continuity", True),
            ],
        )
        self.assertTrue(all(edge.source_key.startswith(("former", "old_department")) for edge in model.edges))

    def test_many_to_many_same_type_events_are_not_proofs(self) -> None:
        source = entity("source", end="2001-01-01", end_event="event")
        second_source = entity("source2", end="2001-01-01", end_event="event")
        target = entity("target", start="2001-01-01", start_event="event")
        other = entity("other", start="2001-01-01", start_event="event")
        catalog = EntityCatalog(rows=(source, second_source, target, other), metadata={})
        model = build_event_model(catalog)
        self.assertEqual(len(model.edges), 4)
        self.assertTrue(all(edge.operation == "unknown" and not edge.qualified for edge in model.edges))
        self.assertTrue(any(issue["code"] == "ambiguous_event" for issue in model.issues))

        proposals, issues = make_historical_proposals(catalog, [])
        proposal = next(row for row in proposals if row["entity_key"] == "source")
        self.assertEqual(proposal["operation"], "unknown")
        self.assertTrue(any(issue["code"] == "ambiguous_event" for issue in issues))

    def test_code_reuse_and_cycles_are_reported(self) -> None:
        first = entity("first", code="01001", start="2000-01-01", end="2001-01-01")
        second = entity("second", code="01001", start="2002-01-01", end=None)
        catalog = EntityCatalog(rows=(first, second), metadata={})
        _, issues = make_historical_proposals(catalog, [])
        self.assertTrue(any(issue["code"] == "code_reuse_after_interruption" for issue in issues))

        a = entity("a", start="2000-01-01", end="2001-01-01", end_event="ea")
        b = entity("b", start="2001-01-01", end="2002-01-01", start_event="ea", end_event="eb")
        a_again = entity("a_again", start="2002-01-01", end=None, start_event="eb")
        # Add the reverse event explicitly to create a cycle in the test graph.
        a_again["end_event_uri"] = "ea"
        catalog = EntityCatalog(rows=(a, b, a_again), metadata={})
        _, issues = make_historical_proposals(catalog, [])
        self.assertTrue(any(issue["code"] == "graph_cycle" for issue in issues))


class AcquisitionCacheTests(unittest.TestCase):
    def test_empty_response_is_cached_and_target_hash_is_enforced(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            request = {"kind": "test", "query": "empty"}
            targets = [{"entity": "a"}]
            identity = request_identity(source="osm", endpoint="https://example", request=request, targets=targets, cog_version="cog1")
            raw, manifest_path = cache_paths(root, identity["request_hash"])
            write_json_response(raw, {"elements": []})
            manifest = write_response_manifest(
                manifest_path,
                source="osm",
                endpoint="https://example",
                canonical_request=request,
                targets=targets,
                cog_version="cog1",
                raw_path=raw,
            )
            self.assertTrue(cached_response_is_current(manifest, source="osm", endpoint="https://example", request=request, targets=targets, cog_version="cog1"))
            self.assertFalse(cached_response_is_current(manifest, source="osm", endpoint="https://example", request=request, targets=[{"entity": "b"}], cog_version="cog1"))
            manifest["error"] = "source unavailable"
            self.assertFalse(cached_response_is_current(manifest, source="osm", endpoint="https://example", request=request, targets=targets, cog_version="cog1"))

    def test_error_manifest_negative_cache_ttl(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            request = {"kind": "test", "query": "q"}
            targets = [{"entity": "a"}]
            identity = request_identity(source="osm", endpoint="https://example", request=request, targets=targets, cog_version="cog1")
            raw, manifest_path = cache_paths(root, identity["request_hash"])
            write_response_manifest(
                manifest_path,
                source="osm",
                endpoint="https://example",
                canonical_request=request,
                targets=targets,
                cog_version="cog1",
                raw_path=raw,
                error="boom",
            )
            manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
            self.assertIsNotNone(manifest.get("attempted_at"))
            now = datetime.now(UTC)
            kwargs = {
                "source": "osm",
                "endpoint": "https://example",
                "request": request,
                "targets": targets,
                "cog_version": "cog1",
                "now": now,
            }
            # A freshly stamped error is reused within the TTL.
            self.assertEqual(cached_error_is_fresh(manifest, max_age_seconds=3600, **kwargs), "boom")
            # An error older than the TTL is not reused.
            stale = dict(manifest, attempted_at=(now - timedelta(hours=2)).isoformat())
            self.assertIsNone(cached_error_is_fresh(stale, max_age_seconds=3600, **kwargs))
            self.assertEqual(cached_error_is_fresh(stale, max_age_seconds=3 * 3600, **kwargs), "boom")
            # A non-positive TTL disables the mechanism entirely.
            self.assertIsNone(cached_error_is_fresh(manifest, max_age_seconds=0, **kwargs))
            # A manifest without a parsable timestamp is never reused.
            self.assertIsNone(cached_error_is_fresh(dict(manifest, attempted_at=None), max_age_seconds=3600, **kwargs))
            self.assertIsNone(cached_error_is_fresh(dict(manifest, attempted_at="not-a-date"), max_age_seconds=3600, **kwargs))
            # A different request identity does not match.
            self.assertIsNone(cached_error_is_fresh(manifest, max_age_seconds=3600, **{**kwargs, "targets": [{"entity": "b"}]}))
            # A valid response manifest is not an error.
            self.assertIsNone(cached_error_is_fresh(dict(manifest, error=None), max_age_seconds=3600, **kwargs))


if __name__ == "__main__":
    unittest.main()
