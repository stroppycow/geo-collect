"""Global COG event graph and historical contour proposals (step 17).

An event is evidence of a possible relationship, not proof of territorial
filiation.  Events may group several entity types, but a COG event never
filiates entities of different types: graph edges are restricted to the
same entity type.  In particular, this module never creates the old
``finants × commençants`` edges as automatic geometry deductions.
"""

from __future__ import annotations

import csv
import json
import logging
from collections import defaultdict
from collections.abc import Iterable, Mapping
from dataclasses import dataclass, field
from itertools import pairwise
from pathlib import Path
from typing import Any

import duckdb

from ..metadata import (
    GeoParquetFileMetadata,
    InfoCurrentStoredData,
    StringColumnDataType,
)
from .deduction import DERIVED_SOURCE
from .entities import EntityCatalog, load_entity_catalog, validate_catalog
from .model import CANDIDATE_FIELD_NAMES, DEFAULT_RULES_VERSION, stable_hash
from .reports import write_csv_atomic
from .resolution import (
    _geometry_ok,
    _write_dict_table,
    load_candidate_info,
    validate_candidate_geometries,
)
from .store import register_candidate_parquet, write_candidate_parquet

logger = logging.getLogger(__name__)

PROPOSAL_COLUMNS = (
    "proposal_id",
    "entity_key",
    "entity_uri",
    "cog_row_hash",
    "entity_type",
    "cog_start_date",
    "cog_end_date",
    "event_uri",
    "graph_path",
    "operation",
    "evidence_level",
    "status",
    "successor_frontier",
    "terminal_frontier",
    "required_successor_count",
    "missing_successor_count",
    "candidate_ids",
    "review_key",
    "reason",
    "rules_version",
)


@dataclass(frozen=True)
class EventEdge:
    event_uri: str
    source_key: str
    target_key: str
    operation: str
    qualified: bool


@dataclass
class EventModel:
    edges: list[EventEdge]
    issues: list[dict[str, str]]
    by_source: dict[str, list[EventEdge]]
    rows: dict[str, dict[str, Any]]
    # Cross-type event relations are not graph edges.  They are kept only as
    # unqualified proposal context when an event has no same-type successor.
    context_edges: list[EventEdge] = field(default_factory=list)
    context_by_source: dict[str, list[EventEdge]] = field(default_factory=dict)


def _issue(code: str, message: str, *, entity_uri: str = "", severity: str = "REVUE") -> dict[str, str]:
    return {"severity": severity, "code": code, "entity_uri": entity_uri, "candidate_id": "", "message": message}


def _same_type_operation(
    ending: list[dict[str, Any]],
    starting: list[dict[str, Any]],
) -> tuple[str, bool]:
    """Classify one entity-type slice of a COG event.

    COG events can group communes with department period changes.  The
    department rows describe an administrative consequence of a movement; they
    do not make the commune rows ambiguous and they do not filiate a commune to
    a department.  Qualification is therefore evaluated separately for each
    entity type present on both sides of the event.
    """

    if len(ending) > 1 and len(starting) > 1:
        return "unknown", False
    if len(ending) == 1 and len(starting) == 1:
        return ("renaming" if ending[0]["insee_code"] != starting[0]["insee_code"] else "continuity"), True
    if len(ending) == 1:
        return "division", True
    return "fusion", True


def build_event_model(catalog: EntityCatalog) -> EventModel:
    """Build same-type qualified event edges and flag ambiguous events."""

    rows = {row["entity_key"]: row for row in catalog.rows}
    events: dict[str, dict[str, list[dict[str, Any]]]] = defaultdict(lambda: {"ending": [], "starting": []})
    for row in catalog.rows:
        if row.get("end_event_uri"):
            events[row["end_event_uri"]]["ending"].append(row)
        if row.get("start_event_uri"):
            events[row["start_event_uri"]]["starting"].append(row)

    edges: list[EventEdge] = []
    context_edges: list[EventEdge] = []
    issues: list[dict[str, str]] = []
    for event_uri in sorted(events):
        ending = sorted(events[event_uri]["ending"], key=lambda row: row["entity_key"])
        starting = sorted(events[event_uri]["starting"], key=lambda row: row["entity_key"])
        if not ending or not starting:
            issues.append(_issue("event_rupture", f"Event {event_uri} has only one side", entity_uri=event_uri))
            continue

        ending_by_type: dict[str, list[dict[str, Any]]] = defaultdict(list)
        starting_by_type: dict[str, list[dict[str, Any]]] = defaultdict(list)
        for row in ending:
            ending_by_type[row["entity_type"]].append(row)
        for row in starting:
            starting_by_type[row["entity_type"]].append(row)

        operations: dict[str, tuple[str, bool]] = {}
        for entity_type in sorted(ending_by_type.keys() & starting_by_type.keys()):
            operation, qualified = _same_type_operation(
                ending_by_type[entity_type],
                starting_by_type[entity_type],
            )
            operations[entity_type] = (operation, qualified)
            if not qualified:
                issues.append(
                    _issue(
                        "ambiguous_event",
                        f"Many-to-many {entity_type} event {event_uri} requires qualification",
                        entity_uri=event_uri,
                    )
                )

        entity_types = set(ending_by_type) | set(starting_by_type)
        if len(entity_types) > 1:
            issues.append(
                _issue(
                    "inter_type_event",
                    f"Cross-type event {event_uri} is not an automatic filiation",
                    entity_uri=event_uri,
                )
            )
            context_operation = "unknown" if len(ending) > 1 and len(starting) > 1 else "changement_de_statut"
            for source in ending:
                for target in starting:
                    if source["entity_type"] != target["entity_type"]:
                        context_edges.append(
                            EventEdge(
                                event_uri,
                                source["entity_key"],
                                target["entity_key"],
                                context_operation,
                                False,
                            )
                        )
            if not operations and context_operation == "unknown":
                issues.append(
                    _issue(
                        "ambiguous_event",
                        f"Many-to-many event {event_uri} requires qualification",
                        entity_uri=event_uri,
                    )
                )

        # Only same-type endpoints can filiate.  A department period change
        # grouped with a commune movement therefore leaves the commune edge
        # intact without creating a commune-to-department graph edge.
        for source in ending:
            classified = operations.get(source["entity_type"])
            if classified is None:
                continue
            operation, qualified = classified
            for target in starting:
                if target["entity_type"] == source["entity_type"]:
                    edges.append(EventEdge(event_uri, source["entity_key"], target["entity_key"], operation, qualified))

    # Detect code reuse, overlaps and cycles without using codes as proof.
    by_code: dict[tuple[str, str], list[dict[str, Any]]] = defaultdict(list)
    for row in catalog.rows:
        by_code[(row["registry_key"], row["insee_code"])].append(row)
    for (registry_key, code), group in sorted(by_code.items()):
        group.sort(key=lambda row: (row["start_date"] or "", row["entity_key"]))
        for previous, current in pairwise(group):
            previous_end = previous.get("end_date")
            current_start = current.get("start_date")
            if previous_end is not None and current_start is not None and previous_end < current_start:
                issues.append(_issue("code_reuse_after_interruption", f"INSEE code {code} is reused after an interruption", entity_uri=current["entity_uri"]))
            elif previous_end is not None and current_start is not None and previous_end > current_start:
                issues.append(_issue("code_period_overlap", f"INSEE code {code} has overlapping rows", entity_uri=current["entity_uri"]))

    by_source: dict[str, list[EventEdge]] = defaultdict(list)
    for edge in edges:
        by_source[edge.source_key].append(edge)
    context_by_source: dict[str, list[EventEdge]] = defaultdict(list)
    for edge in context_edges:
        context_by_source[edge.source_key].append(edge)
    # Cycle detection on the directed graph.  Cross-product edges are not used
    # to infer anything; they are only traversed to warn about ambiguous input.
    visiting: set[str] = set()
    visited: set[str] = set()

    def visit(key: str, path: list[str]) -> None:
        if key in visiting:
            issues.append(_issue("graph_cycle", "Cycle detected in COG event graph: " + " -> ".join(path + [key]), entity_uri=key))
            return
        if key in visited:
            return
        visiting.add(key)
        for edge in by_source.get(key, []):
            visit(edge.target_key, path + [key])
        visiting.remove(key)
        visited.add(key)

    for key in sorted(rows):
        visit(key, [])
    issues.extend(validate_catalog(catalog))
    # Stable de-duplication of identical diagnostics.
    unique = {(row["severity"], row["code"], row["entity_uri"], row["message"]): row for row in issues}
    return EventModel(
        edges,
        [unique[key] for key in sorted(unique)],
        dict(by_source),
        rows,
        context_edges,
        dict(context_by_source),
    )


def _geometry_available(candidate_rows: list[dict[str, Any]]) -> bool:
    return any(_geometry_ok(candidate) for candidate in candidate_rows)


def _is_commune_fusion(
    row: Mapping[str, Any],
    direct_edges: list[EventEdge],
    model: EventModel,
) -> bool:
    """Whether an event is a qualified fusion inside the French communes.

    A fusion does not make the new commune's geometry a valid contour for
    each former commune.  The French candidate builder can instead provide
    an exact associated contour or a difference against the associated
    contours.  Keep those source candidates attached to the former commune;
    never turn the successor's complete geometry into a graph proposal.
    """

    return bool(
        direct_edges
        and row.get("registry_key") == "insee_communes"
        and direct_edges[0].operation == "fusion"
        and all(
            model.rows[edge.target_key].get("registry_key") == "insee_communes"
            for edge in direct_edges
        )
    )


def _is_partition_candidate(candidate: Mapping[str, Any]) -> bool:
    return candidate.get("match_method") in {
        "partition_validated",
        "partition_candidate",
    }


def _is_former_colony_commune(row: Mapping[str, Any]) -> bool:
    """Identify the COG commune rows covered by the three protectorates."""

    return bool(
        row.get("registry_key") == "insee_communes"
        and row.get("location_typology") in {"algerie", "maroc", "tunisie"}
    )


def _frontier_row(row: Mapping[str, Any], candidates: list[dict[str, Any]]) -> dict[str, Any]:
    return {
        "entity_key": row["entity_key"],
        "entity_uri": row["entity_uri"],
        "entity_type": row["entity_type"],
        "insee_code": row["insee_code"],
        "start_date": row.get("start_date"),
        "end_date": row.get("end_date"),
        "geometry_available": _geometry_available(candidates),
        "candidate_ids": sorted(str(candidate["candidate_id"]) for candidate in candidates if candidate.get("candidate_id") is not None),
        "candidate_hashes": sorted(
            str(candidate["candidate_hash"])
            for candidate in candidates
            if candidate.get("candidate_hash") is not None
        ),
    }


def _paths(model: EventModel, start_key: str, limit: int = 500) -> tuple[list[list[str]], list[str], bool]:
    """Return simple qualified paths, terminal keys and whether a cycle exists."""

    paths: list[list[str]] = []
    terminals: set[str] = set()
    cycle = False

    def walk(key: str, path: list[str]) -> None:
        nonlocal cycle
        if len(paths) >= limit:
            return
        outgoing = [edge for edge in model.by_source.get(key, []) if edge.qualified]
        if not outgoing:
            if len(path) > 1:
                terminals.add(key)
                paths.append(path)
            return
        for edge in outgoing:
            if edge.target_key in path:
                cycle = True
                continue
            walk(edge.target_key, path + [edge.target_key])

    walk(start_key, [start_key])
    return paths, sorted(terminals), cycle


def make_historical_proposals(
    catalog: EntityCatalog,
    candidate_info: Iterable[Mapping[str, Any]],
    *,
    rules_version: str = DEFAULT_RULES_VERSION,
    resolved: Mapping[str, str] | None = None,
) -> tuple[list[dict[str, Any]], list[dict[str, str]]]:
    """Create proposals with complete direct and terminal successor frontiers.

    French commune fusions and source partitions reuse candidates attached to
    the historical entity itself; event-only proposals retain successor
    frontiers for human review.  ``resolved`` maps the entity keys whose
    contour the assignment engine already settled — by an automatic deduction
    rule or by an exact human decision; their proposals are marked
    ``resolved`` and never re-enter the review queue.
    """

    model = build_event_model(catalog)
    candidates_by_entity: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for candidate in candidate_info:
        # Graph clones and automatic deductions are not review evidence for
        # another historical proposal.  They must not make a frontier look
        # complete or be cloned into a new annotation case.
        if candidate.get("source") in {"cog_graph", DERIVED_SOURCE}:
            continue
        if candidate.get("entity_key"):
            candidates_by_entity[candidate["entity_key"]].append(dict(candidate))
    proposals: list[dict[str, Any]] = []
    issues = list(model.issues)
    for entity_key in sorted(model.rows):
        row = model.rows[entity_key]
        if row.get("end_date") is None:
            continue
        outgoing = model.by_source.get(entity_key, [])
        context_outgoing = model.context_by_source.get(entity_key, [])
        event_uris = sorted(
            {edge.event_uri for edge in outgoing}
            | {edge.event_uri for edge in context_outgoing}
        )
        if not event_uris:
            event_uris = [None]
        for event_uri in event_uris:
            direct_edges = [edge for edge in outgoing if edge.event_uri == event_uri]
            if not direct_edges:
                # Cross-type relations never become graph edges.  They are only
                # proposal context for a historical entity that has no
                # same-type successor in the event.
                direct_edges = [edge for edge in context_outgoing if edge.event_uri == event_uri]
            direct_keys = sorted({edge.target_key for edge in direct_edges})
            commune_fusion = _is_commune_fusion(row, direct_edges, model)
            direct_candidates = [
                candidate
                for candidate in candidates_by_entity.get(entity_key, [])
                if candidate.get("source") != "cog_graph"
            ]
            partition_candidates = [
                candidate
                for candidate in direct_candidates
                if row.get("registry_key") == "insee_communes"
                and _is_partition_candidate(candidate)
            ]
            former_colony_commune = bool(
                _is_former_colony_commune(row)
                and direct_edges
                and direct_edges[0].operation not in {"renaming", "continuity"}
            )
            source_based = bool(
                commune_fusion
                or (
                    direct_edges
                    and (partition_candidates or former_colony_commune)
                )
            )
            # Graph-derived candidates are excluded here as well as in
            # materialize.py: a historical entity must never inherit its own
            # graph clone as evidence for another proposal.  For a commune
            # partition, use only that source-specific partition; for a
            # French fusion, retain all of its direct source alternatives.
            # Non-commune partitions keep the legacy event-only behavior.
            if commune_fusion:
                source_candidates = direct_candidates
            elif source_based:
                source_candidates = partition_candidates
            else:
                source_candidates = []
            source_candidate_ids = sorted(
                {
                    candidate_id
                    for candidate in source_candidates
                    if (candidate_id := candidate.get("candidate_id"))
                }
            )
            paths, terminals, cycle = _paths(model, entity_key)
            direct_frontier = [
                _frontier_row(model.rows[key], candidates_by_entity.get(key, []))
                for key in direct_keys
            ]
            terminal_frontier = [
                _frontier_row(model.rows[key], candidates_by_entity.get(key, []))
                for key in terminals
            ]
            required_keys = set(direct_keys) | set(terminals)
            missing = sorted(
                key for key in required_keys if not _geometry_available(candidates_by_entity.get(key, []))
            )
            if not direct_keys:
                operation = "no_successor"
                status = "incomplete"
                reason = "no successor event; no geometry deduction is allowed"
            else:
                operation = direct_edges[0].operation
                if source_based and not _geometry_available(source_candidates):
                    # The successor's full contour is not a fallback for an
                    # unknown historical shape.  Leave the case visible, but
                    # incomplete until a source-specific candidate exists.
                    status = "incomplete"
                    reason = (
                        "no valid source contour candidate for the former commune"
                        if row.get("entity_type") == "communes"
                        else "no valid source contour candidate for the historical entity"
                    )
                elif any(not edge.qualified for edge in direct_edges):
                    status = "needs_review"
                    reason = "event is ambiguous or crosses entity types"
                elif missing:
                    status = "incomplete"
                    reason = "required successor geometry is missing"
                elif cycle:
                    status = "needs_review"
                    reason = "cycle in historical graph"
                else:
                    # Fusion/division/renaming are proposals, never automatic
                    # final contours, even when every geometry is present.
                    status = "needs_review"
                    reason = "historical filiation requires human review"
            if entity_key in (resolved or {}):
                # Step 16 settled this entity's contour through an automatic
                # deduction rule or an exact human decision.  The historical
                # question is satisfied: keep the proposal for traceability,
                # but never re-open it for review.
                status = "resolved"
                reason = "contour already resolved by rule or human decision"
            if source_based:
                # These IDs belong to the historical entity itself.  In
                # particular, adminexpress_difference is the new commune
                # minus the associated commune(s), and a partition candidate
                # is the validated Voronoi cell, not the country contour.
                candidate_ids = source_candidate_ids
            else:
                candidate_ids = sorted(
                    {
                        candidate_id
                        for key in required_keys
                        for candidate in candidates_by_entity.get(key, [])
                        if (candidate_id := candidate.get("candidate_id"))
                    }
                )
            proposal = {
                # The complete proposal body is hashed below.  In
                # particular, a changed successor frontier or a newly missing
                # geometry must change the identity of the proposal and of
                # any human decision bound to it.
                "proposal_id": "",
                "entity_key": entity_key,
                "entity_uri": row["entity_uri"],
                "cog_row_hash": row["cog_row_hash"],
                "entity_type": row["entity_type"],
                "cog_start_date": row.get("start_date"),
                "cog_end_date": row.get("end_date"),
                "event_uri": event_uri,
                "graph_path": json.dumps(paths, ensure_ascii=False, sort_keys=True),
                "operation": operation,
                "evidence_level": (
                    "commune_fusion_source"
                    if commune_fusion
                    else "partition_source"
                    if source_based
                    else "event_only" if direct_edges else "none"
                ),
                "status": status,
                "successor_frontier": json.dumps(direct_frontier, ensure_ascii=False, sort_keys=True, default=str),
                "terminal_frontier": json.dumps(terminal_frontier, ensure_ascii=False, sort_keys=True, default=str),
                "required_successor_count": len(required_keys),
                "missing_successor_count": len(missing),
                "candidate_ids": json.dumps(candidate_ids, ensure_ascii=False),
                "review_key": entity_key,
                "reason": reason,
                "rules_version": rules_version,
            }
            proposal["proposal_id"] = stable_hash(
                {
                    "namespace": "historical-contour-proposal-v2",
                    "proposal": {
                        key: value
                        for key, value in proposal.items()
                        if key != "proposal_id"
                    },
                }
            )
            proposals.append(proposal)
            if status in {"incomplete", "needs_review"}:
                issues.append(
                    _issue(
                        "incomplete_historical_proposal" if status == "incomplete" else "historical_proposal_review",
                        reason,
                        entity_uri=row["entity_uri"],
                    )
                )
    proposals.sort(key=lambda row: (row["entity_key"], row["event_uri"] or "", row["proposal_id"]))
    return proposals, issues


def _add_graph_candidates(
    connection: duckdb.DuckDBPyConnection,
    current_stored_data: InfoCurrentStoredData,
    output_dir: Path,
    proposals: list[dict[str, Any]],
) -> None:
    """Attach event-only proposal successors as review-only target candidates.

    Source-based fusion/partition proposals already have direct candidates and
    deliberately do not create graph clones.
    """

    # A standalone step-17 invocation may have created a view from Parquet;
    # materialize it before applying the idempotent graph-candidate update.
    views = {row[0] for row in connection.execute("SELECT view_name FROM duckdb_views()").fetchall()}
    if "contour_candidates" in views:
        connection.execute("ALTER VIEW contour_candidates RENAME TO contour_candidates_source")
        connection.execute("CREATE TEMPORARY TABLE contour_candidates AS SELECT * FROM contour_candidates_source")
        connection.execute("DROP VIEW contour_candidates_source")
    connection.execute("DELETE FROM contour_candidates WHERE source = 'cog_graph'")
    derived_entities = {
        row[0]
        for row in connection.execute(
            "SELECT DISTINCT entity_key FROM contour_candidates WHERE source = ?",
            [DERIVED_SOURCE],
        ).fetchall()
    }
    connection.execute("DROP TABLE IF EXISTS historical_proposal_candidate_links")
    connection.execute(
        """
        CREATE TEMPORARY TABLE historical_proposal_candidate_links (
            proposal_id VARCHAR,
            entity_key VARCHAR,
            entity_uri VARCHAR,
            cog_row_hash VARCHAR,
            entity_type VARCHAR,
            source_candidate_id VARCHAR
        )
        """
    )
    links: list[tuple[str, ...]] = []
    for proposal in proposals:
        if proposal.get("entity_key") in derived_entities:
            # A deduction is already the selected automatic evidence for this
            # row; a graph clone would only recreate an artificial alternative.
            continue
        if proposal.get("evidence_level") in {
            "commune_fusion_source",
            "partition_source",
        }:
            # The source candidates are already bound to the historical
            # entity.  Cloning a successor geometry here would create a second,
            # contradictory alternative (country/successor versus source cell).
            continue
        for source_candidate_id in json.loads(proposal.get("candidate_ids") or "[]"):
            links.append(
                (
                    proposal["proposal_id"],
                    proposal["entity_key"],
                    proposal["entity_uri"],
                    proposal["cog_row_hash"],
                    proposal["entity_type"],
                    source_candidate_id,
                )
            )
    if links:
        connection.executemany(
            "INSERT INTO historical_proposal_candidate_links VALUES (?, ?, ?, ?, ?, ?)",
            links,
        )
        columns = ", ".join(CANDIDATE_FIELD_NAMES)
        select_sql = """
        WITH identified AS (
            SELECT
                sha256(concat_ws('|', 'graph-candidate-v2', l.entity_key, l.proposal_id, c.candidate_id, p.status, p.successor_frontier, p.terminal_frontier, p.missing_successor_count, p.graph_path, p.operation, p.rules_version)) AS candidate_id,
                l.entity_uri,
                c.source_entity_key,
                l.entity_type,
                l.cog_row_hash,
                'cog_graph' AS source,
                'graph:' || l.proposal_id || ':' || c.candidate_id AS source_id,
                c.source_period,
                'graph_' || p.operation AS match_method,
                0.0 AS match_score,
                CASE WHEN p.status = 'incomplete' THEN 'incomplete' ELSE 'needs_review' END AS status,
                c.geometry,
                c.geometry_hash,
                'historical_graph_proposal' AS derivation,
                p.graph_path,
                l.entity_key AS review_key,
                l.entity_key AS entity_key,
                c.source_snapshot,
                c.source_hash,
                CAST(NULL AS VARCHAR) AS candidate_hash,
                p.reason AS review_reason,
                true AS approximation,
                c.component_id,
                c.source_start_date,
                c.source_end_date
            FROM historical_proposal_candidate_links l
            JOIN contour_candidates c ON c.candidate_id = l.source_candidate_id
            JOIN historical_contour_proposals p ON p.proposal_id = l.proposal_id
        )
        SELECT
            candidate_id,
            entity_uri,
            source_entity_key,
            entity_type,
            cog_row_hash,
            source,
            source_id,
            source_period,
            match_method,
            match_score,
            status,
            geometry,
            geometry_hash,
            derivation,
            graph_path,
            review_key,
            entity_key,
            source_snapshot,
            source_hash,
            sha256(concat_ws('|', candidate_id, source_snapshot, source_hash, geometry_hash, match_method, derivation, graph_path, status, review_reason, approximation)) AS candidate_hash,
            review_reason,
            approximation,
            component_id,
            source_start_date,
            source_end_date
        FROM identified
        """
        connection.execute(
            f"INSERT INTO contour_candidates ({columns}) {select_sql}"
        )
    validate_candidate_geometries(connection)
    candidate_path = write_candidate_parquet(
        connection, output_dir / "contour_candidates.parquet", "contour_candidates"
    )
    register_candidate_parquet(current_stored_data, "contour_candidates", candidate_path)


def _ensure_candidate_table(
    connection: duckdb.DuckDBPyConnection,
    current_stored_data: InfoCurrentStoredData,
) -> None:
    tables = {row[0] for row in connection.execute("SELECT table_name FROM duckdb_tables()").fetchall()}
    views = {row[0] for row in connection.execute("SELECT view_name FROM duckdb_views()").fetchall()}
    if "contour_candidates" in tables or "contour_candidates" in views:
        return
    metadata = current_stored_data.get_data("contour_candidates")
    if not isinstance(metadata, GeoParquetFileMetadata):
        raise TypeError("contour_candidates registry entry is not GeoParquet")
    path = str(metadata.path.resolve()).replace("'", "''")
    connection.execute(f"CREATE TEMPORARY VIEW contour_candidates AS SELECT * FROM read_parquet('{path}')")


def _resolved_entity_keys(
    duckdb_connection: duckdb.DuckDBPyConnection,
    current_stored_data: InfoCurrentStoredData,
) -> dict[str, str]:
    """Return entity_key -> candidate_id for the entities step 16 settled.

    Step 17 must not re-open a review question the assignment engine already
    settled: a historical entity whose contour was accepted — by an automatic
    deduction rule or by an exact human decision — has no unresolved frontier
    left.  A standalone step-17 run without registered assignments simply
    keeps every proposal under review.
    """

    metadata = current_stored_data.data.get("contour_assignments")
    if not isinstance(metadata, GeoParquetFileMetadata) or not metadata.path.is_file():
        return {}
    path = str(metadata.path.resolve()).replace("'", "''")
    rows = duckdb_connection.execute(
        f"""
        SELECT entity_key, candidate_id
        FROM read_parquet('{path}')
        WHERE decision IN ('auto_accept', 'human_accept')
        """
    ).fetchall()
    return {
        str(entity_key): str(candidate_id)
        for entity_key, candidate_id in rows
        if entity_key and candidate_id
    }


def build_historical_contour_proposals(
    duckdb_connection: duckdb.DuckDBPyConnection,
    current_stored_data: InfoCurrentStoredData,
    output_dir: Path,
    *,
    rules_version: str = DEFAULT_RULES_VERSION,
) -> Path:
    """Step 17 — write graph proposals and merge them into review reports."""

    output_dir.mkdir(parents=True, exist_ok=True)
    _ensure_candidate_table(duckdb_connection, current_stored_data)
    catalog = load_entity_catalog(duckdb_connection, current_stored_data)
    candidate_info = load_candidate_info(duckdb_connection)
    resolved = _resolved_entity_keys(duckdb_connection, current_stored_data)
    proposals, issues = make_historical_proposals(
        catalog, candidate_info, rules_version=rules_version, resolved=resolved
    )
    proposal_path = output_dir / "historical_contour_proposals.parquet"
    _write_dict_table(duckdb_connection, "historical_contour_proposals", PROPOSAL_COLUMNS, proposals, proposal_path)
    metadata = GeoParquetFileMetadata(
        path=proposal_path,
        colnames=[StringColumnDataType(name=column) for column in PROPOSAL_COLUMNS],
    )
    if "historical_contour_proposals" in current_stored_data.data:
        current_stored_data.replace_data(key="historical_contour_proposals", value=metadata)
    else:
        current_stored_data.add_data(key="historical_contour_proposals", value=metadata)

    _add_graph_candidates(
        duckdb_connection, current_stored_data, output_dir, proposals
    )

    # Merge, rather than replace, the step-16 review queue and quality report.
    review_path = output_dir.parent / "16_processing" / "review_queue.csv"
    existing_review: list[dict[str, str]] = []
    if review_path.is_file():
        with review_path.open(encoding="utf-8", newline="") as stream:
            existing_review = list(csv.DictReader(stream))
    for proposal in proposals:
        if proposal["status"] not in {"incomplete", "needs_review"}:
            continue
        existing_review.append(
            {
                "entity_key": proposal["entity_key"],
                "entity_uri": proposal["entity_uri"],
                "cog_row_hash": proposal["cog_row_hash"],
                "candidate_id": "",
                "candidate_hash": "",
                "review_key": proposal["proposal_id"],
                "reason": f"{proposal['operation']}: {proposal['reason']}",
            }
        )
    review_fields = ["entity_key", "entity_uri", "cog_row_hash", "candidate_id", "candidate_hash", "review_key", "reason"]
    unique_review = {
        (row.get("entity_key"), row.get("candidate_id"), row.get("review_key"), row.get("reason")): row
        for row in existing_review
    }
    write_csv_atomic(output_dir / "review_queue.csv", review_fields, [unique_review[key] for key in sorted(unique_review, key=lambda key: tuple(str(part) for part in key))])

    quality_path = output_dir.parent / "16_processing" / "quality_report.csv"
    existing_quality: list[dict[str, str]] = []
    if quality_path.is_file():
        with quality_path.open(encoding="utf-8", newline="") as stream:
            existing_quality = list(csv.DictReader(stream))
    existing_quality.extend(issues)
    quality_fields = ["severity", "code", "entity_uri", "candidate_id", "message"]
    unique_quality = {(row.get("severity"), row.get("code"), row.get("entity_uri"), row.get("candidate_id"), row.get("message")): row for row in existing_quality}
    write_csv_atomic(output_dir / "quality_report.csv", quality_fields, [unique_quality[key] for key in sorted(unique_quality, key=lambda key: tuple(str(part) for part in key))])
    logger.info("Historical contour proposals: %d rows written to %s", len(proposals), proposal_path)
    return proposal_path
