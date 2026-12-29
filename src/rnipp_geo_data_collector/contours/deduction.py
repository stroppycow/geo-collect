"""Deterministic geometric deductions from qualified COG history events.

Only contours already resolved by the assignment engine are used as sources.
A deduction is a new candidate, not an assignment: the normal geometry,
provenance, period, ambiguity and human-decision controls still run afterwards.
The candidate period is the target COG row's period because the deduction is
an assertion about that row; original source periods remain in the derivation
and provenance snapshot.
"""

from __future__ import annotations

import json
from collections import defaultdict
from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from itertools import pairwise
from typing import Any

import duckdb

from .entities import EntityCatalog, validate_catalog
from .model import CANDIDATE_FIELD_NAMES, stable_hash
from .store import sql_string

DERIVED_SOURCE = "cog_deduction"

# Rule identifier carried by the derivation and provenance of deducted
# candidates.  ``associated_predecessor`` is rule R1 of the recursive contour
# plan; the ``*_difference`` rules are R2, the ``*_union`` rules are R3 and
# the recursive Voronoi partition (R4) is produced by the orchestration phase
# before step 16.
RULE_ASSOCIATED_PREDECESSOR = "associated_predecessor"
RULE_RECURSIVE_VORONOI = "recursive_voronoi"

DERIVED_MATCH_METHODS = frozenset(
    {
        "cog_continuity",
        "cog_associated_predecessor",
        "cog_fusion_union",
        "cog_fusion_difference",
        "cog_division_union",
        "cog_division_difference",
        # Rule R4: Voronoi partition of a known target (active or historical)
        # among predecessors without any candidate.  Produced exclusively by
        # the recursive orchestration phase with validated unique OSM seeds
        # and exact coverage; the raw step-09 ``osm_voronoi_approx`` method
        # stays a human-review candidate.
        "cog_osm_voronoi",
    }
)

# Step-09 candidate methods that rules R1/R2 consume or recompute as rule
# evidence.  They never match automatically on their own: acceptance still
# requires the deduction preconditions and the target-period candidate that
# the planner produces.
DEDUCTION_EVIDENCE_METHODS = frozenset(
    {"adminexpress_associated_exact", "adminexpress_difference"}
)

# Step-09 method carrying the Admin Express associated/delegated contour.
ASSOCIATED_EVIDENCE_METHOD = "adminexpress_associated_exact"

# Two rule geometries are considered equivalent when their symmetric
# difference is at most this fraction of their union (rule-consistency check,
# plan R5).
CONSISTENCY_TOLERANCE = 1.0e-6


@dataclass(frozen=True)
class _Event:
    uri: str
    operation: str
    ending: tuple[dict[str, Any], ...]
    starting: tuple[dict[str, Any], ...]
    edges: tuple[tuple[str, str], ...]


@dataclass(frozen=True)
class DeductionSpec:
    spec_id: str
    target_key: str
    event_uri: str
    rule: str
    kind: str
    match_method: str
    base_candidate_id: str | None
    source_candidate_ids: tuple[str, ...]
    source_snapshot: str
    source_hash: str
    derivation: str
    graph_path: str
    source_period: str
    source_start_date: Any
    source_end_date: Any
    approximation: bool
    source_entity_key: str
    coverage_candidate_id: str | None = None


def _missing(value: Any) -> bool:
    return value is None or value == ""


def _date_text(value: Any) -> str:
    if hasattr(value, "isoformat"):
        return str(value.isoformat())[:10]
    return str(value)[:10]


def _target_period(row: Mapping[str, Any]) -> tuple[str, Any, Any] | None:
    start = row.get("start_date")
    end = row.get("end_date")
    if _missing(start):
        return None
    if _missing(end):
        return "current", start, None
    start_text = _date_text(start)
    end_text = _date_text(end)
    return f"{start_text}/{end_text}", start, end


def _event_groups(catalog: EntityCatalog) -> list[_Event]:
    """Group qualified one-to-one, fusion and division events.

    This deliberately mirrors the qualification rules in ``history.py``:
    many-to-many and cross-type events are not evidence for a deduction.
    """

    events: dict[str, dict[str, dict[str, dict[str, Any]]]] = defaultdict(
        lambda: {"ending": {}, "starting": {}}
    )
    for row in catalog.rows:
        if not _missing(row.get("end_event_uri")):
            events[str(row["end_event_uri"])]["ending"][row["entity_key"]] = row
        if not _missing(row.get("start_event_uri")):
            events[str(row["start_event_uri"])]["starting"][row["entity_key"]] = row

    result: list[_Event] = []
    for uri in sorted(events):
        ending = tuple(
            sorted(events[uri]["ending"].values(), key=lambda row: row["entity_key"])
        )
        starting = tuple(
            sorted(events[uri]["starting"].values(), key=lambda row: row["entity_key"])
        )
        if not ending or not starting:
            continue
        if any(
            left.get("entity_type") != right.get("entity_type")
            for left in ending
            for right in starting
        ):
            continue
        if len(ending) == 1 and len(starting) == 1:
            operation = (
                "renaming"
                if ending[0].get("insee_code") != starting[0].get("insee_code")
                else "continuity"
            )
        elif len(ending) == 1:
            operation = "division"
        elif len(starting) == 1:
            operation = "fusion"
        else:
            continue
        edges = tuple(
            sorted(
                (source["entity_key"], target["entity_key"])
                for source in ending
                for target in starting
            )
        )
        result.append(_Event(uri, operation, ending, starting, edges))
    return result


def _ambiguous_keys(catalog: EntityCatalog) -> set[str]:
    """Return rows with duplicate identities or unsafe code reuse."""

    blocked: set[str] = set()
    for issue in validate_catalog(catalog):
        if issue.get("code") not in {"duplicate_global_uri", "duplicate_entity_key"}:
            continue
        for row in catalog.rows:
            if issue.get("entity_uri") in {row.get("entity_uri"), row.get("entity_key")}:
                blocked.add(row["entity_key"])

    by_code: dict[tuple[str, str], list[dict[str, Any]]] = defaultdict(list)
    for row in catalog.rows:
        by_code[(row["registry_key"], row["insee_code"])].append(row)
    for group in by_code.values():
        group.sort(key=lambda row: (_date_text(row["start_date"]), row["entity_key"]))
        for previous, current in pairwise(group):
            previous_end = previous.get("end_date")
            current_start = current.get("start_date")
            if _missing(previous_end) or _missing(current_start):
                continue
            if _date_text(previous_end) != _date_text(current_start):
                blocked.update({previous["entity_key"], current["entity_key"]})
    return blocked


def _cyclic_keys(events: Iterable[_Event]) -> set[str]:
    graph: dict[str, set[str]] = defaultdict(set)
    for event in events:
        for source, target in event.edges:
            graph[source].add(target)

    state: dict[str, int] = {}
    stack: list[str] = []
    cyclic: set[str] = set()

    def visit(key: str) -> None:
        state[key] = 1
        stack.append(key)
        for target in sorted(graph.get(key, set())):
            if state.get(target) == 1:
                cyclic.update(stack[stack.index(target) :])
            elif state.get(target) is None:
                visit(target)
        stack.pop()
        state[key] = 2

    for key in sorted(graph):
        if state.get(key) is None:
            visit(key)
    return cyclic


def _match_method(rule: str, kind: str) -> str:
    if kind == "copy":
        return "cog_continuity"
    if kind == "adopt":
        return "cog_associated_predecessor"
    return {
        "fusion_union": "cog_fusion_union",
        "fusion_difference": "cog_fusion_difference",
        "division_union": "cog_division_union",
        "division_difference": "cog_division_difference",
    }[rule]


def _source_identity(
    candidate: Mapping[str, Any], role: str
) -> dict[str, Any]:
    return {
        "role": role,
        "entity_key": candidate.get("entity_key"),
        "candidate_id": candidate.get("candidate_id"),
        "geometry_hash": candidate.get("geometry_hash"),
        "source_period": candidate.get("source_period"),
        "source_snapshot": candidate.get("source_snapshot"),
        "source_hash": candidate.get("source_hash"),
    }


def _make_spec(
    event: _Event,
    *,
    rule: str,
    kind: str,
    target: Mapping[str, Any],
    sources: list[Mapping[str, Any]],
    base: Mapping[str, Any] | None = None,
    coverage: Mapping[str, Any] | None = None,
    consistency: bool = False,
) -> DeductionSpec | None:
    period = _target_period(target)
    if period is None or not sources:
        return None
    ordered_sources = sorted(
        sources, key=lambda row: (str(row.get("entity_key")), str(row.get("candidate_id")))
    )
    if base is not None:
        identities = [_source_identity(base, "base")] + [
            _source_identity(row, "subtract") for row in ordered_sources
        ]
    else:
        role = {"copy": "copy", "adopt": "adopt"}.get(kind, "union")
        identities = [_source_identity(row, role) for row in ordered_sources]
    source_ids = tuple(sorted(str(row["candidate_id"]) for row in ordered_sources))
    base_id = str(base["candidate_id"]) if base is not None else None
    spec_id = stable_hash(
        {
            "namespace": "cog-deduction-v1",
            "target_key": target["entity_key"],
            "event_uri": event.uri,
            "rule": rule,
            "kind": kind,
            "base_candidate_id": base_id,
            "source_candidate_ids": source_ids,
        }
    )
    source_snapshot = stable_hash(
        {
            "namespace": "cog-deduction-snapshot-v1",
            "event_uri": event.uri,
            "rule": rule,
            "sources": identities,
        }
    )
    source_hash = stable_hash(
        {
            "namespace": "cog-deduction-input-v1",
            "event_uri": event.uri,
            "rule": rule,
            "sources": [
                [identity["candidate_id"], identity["geometry_hash"]]
                for identity in identities
            ],
        }
    )
    source_period, source_start, source_end = period
    derivation_payload: dict[str, Any] = {
        "rule": rule,
        "event_uri": event.uri,
        "target_entity_key": target["entity_key"],
        "target_period": source_period,
        "sources": identities,
    }
    if coverage is not None:
        derivation_payload["coverage_candidate_id"] = str(coverage["candidate_id"])
    if consistency:
        derivation_payload["consistency_check"] = True
    derivation = json.dumps(
        derivation_payload,
        ensure_ascii=False,
        sort_keys=True,
    )
    return DeductionSpec(
        spec_id=spec_id,
        target_key=target["entity_key"],
        event_uri=event.uri,
        rule=rule,
        kind=kind,
        match_method=_match_method(rule, kind),
        base_candidate_id=base_id,
        source_candidate_ids=source_ids,
        source_snapshot=source_snapshot,
        source_hash=source_hash,
        derivation=derivation,
        graph_path=json.dumps(event.edges, ensure_ascii=False),
        source_period=source_period,
        source_start_date=source_start,
        source_end_date=source_end,
        approximation=kind in {"union", "difference"}
        or any(
            bool(row.get("approximation"))
            for row in [*ordered_sources, *([base] if base is not None else [])]
        ),
        source_entity_key="|".join(
            sorted(
                {
                    str(row["entity_key"])
                    for row in [*ordered_sources, *([base] if base is not None else [])]
                }
            )
        ),
        coverage_candidate_id=(
            str(coverage["candidate_id"]) if coverage is not None else None
        ),
    )


def plan_historical_deductions(
    catalog: EntityCatalog,
    candidate_info: Iterable[Mapping[str, Any]],
    resolved: Mapping[str, str],
    *,
    blocked_targets: Iterable[str] = (),
    attempted: Iterable[str] = (),
) -> list[DeductionSpec]:
    """Plan only deductions whose complete inputs are already resolved.

    Rules R1-R3 of the recursive contour plan are planned here: R1 adopts the
    unique Admin Express associated/delegated contour of a direct predecessor
    of an active terminal, R2 computes exact differences from a known parent
    and known siblings, and R3 reconstructs a parent from all of its known
    successors (or a fusion target from all of its known predecessors).
    When a rule reaches an entity that a previous deduction already resolved,
    the spec is planned as a consistency check instead: equivalent geometries
    merge their provenance and divergent ones reach the review queue (R5).
    """

    candidates = [dict(candidate) for candidate in candidate_info]
    by_id = {
        str(candidate["candidate_id"]): candidate
        for candidate in candidates
        if candidate.get("candidate_id") is not None
    }
    known: dict[str, dict[str, Any]] = {}
    for entity_key, candidate_id in resolved.items():
        candidate = by_id.get(str(candidate_id))
        if candidate is not None and candidate.get("entity_key") == entity_key:
            known[entity_key] = candidate

    events = _event_groups(catalog)
    blocked_keys = _ambiguous_keys(catalog) | _cyclic_keys(events)
    blocked_targets_set = set(blocked_targets)
    seen = set(attempted)
    specs: list[DeductionSpec] = []

    def add(
        event: _Event,
        *,
        rule: str,
        kind: str,
        target: Mapping[str, Any],
        sources: list[Mapping[str, Any]],
        base: Mapping[str, Any] | None = None,
        coverage: Mapping[str, Any] | None = None,
    ) -> None:
        target_key = target["entity_key"]
        if target_key in blocked_targets_set:
            return
        if any(spec.target_key == target_key for spec in specs):
            # One deduction per entity per round: the first rule in the
            # deterministic planning order wins; if the entity stays
            # unresolved the later rules are reconsidered in a next round.
            return
        consistency = False
        if target_key in known:
            if known[target_key].get("source") != DERIVED_SOURCE:
                return
            consistency = True
        spec = _make_spec(
            event,
            rule=rule,
            kind=kind,
            target=target,
            sources=sources,
            base=base,
            coverage=coverage,
            consistency=consistency,
        )
        if spec is not None and spec.spec_id not in seen:
            seen.add(spec.spec_id)
            specs.append(spec)

    for event in events:
        event_keys = {row["entity_key"] for row in (*event.ending, *event.starting)}
        if event_keys & blocked_keys:
            continue
        if event.operation in {"continuity", "renaming"}:
            old = event.ending[0]
            new = event.starting[0]
            old_key = old["entity_key"]
            new_key = new["entity_key"]
            if old_key in known and new_key not in known:
                add(
                    event,
                    rule=event.operation,
                    kind="copy",
                    target=new,
                    sources=[known[old_key]],
                )
            elif new_key in known and old_key not in known:
                add(
                    event,
                    rule=event.operation,
                    kind="copy",
                    target=old,
                    sources=[known[new_key]],
                )
            elif old_key in known and new_key in known:
                # R5: both sides are determined.  A copy reaching the side
                # already resolved by a deduction records the agreement
                # instead of silently skipping the entity.
                if known[new_key].get("source") == DERIVED_SOURCE:
                    add(
                        event,
                        rule=event.operation,
                        kind="copy",
                        target=new,
                        sources=[known[old_key]],
                    )
                elif known[old_key].get("source") == DERIVED_SOURCE:
                    add(
                        event,
                        rule=event.operation,
                        kind="copy",
                        target=old,
                        sources=[known[new_key]],
                    )
        elif event.operation == "fusion":
            new = event.starting[0]
            new_key = new["entity_key"]
            old_keys = [row["entity_key"] for row in event.ending]
            if new_key not in known and all(key in known for key in old_keys):
                add(
                    event,
                    rule="fusion_union",
                    kind="union",
                    target=new,
                    sources=[known[key] for key in old_keys],
                )
            elif new_key in known:
                missing = [key for key in old_keys if key not in known]
                if _missing(new.get("end_date")) and _missing(
                    new.get("end_event_uri")
                ):
                    # R1 — the unique Admin Express associated/delegated
                    # contour of a direct predecessor of an active terminal
                    # determines that predecessor without human review.  The
                    # spatial preconditions (valid polygon covered by the
                    # terminal contour) are re-checked when the spec applies.
                    for old in event.ending:
                        old_key = old["entity_key"]
                        if old_key in known:
                            continue
                        evidence: list[Mapping[str, Any]] = [
                            candidate
                            for candidate in candidates
                            if candidate.get("entity_key") == old_key
                            and candidate.get("match_method")
                            == ASSOCIATED_EVIDENCE_METHOD
                            and candidate.get("geometry_present", True) is True
                            and candidate.get("geometry_valid") is not False
                            and candidate.get("status")
                            not in {"incomplete", "invalid"}
                        ]
                        if len(evidence) == 1:
                            add(
                                event,
                                rule=RULE_ASSOCIATED_PREDECESSOR,
                                kind="adopt",
                                target=old,
                                sources=evidence,
                                coverage=known[new_key],
                            )
                if len(missing) == 1:
                    missing_key = missing[0]
                    other_keys = [key for key in old_keys if key != missing_key]
                    if all(key in known for key in other_keys):
                        target = next(
                            row for row in event.ending if row["entity_key"] == missing_key
                        )
                        add(
                            event,
                            rule="fusion_difference",
                            kind="difference",
                            target=target,
                            sources=[known[key] for key in other_keys],
                            base=known[new_key],
                        )
                elif not missing:
                    # R5 — every predecessor is determined.  A difference
                    # from the known target re-derives each predecessor that
                    # a deduction already resolved, and the union re-checks a
                    # derived target; agreement merges provenance, divergence
                    # reaches the review queue.
                    for old in event.ending:
                        old_key = old["entity_key"]
                        if known[old_key].get("source") != DERIVED_SOURCE:
                            continue
                        other_keys = [key for key in old_keys if key != old_key]
                        add(
                            event,
                            rule="fusion_difference",
                            kind="difference",
                            target=old,
                            sources=[known[key] for key in other_keys],
                            base=known[new_key],
                        )
                    if known[new_key].get("source") == DERIVED_SOURCE:
                        add(
                            event,
                            rule="fusion_union",
                            kind="union",
                            target=new,
                            sources=[known[key] for key in old_keys],
                        )
        elif event.operation == "division":
            old = event.ending[0]
            old_key = old["entity_key"]
            new_keys = [row["entity_key"] for row in event.starting]
            if old_key not in known and all(key in known for key in new_keys):
                add(
                    event,
                    rule="division_union",
                    kind="union",
                    target=old,
                    sources=[known[key] for key in new_keys],
                )
            elif old_key in known:
                missing = [key for key in new_keys if key not in known]
                if len(missing) == 1:
                    missing_key = missing[0]
                    other_keys = [key for key in new_keys if key != missing_key]
                    if all(key in known for key in other_keys):
                        target = next(
                            row for row in event.starting if row["entity_key"] == missing_key
                        )
                        add(
                            event,
                            rule="division_difference",
                            kind="difference",
                            target=target,
                            sources=[known[key] for key in other_keys],
                            base=known[old_key],
                        )
                elif not missing:
                    # R5 consistency, as for qualified fusions.
                    for new_row in event.starting:
                        new_key = new_row["entity_key"]
                        if known[new_key].get("source") != DERIVED_SOURCE:
                            continue
                        other_keys = [key for key in new_keys if key != new_key]
                        add(
                            event,
                            rule="division_difference",
                            kind="difference",
                            target=new_row,
                            sources=[known[key] for key in other_keys],
                            base=known[old_key],
                        )
                    if known[old_key].get("source") == DERIVED_SOURCE:
                        add(
                            event,
                            rule="division_union",
                            kind="union",
                            target=old,
                            sources=[known[key] for key in new_keys],
                        )

    return sorted(
        specs,
        key=lambda spec: (spec.target_key, spec.rule, spec.event_uri, spec.spec_id),
    )


def completed_event_uris(
    catalog: EntityCatalog, resolved: Mapping[str, str]
) -> set[str]:
    """Return qualified events whose complete entity frontier is resolved.

    This is used only to remove already-satisfied proposals from the final
    review queue. Ambiguous, cross-type, code-reuse and cyclic events are
    excluded by the same guards used for deduction planning.
    """

    events = _event_groups(catalog)
    blocked = _ambiguous_keys(catalog) | _cyclic_keys(events)
    known = set(resolved)
    return {
        event.uri
        for event in events
        if not ({row["entity_key"] for row in (*event.ending, *event.starting)} & blocked)
        and {row["entity_key"] for row in (*event.ending, *event.starting)} <= known
    }


def apply_historical_deductions(
    connection: duckdb.DuckDBPyConnection,
    specs: Iterable[DeductionSpec],
) -> int:
    """Compute and insert valid polygonal deduction candidates.

    Difference candidates are inserted only when the known parent contour
    covers the union of the known sibling contours, and adopted candidates
    only when the terminal contour covers them.  Invalid or empty results
    are left unresolved rather than being repaired or accepted.

    Rule-consistency check (plan R5): a candidate whose geometry is
    equivalent, within ``CONSISTENCY_TOLERANCE``, to a deduction candidate
    already present for the same entity is not inserted again; the agreeing
    rule is merged into the surviving candidate's derivation instead.  A
    divergent candidate is inserted so the assignment engine routes the
    entity to human review.
    """

    spec_list = list(specs)
    if not spec_list:
        return 0
    connection.execute("DROP TABLE IF EXISTS historical_deduction_specs")
    connection.execute("DROP TABLE IF EXISTS historical_deduction_sources")
    connection.execute("DROP TABLE IF EXISTS historical_deduction_computed")
    connection.execute("DROP TABLE IF EXISTS historical_deduction_consistency")
    connection.execute("DROP TABLE IF EXISTS historical_deduction_evidence")
    connection.execute(
        """
        CREATE TEMPORARY TABLE historical_deduction_specs (
            spec_id VARCHAR,
            target_key VARCHAR,
            event_uri VARCHAR,
            rule VARCHAR,
            kind VARCHAR,
            match_method VARCHAR,
            base_candidate_id VARCHAR,
            coverage_candidate_id VARCHAR,
            source_snapshot VARCHAR,
            source_hash VARCHAR,
            derivation VARCHAR,
            graph_path VARCHAR,
            source_period VARCHAR,
            source_start_date DATE,
            source_end_date DATE,
            approximation BOOLEAN,
            source_entity_key VARCHAR
        )
        """
    )
    connection.execute(
        """
        CREATE TEMPORARY TABLE historical_deduction_sources (
            spec_id VARCHAR,
            source_candidate_id VARCHAR
        )
        """
    )
    try:
        connection.executemany(
            "INSERT INTO historical_deduction_specs VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            [
                (
                    spec.spec_id,
                    spec.target_key,
                    spec.event_uri,
                    spec.rule,
                    spec.kind,
                    spec.match_method,
                    spec.base_candidate_id,
                    spec.coverage_candidate_id,
                    spec.source_snapshot,
                    spec.source_hash,
                    spec.derivation,
                    spec.graph_path,
                    spec.source_period,
                    spec.source_start_date,
                    spec.source_end_date,
                    spec.approximation,
                    spec.source_entity_key,
                )
                for spec in spec_list
            ],
        )
        connection.executemany(
            "INSERT INTO historical_deduction_sources VALUES (?, ?)",
            [
                (spec.spec_id, candidate_id)
                for spec in spec_list
                for candidate_id in spec.source_candidate_ids
            ],
        )
        connection.execute(
            """
            CREATE TEMPORARY TABLE historical_deduction_computed AS
            WITH source_geometries AS (
                SELECT s.spec_id, c.geometry
                FROM historical_deduction_sources s
                JOIN contour_candidates c ON c.candidate_id = s.source_candidate_id
            ), unions AS (
                SELECT spec_id, ST_Union_Agg(geometry) AS geometry
                FROM source_geometries
                GROUP BY spec_id
            ), bases AS (
                SELECT s.spec_id, c.geometry AS geometry
                FROM historical_deduction_specs s
                JOIN contour_candidates c ON c.candidate_id = s.base_candidate_id
                WHERE s.kind = 'difference'
            ), coverages AS (
                SELECT s.spec_id, c.geometry AS geometry
                FROM historical_deduction_specs s
                JOIN contour_candidates c ON c.candidate_id = s.coverage_candidate_id
                WHERE s.kind = 'adopt'
            ), computed AS (
                SELECT
                    s.spec_id,
                    s.target_key,
                    s.kind,
                    CASE
                        WHEN s.kind IN ('copy', 'adopt') THEN (
                            SELECT g.geometry FROM source_geometries g
                            WHERE g.spec_id = s.spec_id LIMIT 1
                        )
                        WHEN s.kind = 'union' THEN ST_CollectionExtract(u.geometry, 3)
                        WHEN s.kind = 'difference' THEN ST_CollectionExtract(
                            ST_Difference(b.geometry, u.geometry), 3
                        )
                    END AS computed_geometry,
                    b.geometry AS base_geometry,
                    u.geometry AS union_geometry,
                    cov.geometry AS coverage_geometry
                FROM historical_deduction_specs s
                LEFT JOIN unions u ON u.spec_id = s.spec_id
                LEFT JOIN bases b ON b.spec_id = s.spec_id
                LEFT JOIN coverages cov ON cov.spec_id = s.spec_id
            )
            SELECT
                spec_id,
                target_key,
                computed_geometry,
                sha256(ST_AsBinary(computed_geometry)) AS geometry_hash
            FROM computed
            WHERE computed_geometry IS NOT NULL
              AND ST_IsValid(computed_geometry)
              AND NOT ST_IsEmpty(computed_geometry)
              AND ST_CRS(computed_geometry) IN ('OGC:CRS84', 'EPSG:4326', '4326')
              AND (
                  (kind = 'copy' AND ST_GeometryType(computed_geometry) IN ('POINT', 'POLYGON', 'MULTIPOLYGON'))
                  OR (kind <> 'copy' AND ST_GeometryType(computed_geometry) IN ('POLYGON', 'MULTIPOLYGON'))
              )
              AND (kind <> 'difference' OR ST_Covers(base_geometry, union_geometry))
              AND (kind <> 'adopt' OR ST_Covers(coverage_geometry, computed_geometry))
            """
        )
        connection.execute(
            f"""
            CREATE TEMPORARY TABLE historical_deduction_consistency AS
            SELECT
                c.spec_id,
                min(e.candidate_id) AS existing_candidate_id,
                c.geometry_hash
            FROM historical_deduction_computed c
            JOIN contour_candidates e
              ON e.source = {sql_string(DERIVED_SOURCE)}
             AND e.entity_key = c.target_key
             AND e.candidate_id IS NOT NULL
             AND e.geometry IS NOT NULL
             AND ST_Area(ST_SymDifference(e.geometry, c.computed_geometry))
                 <= {CONSISTENCY_TOLERANCE!r}
                 * ST_Area(ST_Union(e.geometry, c.computed_geometry))
            GROUP BY c.spec_id, c.geometry_hash
            """
        )
        connection.execute(
            f"""
            CREATE TEMPORARY TABLE historical_deduction_evidence AS
            SELECT
                c.spec_id,
                min(e.candidate_id) AS evidence_candidate_id,
                c.geometry_hash,
                bool_or(
                    ST_Area(ST_SymDifference(e.geometry, c.computed_geometry))
                        <= {CONSISTENCY_TOLERANCE!r}
                        * ST_Area(ST_Union(e.geometry, c.computed_geometry))
                ) AS equivalent
            FROM historical_deduction_computed c
            JOIN historical_deduction_specs s ON s.spec_id = c.spec_id
            JOIN contour_candidates e
              ON e.entity_key = c.target_key
             AND e.match_method = {sql_string("adminexpress_difference")}
             AND e.status NOT IN ('invalid', 'incomplete')
             AND e.candidate_id IS NOT NULL
             AND e.geometry IS NOT NULL
            WHERE s.kind = 'difference'
            GROUP BY c.spec_id, c.geometry_hash
            """
        )
        before_row = connection.execute(
            "SELECT count(*) FROM contour_candidates"
        ).fetchone()
        assert before_row is not None
        before = before_row[0]
        columns = ", ".join(CANDIDATE_FIELD_NAMES)
        select_sql = """
        SELECT
            CAST(NULL AS VARCHAR) AS candidate_id,
            e.entity_uri,
            s.source_entity_key,
            e.entity_type,
            e.cog_row_hash,
            'cog_deduction' AS source,
            'cog_deduction:' || s.spec_id AS source_id,
            s.source_period,
            s.match_method,
            1.0 AS match_score,
            'proposed' AS status,
            c.computed_geometry AS geometry,
            c.geometry_hash AS geometry_hash,
            s.derivation,
            s.graph_path,
            e.entity_key AS review_key,
            e.entity_key,
            s.source_snapshot,
            s.source_hash,
            CAST(NULL AS VARCHAR) AS candidate_hash,
            CAST(NULL AS VARCHAR) AS review_reason,
            s.approximation,
            'cog_deduction:' || s.spec_id AS component_id,
            s.source_start_date,
            s.source_end_date
        FROM historical_deduction_computed c
        JOIN historical_deduction_specs s ON s.spec_id = c.spec_id
        JOIN cog_entities e ON e.entity_key = s.target_key
        WHERE c.spec_id NOT IN (
            SELECT spec_id FROM historical_deduction_consistency
        )
        """
        connection.execute(f"INSERT INTO contour_candidates ({columns}) {select_sql}")
        consistency_rows = connection.execute(
            """
            SELECT
                k.spec_id,
                k.existing_candidate_id,
                k.geometry_hash,
                s.rule,
                s.event_uri
            FROM historical_deduction_consistency k
            JOIN historical_deduction_specs s ON s.spec_id = k.spec_id
            ORDER BY k.spec_id
            """
        ).fetchall()
        for _spec_id, existing_id, geometry_hash, rule, event_uri in consistency_rows:
            _record_rule_consistency(
                connection,
                existing_candidate_id=str(existing_id),
                rule=str(rule),
                event_uri=str(event_uri),
                geometry_hash=str(geometry_hash),
            )
        evidence_rows = connection.execute(
            """
            SELECT
                k.spec_id,
                k.evidence_candidate_id,
                k.geometry_hash,
                k.equivalent
            FROM historical_deduction_evidence k
            ORDER BY k.spec_id
            """
        ).fetchall()
        for spec_id, evidence_id, geometry_hash, equivalent in evidence_rows:
            _record_evidence_check(
                connection,
                spec_id=str(spec_id),
                evidence_candidate_id=str(evidence_id),
                geometry_hash=str(geometry_hash),
                equivalent=bool(equivalent),
            )
        after_row = connection.execute(
            "SELECT count(*) FROM contour_candidates"
        ).fetchone()
        assert after_row is not None
        return after_row[0] - before
    finally:
        connection.execute("DROP TABLE IF EXISTS historical_deduction_sources")
        connection.execute("DROP TABLE IF EXISTS historical_deduction_specs")
        connection.execute("DROP TABLE IF EXISTS historical_deduction_computed")
        connection.execute("DROP TABLE IF EXISTS historical_deduction_consistency")
        connection.execute("DROP TABLE IF EXISTS historical_deduction_evidence")


def _record_rule_consistency(
    connection: duckdb.DuckDBPyConnection,
    *,
    existing_candidate_id: str,
    rule: str,
    event_uri: str,
    geometry_hash: str,
) -> None:
    """Merge an agreeing rule into a surviving candidate's derivation (R5).

    The consistency entry records that another qualified rule independently
    computed an equivalent contour for the same entity.  Derivation is part
    of the candidate identity, so this only ever applies to deduction
    candidates, which no human decision is bound to.
    """

    row = connection.execute(
        "SELECT derivation FROM contour_candidates WHERE candidate_id = ?",
        [existing_candidate_id],
    ).fetchone()
    if row is None or row[0] is None:
        return
    try:
        derivation = json.loads(row[0])
    except (TypeError, ValueError):
        return
    if not isinstance(derivation, dict):
        return
    entries = derivation.get("consistency")
    if isinstance(entries, list):
        entries = [item for item in entries if isinstance(item, dict)]
    else:
        entries = []
    if any(
        item.get("rule") == rule and item.get("event_uri") == event_uri
        for item in entries
    ):
        return
    entries.append(
        {
            "rule": rule,
            "event_uri": event_uri,
            "geometry_hash": geometry_hash,
            "status": "equivalent",
        }
    )
    derivation["consistency"] = entries
    connection.execute(
        "UPDATE contour_candidates SET derivation = ? WHERE candidate_id = ?",
        [
            json.dumps(derivation, ensure_ascii=False, sort_keys=True),
            existing_candidate_id,
        ],
    )


def _record_evidence_check(
    connection: duckdb.DuckDBPyConnection,
    *,
    spec_id: str,
    evidence_candidate_id: str,
    geometry_hash: str,
    equivalent: bool,
) -> None:
    """Record a dynamic difference's agreement with its precomputed evidence.

    Step 09 keeps the precomputed ``adminexpress_difference`` candidate as a
    consistency control for rule R2: the resolution phase recomputes the
    difference dynamically from resolved contours.  The comparison result is
    recorded in the deduction derivation.  It never blocks acceptance: the
    precomputed candidate is a ``current``-period hint that is incompatible
    with the historical target, while the deduction carries the target period
    and was computed under the full coverage and validity guards.
    """

    row = connection.execute(
        "SELECT derivation FROM contour_candidates WHERE source_id = ?",
        [f"cog_deduction:{spec_id}"],
    ).fetchone()
    if row is None or row[0] is None:
        return
    try:
        derivation = json.loads(row[0])
    except (TypeError, ValueError):
        return
    if not isinstance(derivation, dict):
        return
    derivation["evidence_check"] = {
        "evidence_candidate_id": evidence_candidate_id,
        "geometry_hash": geometry_hash,
        "status": "equivalent" if equivalent else "divergent",
    }
    connection.execute(
        "UPDATE contour_candidates SET derivation = ? WHERE source_id = ?",
        [
            json.dumps(derivation, ensure_ascii=False, sort_keys=True),
            f"cog_deduction:{spec_id}",
        ],
    )
