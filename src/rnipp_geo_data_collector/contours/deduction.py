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
import re
import unicodedata
from collections import defaultdict
from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from datetime import date, datetime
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
# before step 16.  ``department_commune_union`` is rule R6: a historical
# metropolitan department contour derived from the union of its member
# communes, planned once the event-driven rules R0–R5 stayed unresolved.
RULE_ASSOCIATED_PREDECESSOR = "associated_predecessor"
RULE_RECURSIVE_VORONOI = "recursive_voronoi"
RULE_CADASTRE_PARTITION = "cadastre_partition"
RULE_DEPARTMENT_COMMUNE_UNION = "department_commune_union"
RULE_TERRITORY_EXCHANGE = "territory_exchange"
RULE_REINSTATED_COMMUNE = "reinstated_commune"
RULE_SHARED_TERRITORY = "shared_territory"
SHARED_TERRITORY_METHOD = "cog_shared_territory"

# Words opening a toponymic complement ("Pretz" -> "Pretz-en-Argonne").  Any
# other addition may name a second commune ("Nonsard" -> "Nonsard-Lamarche").
_NAME_COMPLEMENT_WORDS = frozenset(
    {"en", "sur", "sous", "les", "lez", "pres", "de", "du", "des", "d", "aux"}
)

# Candidate method of rule R6.  It is an exact derived method like R1–R4, but
# the assignment engine gives it precedence over competing review-grade
# candidates (fuzzy, graph clones, unvalidated partitions) of the same
# historical department row.
DEPARTMENT_COMMUNE_UNION_METHOD = "cog_department_commune_union"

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
        # and exact coverage.  Its step-09 counterpart for active targets is
        # the ``osm_voronoi_approx`` direct candidate.
        "cog_osm_voronoi",
        # Rule R4 again, with the surveyed cadastral prefixes instead of seeds.
        "cog_cadastre_partition",
        # The same communes before and after an exchange of territory: the
        # later contour is copied back as an approximation, because the COG
        # does not describe the exchanged area.
        "cog_territory_exchange",
        # A commune absorbed then re-established: its later contour is copied
        # back as an approximation of the one it had before the absorption.
        "cog_reinstated_commune",
        # Communes before a many-to-many event that split a suppressed commune
        # or created one from parts of its neighbours: an estimate that
        # conserves the territory, produced by step 09b only.
        SHARED_TERRITORY_METHOD,
        # Rule R6: union of the resolved member-commune contours of a
        # historical metropolitan department row (COG ``parent_uri``
        # membership completed through the commune successor frontier).
        DEPARTMENT_COMMUNE_UNION_METHOD,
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
# Derivation of an associated contour already completed by step 09 with the
# communes its entity had absorbed.
COMPLETED_ASSOCIATED_DERIVATION = "adminexpress_associated_with_absorbed_communes"

# Two rule geometries are considered equivalent when their symmetric
# difference is at most this fraction of their union (rule-consistency check,
# plan R5).
CONSISTENCY_TOLERANCE = 1.0e-6

# The surveyed Admin Express contours of all the predecessors of a commune may
# leave a sliver of the merged commune uncovered (polder, coastline).  Below
# this fraction of the merged commune, the difference rule (R2) agrees with
# the adopted contours (R1), which are kept.
ASSOCIATED_GAP_TOLERANCE = 0.01


@dataclass(frozen=True)
class _Event:
    uri: str
    operation: str
    ending: tuple[dict[str, Any], ...]
    starting: tuple[dict[str, Any], ...]
    edges: tuple[tuple[str, str], ...]
    # Only the communes of a cross-type event are described here.
    partial: bool = False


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
    # Rule R6 inserts review evidence for incomplete membership: the union
    # of the available terminals is exported with status ``incomplete`` so it
    # never reaches automatic acceptance, and ``review_reason`` names the
    # missing branches in the quality report.
    status: str = "proposed"
    review_reason: str | None = None


# Registries where a one-to-one event does not prove an unchanged territory:
# the COG links Serbia (1943) to Yugoslavia (1945) alone.
_FOREIGN_REGISTRY_KEYS = frozenset(
    {"insee_pays", "insee_territoire", "insee_collectivites_outremer"}
)


def _contradicted_foreign_copy(
    catalog: EntityCatalog,
    known: Mapping[str, Mapping[str, Any]],
    source: Mapping[str, Any],
    target: Mapping[str, Any],
) -> bool:
    """Whether a namesake of the target disproves a copy of the source.

    When a foreign event changes the label, another row bearing the target's
    label with its own sourced contour tells what that name covers.  If this
    contour is not the source's, the copy is refused and the row is reviewed.
    """

    label = target.get("label")
    if (
        target.get("registry_key") not in _FOREIGN_REGISTRY_KEYS
        or not label
        or label == source.get("label")
    ):
        return False
    source_hash = known[source["entity_key"]].get("geometry_hash")
    return any(
        row.get("label") == label
        and row.get("registry_key") in _FOREIGN_REGISTRY_KEYS
        and row["entity_key"] in known
        and known[row["entity_key"]].get("source") != DERIVED_SOURCE
        and known[row["entity_key"]].get("geometry_hash") != source_hash
        for row in catalog.rows
    )


def _missing(value: Any) -> bool:
    return value is None or value == ""


def _date_text(value: Any) -> str:
    if hasattr(value, "isoformat"):
        return str(value.isoformat())[:10]
    return str(value)[:10]


def _as_date(value: Any) -> date | None:
    if value is None or value == "":
        return None
    if isinstance(value, datetime):
        return value.date()
    if isinstance(value, date):
        return value
    try:
        return date.fromisoformat(str(value)[:10])
    except ValueError:
        return None


def _is_metropolitan(value: Any) -> bool:
    """Whether a COG department row is flagged metropolitan France.

    The production registry types ``is_france_metropolitaine`` as BOOLEAN;
    the string form is accepted defensively so a text-typed input cannot
    silently widen or shrink the rule R6 scope.
    """

    if isinstance(value, bool):
        return value
    if value is None:
        return False
    return str(value).strip().lower() in {"true", "t", "1", "oui"}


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
    many-to-many and cross-type events are not evidence for a deduction, with
    two exceptions limited to communes:

    - a commune changing department shares its event with the departments; its
      one-to-one link under an unchanged name is kept;
    - when exactly the same communes (code and name) end and start, the event
      is an ``exchange`` of territory linking each commune to itself, including
      across a department boundary.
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
        partial = any(
            left.get("entity_type") != right.get("entity_type")
            for left in ending
            for right in starting
        )
        if partial:
            ending = tuple(r for r in ending if r.get("entity_type") == "communes")
            starting = tuple(r for r in starting if r.get("entity_type") == "communes")
            moved = (
                len(ending) == len(starting) == 1
                and ending[0].get("label")
                and ending[0].get("label") == starting[0].get("label")
            )
            exchanged = len(ending) > 1 and _same_communes(ending, starting)
            if not moved and not exchanged:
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
        elif _same_communes(ending, starting):
            operation = "exchange"
        else:
            continue
        edges = tuple(
            sorted(
                (source["entity_key"], target["entity_key"])
                for source in ending
                for target in starting
                if operation != "exchange"
                or source.get("insee_code") == target.get("insee_code")
            )
        )
        result.append(_Event(uri, operation, ending, starting, edges, partial))
    return result


def _same_communes(
    ending: Iterable[Mapping[str, Any]], starting: Iterable[Mapping[str, Any]]
) -> bool:
    """Whether the same communes, by code and name, end and start."""

    before, after = (
        [(row.get("insee_code"), row.get("label")) for row in rows]
        for rows in (ending, starting)
    )
    return (
        all(row.get("entity_type") == "communes" for row in (*ending, *starting))
        and all(code and label for code, label in before)
        and len({code for code, _ in before}) == len(before)
        and sorted(before) == sorted(after)
    )


def absorbed_communes(catalog: EntityCatalog) -> dict[str, frozenset[str]]:
    """INSEE codes each commune row had absorbed and still holds.

    A commune split later keeps, under its own code, what it absorbed minus
    the communes re-established by the split; the detached communes inherit
    nothing.
    """

    origins = {
        row["entity_key"]: event
        for event in _event_groups(catalog)
        for row in event.starting
        if row.get("entity_type") == "communes"
    }
    known: dict[str, frozenset[str]] = {}

    def visit(row: Mapping[str, Any], trail: frozenset[str]) -> frozenset[str]:
        key = str(row["entity_key"])
        if key in known:
            return known[key]
        event = origins.get(key)
        if event is None or key in trail:
            return frozenset()
        trail = trail | {key}
        code = row.get("insee_code")
        codes: set[str] = set()
        if event.operation == "fusion":
            for old in event.ending:
                codes.update(visit(old, trail))
                codes.add(str(old.get("insee_code")))
        elif event.operation in {"continuity", "renaming"}:
            codes.update(visit(event.ending[0], trail))
        else:
            # Exchange or division: only the row keeping the code inherits.
            for old in event.ending:
                if old.get("insee_code") == code:
                    codes.update(visit(old, trail))
            codes -= {str(new.get("insee_code")) for new in event.starting}
        known[key] = frozenset(codes - {str(code)})
        return known[key]

    for event in {event.uri: event for event in origins.values()}.values():
        for row in event.starting:
            visit(row, frozenset())
    return {key: codes for key, codes in known.items() if codes}


@dataclass(frozen=True)
class SharedTerritoryEvent:
    """Many-to-many commune event whose only change is a known exchange.

    Either ``suppressed`` communes were shared between ``kept`` ones, or
    ``created`` communes were taken from them; never both.  ``kept`` pairs the
    rows before and after the event, by INSEE code.
    """

    uri: str
    ending: tuple[dict[str, Any], ...]
    starting: tuple[dict[str, Any], ...]
    kept: tuple[tuple[dict[str, Any], dict[str, Any]], ...]
    suppressed: tuple[dict[str, Any], ...]
    created: tuple[dict[str, Any], ...]


def shared_territory_events(catalog: EntityCatalog) -> list[SharedTerritoryEvent]:
    """List the many-to-many commune events that can be estimated."""

    sides: dict[str, tuple[list[dict[str, Any]], list[dict[str, Any]]]] = defaultdict(
        lambda: ([], [])
    )
    for row in sorted(catalog.rows, key=lambda row: str(row["entity_key"])):
        for index, field in enumerate(("end_event_uri", "start_event_uri")):
            if not _missing(row.get(field)):
                sides[str(row[field])][index].append(row)
    result = []
    for uri, (ending, starting) in sorted(sides.items()):
        if len(ending) < 2 or len(starting) < 2:
            continue
        if any(
            row.get("entity_type") != "communes" or not row.get("insee_code")
            for row in (*ending, *starting)
        ):
            continue
        before = {str(row["insee_code"]): row for row in ending}
        after = {str(row["insee_code"]): row for row in starting}
        if len(before) != len(ending) or len(after) != len(starting):
            continue
        kept = tuple((before[c], after[c]) for c in sorted(before.keys() & after.keys()))
        suppressed = tuple(before[c] for c in sorted(before.keys() - after.keys()))
        created = tuple(after[c] for c in sorted(after.keys() - before.keys()))
        if kept and bool(suppressed) != bool(created):
            result.append(
                SharedTerritoryEvent(
                    uri, tuple(ending), tuple(starting), kept, suppressed, created
                )
            )
    return result


def _ambiguous_keys(catalog: EntityCatalog) -> set[str]:
    """Return rows whose identity is ambiguous (duplicate URI or entity key).

    An INSEE code reused after an interruption is only a reported diagnostic
    (``code_reuse_after_interruption`` in ``history.py``): qualified events
    identify their entities by URI and event membership, never by code, so
    code reuse must never disqualify a deduction.
    """

    blocked: set[str] = set()
    for issue in validate_catalog(catalog):
        if issue.get("code") not in {"duplicate_global_uri", "duplicate_entity_key"}:
            continue
        for row in catalog.rows:
            if issue.get("entity_uri") in {row.get("entity_uri"), row.get("entity_key")}:
                blocked.add(row["entity_key"])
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
    if rule == RULE_TERRITORY_EXCHANGE:
        return "cog_territory_exchange"
    if rule == RULE_REINSTATED_COMMUNE:
        return "cog_reinstated_commune"
    if kind == "copy":
        return "cog_continuity"
    if kind == "adopt":
        return "cog_associated_predecessor"
    return {
        "fusion_union": "cog_fusion_union",
        "fusion_difference": "cog_fusion_difference",
        "division_union": "cog_division_union",
        "division_difference": "cog_division_difference",
        RULE_DEPARTMENT_COMMUNE_UNION: DEPARTMENT_COMMUNE_UNION_METHOD,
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
    extra: Mapping[str, Any] | None = None,
    status: str = "proposed",
    review_reason: str | None = None,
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
    if extra:
        derivation_payload.update(extra)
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
        or rule in {RULE_TERRITORY_EXCHANGE, RULE_REINSTATED_COMMUNE}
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
        status=status,
        review_reason=review_reason,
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

    associated_by_key: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for candidate in candidates:
        if candidate.get("match_method") == ASSOCIATED_EVIDENCE_METHOD:
            associated_by_key[str(candidate.get("entity_key"))].append(candidate)

    events = _event_groups(catalog)
    blocked_keys = _ambiguous_keys(catalog) | _cyclic_keys(events)
    blocked_targets_set = set(blocked_targets)
    seen = set(attempted)
    specs: list[DeductionSpec] = []
    absorbed = absorbed_communes(catalog)

    def associated_evidence(entity_key: str) -> list[Mapping[str, Any]]:
        return [
            candidate
            for candidate in associated_by_key.get(entity_key, ())
            if candidate.get("geometry_present", True) is True
            and candidate.get("geometry_valid") is not False
            and candidate.get("status") not in {"incomplete", "invalid"}
        ]

    def only_former_seat(entity_key: str, evidence: list[Mapping[str, Any]]) -> bool:
        # Admin Express keeps the associated contour of the seat alone when
        # the commune had absorbed others and step 09 could not complete it.
        return entity_key in absorbed and any(
            candidate.get("derivation") != COMPLETED_ASSOCIATED_DERIVATION
            for candidate in evidence
        )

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
                if _contradicted_foreign_copy(catalog, known, old, new):
                    continue
                add(
                    event,
                    rule=event.operation,
                    kind="copy",
                    target=new,
                    sources=[known[old_key]],
                )
            elif new_key in known and old_key not in known:
                if _contradicted_foreign_copy(catalog, known, new, old):
                    continue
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
        elif event.operation == "exchange":
            rows = {row["entity_key"]: row for row in event.ending}
            for old_key, new_key in event.edges:
                if new_key in known and old_key not in known:
                    add(
                        event,
                        rule=RULE_TERRITORY_EXCHANGE,
                        kind="copy",
                        target=rows[old_key],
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
                    # Exception: a predecessor that had absorbed communes may
                    # only have the contour of its former seat.  When it is
                    # the only one, rule R2 gives it the whole remainder once
                    # its siblings are known.
                    evidence_by_key = {key: associated_evidence(key) for key in missing}
                    seats = [
                        key
                        for key, evidence in evidence_by_key.items()
                        if only_former_seat(key, evidence)
                    ]
                    left_to_difference = (
                        set(seats)
                        if len(seats) == 1
                        and all(
                            len(evidence) == 1 and key not in blocked_targets_set
                            for key, evidence in evidence_by_key.items()
                        )
                        else set()
                    )
                    for old in event.ending:
                        old_key = old["entity_key"]
                        if old_key in known or old_key in left_to_difference:
                            continue
                        evidence = evidence_by_key[old_key]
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


def _name_words(label: Any) -> list[str]:
    text = unicodedata.normalize("NFKD", str(label or "").lower().replace("œ", "oe"))
    return re.findall(r"[a-z0-9]+", text.encode("ascii", "ignore").decode())


def _same_commune_name(before: Any, after: Any) -> bool:
    """Whether two labels are equal, up to an added toponymic complement."""

    old, new = _name_words(before), _name_words(after)
    added = new[len(old) :]
    return bool(
        old
        and new[: len(old)] == old
        and (not added or added[0] in _NAME_COMPLEMENT_WORDS)
    )


def plan_reinstated_communes(
    catalog: EntityCatalog,
    candidate_info: Iterable[Mapping[str, Any]],
    resolved: Mapping[str, str],
    *,
    blocked_targets: Iterable[str] = (),
    attempted: Iterable[str] = (),
) -> list[DeductionSpec]:
    """Plan the contour of communes absorbed, then re-established.

    Last resort, once the event-driven rules found nothing: the re-established
    commune usually recovers its former territory, so its contour is copied
    back, always as an approximation.  The commune must keep its code and its
    name, and must come out of the very entity that had absorbed it: a code
    reassigned to an unrelated commune never matches.
    """

    by_id = {str(item.get("candidate_id")): item for item in candidate_info}
    rows = [row for row in catalog.rows if row.get("registry_key") == "insee_communes"]
    by_code: dict[str, list[dict[str, Any]]] = defaultdict(list)
    starting: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for row in rows:
        if row.get("insee_code") and _as_date(row.get("start_date")) is not None:
            by_code[str(row["insee_code"])].append(row)
        if not _missing(row.get("start_event_uri")):
            starting[str(row["start_event_uri"])].append(row)
    blocked = set(blocked_targets) | _ambiguous_keys(catalog)
    seen = set(attempted)

    def absorbed_by_parent(old: Mapping[str, Any], new: Mapping[str, Any]) -> bool:
        """Follow the absorption down to the event re-establishing ``new``."""

        pending, visited = [old], {old["entity_key"]}
        while pending:
            for row in starting.get(str(pending.pop().get("end_event_uri")), ()):
                if row["entity_key"] in visited:
                    continue
                if row.get("end_event_uri") == new["start_event_uri"]:
                    return True
                visited.add(row["entity_key"])
                pending.append(row)
        return False

    specs: list[DeductionSpec] = []
    for code in sorted(by_code):
        history = sorted(by_code[code], key=lambda row: str(_as_date(row["start_date"])))
        for old, new in zip(history, history[1:]):
            old_end, new_start = _as_date(old.get("end_date")), _as_date(new["start_date"])
            candidate = by_id.get(str(resolved.get(new["entity_key"])))
            if (
                old_end is None
                or new_start is None
                or old_end >= new_start
                or old["entity_key"] in resolved
                or candidate is None
                or {old["entity_key"], new["entity_key"]} & blocked
                or _missing(old.get("end_event_uri"))
                or _missing(new.get("start_event_uri"))
                or not _same_commune_name(old.get("label"), new.get("label"))
                or not absorbed_by_parent(old, new)
            ):
                continue
            spec = _make_spec(
                _Event(
                    uri=str(new["start_event_uri"]),
                    operation=RULE_REINSTATED_COMMUNE,
                    ending=(old,),
                    starting=(new,),
                    edges=((old["entity_key"], new["entity_key"]),),
                ),
                rule=RULE_REINSTATED_COMMUNE,
                kind="copy",
                target=old,
                sources=[candidate],
            )
            if spec is not None and spec.spec_id not in seen:
                specs.append(spec)
    return specs


def department_commune_union_targets(catalog: EntityCatalog) -> set[str]:
    """Entity keys of the historical metropolitan department rows in scope.

    Rule R6 targets closed (historical) ``insee_departements`` rows flagged
    ``is_france_metropolitaine``.  Algeria (covered by the step-13 external
    partition), Guadeloupe, Saint-Pierre-et-Miquelon and every active row
    are deliberately out of scope: an active metropolitan department keeps
    its exact Admin Express contour, and the non-metropolitan historical
    rows have no complete metropolitan commune membership.
    """

    return {
        row["entity_key"]
        for row in catalog.rows
        if row.get("registry_key") == "insee_departements"
        and _is_metropolitan(row.get("is_france_metropolitaine"))
        and not _missing(row.get("end_date"))
    }


def _member_overlap(row: Mapping[str, Any], start: date, end: date) -> bool:
    """Whether a commune COG row overlaps the end-exclusive department
    period ``[start, end)``.  A row without a start date cannot be placed
    in time and never becomes a member.
    """

    row_start = _as_date(row.get("start_date"))
    if row_start is None:
        return False
    if row_start >= end:
        return False
    row_end = _as_date(row.get("end_date"))
    return row_end is None or row_end > start


def _commune_successors(catalog: EntityCatalog) -> dict[str, set[str]]:
    """Qualified commune-to-commune succession edges.

    Only same-type qualified events (see :func:`_event_groups`) outside the
    ambiguous and cyclic keys contribute edges: a member whose branch relies
    on an unqualified event stays incomplete instead of guessing a
    successor.
    """

    events = _event_groups(catalog)
    blocked = _ambiguous_keys(catalog) | _cyclic_keys(events)
    successors: dict[str, set[str]] = defaultdict(set)
    for event in events:
        if event.ending[0].get("entity_type") != "communes":
            continue
        if {row["entity_key"] for row in (*event.ending, *event.starting)} & blocked:
            continue
        for source, target in event.edges:
            successors[source].add(target)
    return successors


def _branch_terminals(
    member_key: str,
    resolved: Mapping[str, str],
    successors: Mapping[str, set[str]],
) -> tuple[set[str], bool]:
    """Resolved terminal candidate IDs reachable from one member commune.

    The member's own resolved contour wins.  Otherwise the branch follows
    the qualified succession graph until every path reaches a resolved
    entity: a historical member without a contour is completed by its
    resolved successors (typically the active communes its fusions created,
    which are all resolved in metropolitan France).  A path that dead-ends
    or loops without a resolved entity marks the branch incomplete: the
    union of the available terminals then stays review evidence instead of
    an invented hole-free contour.
    """

    if member_key in resolved:
        return {str(resolved[member_key])}, False
    terminals: set[str] = set()
    visited = {member_key}
    stack = [member_key]
    incomplete = False
    while stack:
        key = stack.pop()
        if key in resolved:
            terminals.add(str(resolved[key]))
            continue
        targets = sorted(successors.get(key, ()))
        if not targets:
            incomplete = True
            continue
        for target in targets:
            if target not in visited:
                visited.add(target)
                stack.append(target)
    if not terminals:
        incomplete = True
    return terminals, incomplete


def plan_department_commune_unions(
    catalog: EntityCatalog,
    candidate_info: Iterable[Mapping[str, Any]],
    resolved: Mapping[str, str],
    *,
    blocked_targets: Iterable[str] = (),
    attempted: Iterable[str] = (),
) -> list[DeductionSpec]:
    """Plan rule R6: historical metropolitan department contours as unions
    of their member communes.

    Members are ``insee_communes`` rows whose ``parent_uri`` contains the
    department URI and whose period overlaps the department row (end-
    exclusive COG convention).  Each member contributes its own resolved
    contour when it has one, otherwise the resolved terminals of its
    succession branch.  The union is computed by
    :func:`apply_historical_deductions` under the same validity, CRS84 and
    polygonal guards as the other rules; the result carries the target row's
    period and is always marked as an approximation.

    A branch that cannot reach any resolved contour does not block the other
    members: the spec is still planned with the available terminals, but its
    status is ``incomplete`` and its derivation lists the missing members,
    so the assignment engine keeps the entity in review instead of accepting
    a partial union.  A department without any resolvable member is not
    planned at all.
    """

    candidates = [dict(candidate) for candidate in candidate_info]
    by_id = {
        str(candidate["candidate_id"]): candidate
        for candidate in candidates
        if candidate.get("candidate_id") is not None
    }
    departments = {
        row["entity_key"]: row
        for row in catalog.rows
        if row.get("registry_key") == "insee_departements"
    }
    blocked = set(blocked_targets) | _ambiguous_keys(catalog)
    seen = set(attempted)
    successors = _commune_successors(catalog)

    members_by_uri: dict[str, list[Mapping[str, Any]]] = defaultdict(list)
    for row in catalog.rows:
        if row.get("registry_key") != "insee_communes":
            continue
        parent = row.get("parent_uri")
        if not isinstance(parent, str) or not parent:
            continue
        for uri in parent.split("|"):
            if uri:
                members_by_uri[uri].append(row)

    specs: list[DeductionSpec] = []
    for entity_key in sorted(department_commune_union_targets(catalog)):
        if entity_key in resolved or entity_key in blocked or entity_key in seen:
            continue
        department = departments[entity_key]
        start = _as_date(department.get("start_date"))
        end = _as_date(department.get("end_date"))
        if start is None or end is None:
            continue
        members = [
            row
            for row in members_by_uri.get(department["entity_uri"], ())
            if _member_overlap(row, start, end)
        ]
        if not members:
            continue
        terminals: set[str] = set()
        incomplete: list[str] = []
        pairs: list[tuple[str, str]] = []
        for member in sorted(members, key=lambda row: str(row["entity_key"])):
            member_key = str(member["entity_key"])
            branch, branch_incomplete = _branch_terminals(
                member_key, resolved, successors
            )
            terminals.update(branch)
            if branch_incomplete:
                incomplete.append(member_key)
            for candidate_id in sorted(branch):
                candidate = by_id.get(candidate_id)
                if candidate is not None:
                    pairs.append((member_key, str(candidate["entity_key"])))
        if not terminals:
            continue
        if any(candidate_id not in by_id for candidate_id in terminals):
            # A resolved terminal without candidate metadata cannot be bound
            # into the union: refuse the deduction rather than plan a
            # silently partial one.
            continue
        sources: list[Mapping[str, Any]] = [
            by_id[candidate_id] for candidate_id in sorted(terminals)
        ]
        event_uri = (
            department.get("end_event_uri")
            or department.get("start_event_uri")
            or f"department-commune-union:{entity_key}"
        )
        event = _Event(
            uri=str(event_uri),
            operation=RULE_DEPARTMENT_COMMUNE_UNION,
            ending=(department,),
            starting=(department,),
            edges=tuple(pairs),
        )
        extra: dict[str, Any] = {"member_count": len(members)}
        status = "proposed"
        review_reason = None
        if incomplete:
            extra["incomplete_members"] = incomplete
            status = "incomplete"
            review_reason = (
                f"{RULE_DEPARTMENT_COMMUNE_UNION}: {len(incomplete)} member"
                " commune(s) without a resolved successor contour"
            )
        spec = _make_spec(
            event,
            rule=RULE_DEPARTMENT_COMMUNE_UNION,
            kind="union",
            target=department,
            sources=sources,
            extra=extra,
            status=status,
            review_reason=review_reason,
        )
        if spec is not None and spec.spec_id not in seen:
            seen.add(spec.spec_id)
            specs.append(spec)
    return specs


def completed_event_uris(
    catalog: EntityCatalog, resolved: Mapping[str, str]
) -> set[str]:
    """Return qualified events whose complete entity frontier is resolved.

    This is used only to remove already-satisfied proposals from the final
    review queue.  Ambiguous, cross-type and cyclic events are excluded by
    the same guards used for deduction planning; an INSEE code reused after
    an interruption never excludes an event.
    """

    events = _event_groups(catalog)
    blocked = _ambiguous_keys(catalog) | _cyclic_keys(events)
    known = set(resolved)
    return {
        event.uri
        for event in events
        if not event.partial
        and not ({row["entity_key"] for row in (*event.ending, *event.starting)} & blocked)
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
    rule is merged into the surviving candidate's derivation instead.  An
    adopted Admin Express contour also survives a difference that only adds a
    sliver of the merged commune (``ASSOCIATED_GAP_TOLERANCE``).  A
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
            source_entity_key VARCHAR,
            status VARCHAR,
            review_reason VARCHAR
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
            "INSERT INTO historical_deduction_specs VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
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
                    spec.status,
                    spec.review_reason,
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
                ST_Area(base_geometry) AS base_area,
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
                 <= greatest(
                     {CONSISTENCY_TOLERANCE!r}
                     * ST_Area(ST_Union(e.geometry, c.computed_geometry)),
                     CASE WHEN e.match_method = 'cog_associated_predecessor'
                          THEN {ASSOCIATED_GAP_TOLERANCE!r} * coalesce(c.base_area, 0)
                          ELSE 0 END
                 )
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
            s.status,
            c.computed_geometry AS geometry,
            c.geometry_hash AS geometry_hash,
            s.derivation,
            s.graph_path,
            e.entity_key AS review_key,
            e.entity_key,
            s.source_snapshot,
            s.source_hash,
            CAST(NULL AS VARCHAR) AS candidate_hash,
            s.review_reason,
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
