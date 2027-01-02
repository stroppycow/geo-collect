"""Network-free resolution of COG contour candidates.

The pure assignment engine in this module is deliberately independent of
DuckDB.  It makes the non-ambiguous acceptance rules and the review queue
straightforward to regression-test; the acquisition steps only have to produce
the common candidate table.
"""

from __future__ import annotations

import json
import logging
from collections import defaultdict
from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from datetime import date, datetime
from pathlib import Path
from typing import Any

import duckdb

from ..metadata import (
    BooleanColumnDataType,
    GeoParquetFileMetadata,
    InfoCurrentStoredData,
    StringColumnDataType,
)
from .coherence import withhold_incoherent_contours
from .deduction import (
    DEDUCTION_EVIDENCE_METHODS,
    DEPARTMENT_COMMUNE_UNION_METHOD,
    DERIVED_MATCH_METHODS,
    DERIVED_SOURCE,
    _event_groups,
    apply_historical_deductions,
    department_commune_union_targets,
    plan_department_commune_unions,
    plan_historical_deductions,
    plan_reinstated_communes,
)
from .entities import (
    EntityCatalog,
    create_base_geometry_view,
    create_entity_table,
    load_entity_catalog,
    validate_catalog,
)
from .geometry_checks import CHECKS_TABLE, ensure_geometry_checks
from .model import (
    CANDIDATE_FIELD_NAMES,
    DEFAULT_RULES_VERSION,
    decision_matches,
    file_hash,
    load_review_decisions,
    merge_review_decisions,
    previous_review_decisions,
    stable_hash,
)
from .reports import annual_delta_rows, write_csv_atomic
from .store import (
    canonicalize_candidate_table,
    create_candidate_table,
    insert_candidate_rows_sql,
    register_candidate_parquet,
    write_candidate_parquet,
)

logger = logging.getLogger(__name__)

AUTO_MATCH_METHODS = frozenset(
    {
        "insee_code_exact",
        "source_id_exact",
        "curated_element_exact",
        "partition_validated",
        # Step-09 Voronoi partition of an active commune among its merged
        # predecessors: exported only with one unambiguous seed per
        # predecessor and validated coverage/overlap, exactly like rule R4.
        "osm_voronoi_approx",
        # Same partition drawn from the cadastral section prefixes.
        "cadastre_section_prefix",
    }
) | DERIVED_MATCH_METHODS
# Minimum overlap (intersection over union) between a sourced partition and an
# independent drawing of the same entity and period.
INDEPENDENT_AGREEMENT_IOU = 0.97
ALLOWED_GEOMETRY_TYPES = frozenset({"POINT", "POLYGON", "MULTIPOLYGON"})


@dataclass
class AssignmentComputation:
    assignments: list[dict[str, Any]]
    provenance: list[dict[str, Any]]
    review_queue: list[dict[str, Any]]
    quality_issues: list[dict[str, str]]
    resolved: dict[str, str]
    entity_reasons: dict[str, str]
    matched_decisions: list[dict[str, Any]]
    applied_decisions: list[dict[str, Any]]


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


def period_compatible(target: Mapping[str, Any], candidate: Mapping[str, Any]) -> bool:
    """Check source/target periods using end-exclusive COG dates.

    ``current`` is a source convention for active current-boundary candidates.
    Unknown or partial historical periods are not silently considered
    compatible.  Both COG and source end dates are treated as exclusive; the
    convention is recorded in the final manifest.
    """

    if candidate.get("entity_type") not in (None, target.get("entity_type")):
        return False
    source_period = candidate.get("source_period")
    target_end = _as_date(target.get("end_date"))
    if source_period == "current":
        return target_end is None
    source_start = _as_date(candidate.get("source_start_date"))
    source_end = _as_date(candidate.get("source_end_date"))
    if source_start is None and source_end is None:
        return False
    target_start = _as_date(target.get("start_date"))
    if target_start is None:
        return False
    if source_start is not None and target_start < source_start:
        return False
    if source_end is not None and target_end is not None and target_end > source_end:
        return False
    # An open COG row cannot be proved to be covered by a bounded source.
    return source_end is None or target_end is not None


def _geometry_ok(candidate: Mapping[str, Any]) -> bool:
    return (
        candidate.get("geometry_present", True) is True
        and candidate.get("geometry_hash") is not None
        and candidate.get("geometry_valid") is True
        and candidate.get("crs") in {4326, "4326", "EPSG:4326", "OGC:CRS84"}
        and candidate.get("geometry_type") in ALLOWED_GEOMETRY_TYPES
    )


def _provenance_ok(candidate: Mapping[str, Any]) -> bool:
    """A final contour must carry every provenance binding."""

    return all(
        candidate.get(field) is not None and candidate.get(field) != ""
        for field in (
            "candidate_hash",
            "entity_uri",
            "cog_row_hash",
            "source",
            "source_id",
            "source_snapshot",
            "source_hash",
            "source_period",
            "approximation",
            "geometry_hash",
        )
    ) and bool(candidate.get("derivation") or candidate.get("match_method"))


def _issue(
    severity: str,
    code: str,
    message: str,
    *,
    entity_uri: str | None = None,
    candidate_id: str | None = None,
) -> dict[str, str]:
    return {
        "severity": severity,
        "code": code,
        "entity_uri": entity_uri or "",
        "candidate_id": candidate_id or "",
        "message": message,
    }


def _decision_key(candidate: Mapping[str, Any]) -> str:
    return stable_hash(
        {
            "entity_uri": candidate.get("entity_uri"),
            "cog_row_hash": candidate.get("cog_row_hash"),
            "candidate_id": candidate.get("candidate_id"),
            "candidate_hash": candidate.get("candidate_hash"),
            "rules_version": candidate.get("rules_version"),
        }
    )


def _partition_validation_changed(
    candidate: Mapping[str, Any],
    previous_candidate_hashes: Mapping[str, str] | None,
) -> bool:
    """Whether an annual replay changes a validated partition binding."""

    if candidate.get("match_method") != "partition_validated":
        return False
    if previous_candidate_hashes is None:
        return False
    candidate_id = candidate.get("candidate_id")
    if not isinstance(candidate_id, str):
        return True
    return (
        previous_candidate_hashes.get(candidate_id)
        != candidate.get("candidate_hash")
    )


def compute_assignments(
    catalog: EntityCatalog,
    candidates: Iterable[Mapping[str, Any]],
    *,
    decisions: Iterable[Mapping[str, Any]] = (),
    rules_version: str = DEFAULT_RULES_VERSION,
    previous_candidate_hashes: Mapping[str, str] | None = None,
    check_missing_decisions: bool = True,
) -> AssignmentComputation:
    """Apply automatic rules and exact human decisions to candidate metadata."""

    rows = {row["entity_key"]: row for row in catalog.rows}
    candidate_list = [dict(candidate) for candidate in candidates]
    by_entity: dict[str, list[dict[str, Any]]] = {}
    orphan_candidates: list[dict[str, Any]] = []
    for candidate in candidate_list:
        entity_key = candidate.get("entity_key")
        if isinstance(entity_key, str) and entity_key in rows:
            by_entity.setdefault(entity_key, []).append(candidate)
        else:
            orphan_candidates.append(candidate)
    for group in by_entity.values():
        group.sort(key=lambda candidate: candidate["candidate_id"])

    decisions_by_candidate: dict[str, list[Mapping[str, Any]]] = {}
    quality_issues: list[dict[str, str]] = []
    for decision in decisions:
        candidate_id = decision.get("candidate_id")
        decisions_by_candidate.setdefault(str(candidate_id), []).append(decision)

    blocked_keys = {
        issue["entity_uri"]
        for issue in validate_catalog(catalog)
        if issue["code"] in {"duplicate_global_uri", "duplicate_entity_key"}
    }
    # validate_catalog uses URI for duplicate_global_uri and composite key for
    # duplicate_entity_key; block both forms conservatively.
    blocked_keys.update(
        row["entity_key"]
        for row in catalog.rows
        if row["entity_uri"] in blocked_keys or row["entity_key"] in blocked_keys
    )
    quality_issues.extend(validate_catalog(catalog))

    assignments: list[dict[str, Any]] = []
    provenance: list[dict[str, Any]] = []
    matched_decisions: list[dict[str, Any]] = []
    review_queue: list[dict[str, Any]] = []
    resolved: dict[str, str] = {}
    entity_reasons: dict[str, str] = {}

    def assignment(
        entity: Mapping[str, Any] | None,
        candidate: Mapping[str, Any] | None,
        decision: str,
        reason: str,
    ) -> dict[str, Any]:
        entity_key = (entity or candidate or {}).get("entity_key")
        entity_uri = (entity or candidate or {}).get("entity_uri")
        row_hash = (entity or candidate or {}).get("cog_row_hash")
        candidate_id = (candidate or {}).get("candidate_id")
        candidate_hash = (candidate or {}).get("candidate_hash")
        provenance_id = None
        if decision in {"auto_accept", "human_accept"} and candidate is not None:
            provenance_id = stable_hash(
                {"namespace": "contour-provenance-v2", "candidate_id": candidate_id, "candidate_hash": candidate_hash, "rules_version": rules_version}
            )
        return {
            "assignment_id": stable_hash(
                {
                    "namespace": "contour-assignment-v1",
                    "entity_key": entity_key,
                    "candidate_id": candidate_id,
                    "decision": decision,
                    "rules_version": rules_version,
                }
            ),
            "entity_key": entity_key,
            "entity_uri": entity_uri,
            "cog_row_hash": row_hash,
            "candidate_id": candidate_id,
            "candidate_hash": candidate_hash,
            "decision": decision,
            "reason": reason,
            "rules_version": rules_version,
            "review_key": (entity or candidate or {}).get("review_key") or entity_key,
            "provenance_id": provenance_id,
        }

    def add_review(entity: Mapping[str, Any], candidate: Mapping[str, Any] | None, reason: str) -> None:
        entity_reasons[entity["entity_key"]] = reason
        review_queue.append(
            {
                "entity_key": entity["entity_key"],
                "entity_uri": entity["entity_uri"],
                "cog_row_hash": entity["cog_row_hash"],
                "candidate_id": (candidate or {}).get("candidate_id"),
                "candidate_hash": (candidate or {}).get("candidate_hash"),
                "review_key": entity["entity_key"],
                "reason": reason,
            }
        )
        quality_issues.append(
            _issue(
                "REVUE",
                "unresolved_contour",
                reason,
                entity_uri=entity["entity_uri"],
                candidate_id=(candidate or {}).get("candidate_id"),
            )
        )

    for entity_key in sorted(rows):
        entity = rows[entity_key]
        group = by_entity.get(entity_key, [])
        if entity_key in blocked_keys:
            for candidate in group or [None]:
                assignments.append(assignment(entity, candidate, "needs_review", "duplicate_global_uri"))
                add_review(entity, candidate, "duplicate global URI")
            continue

        entity_decisions: list[tuple[Mapping[str, Any], Mapping[str, Any]]] = []
        rejected_ids: set[str] = set()
        stale_decision_ids: set[str] = set()
        for candidate in group:
            for decision in decisions_by_candidate.get(candidate["candidate_id"], []):
                if not decision_matches(
                    decision,
                    entity_uri=entity["entity_uri"],
                    row_hash=entity["cog_row_hash"],
                    candidate_id=candidate["candidate_id"],
                    candidate_hash=candidate["candidate_hash"],
                    rules_version=rules_version,
                ):
                    stale_decision_ids.add(candidate["candidate_id"])
                    quality_issues.append(
                        _issue(
                            "REVUE",
                            "stale_decision",
                            "Decision identifiers or hashes no longer match",
                            entity_uri=entity["entity_uri"],
                            candidate_id=candidate["candidate_id"],
                        )
                    )
                    continue
                # Keep only decisions whose complete binding still matches a
                # current entity/candidate for annual replay and manifests.
                matched_decisions.append(dict(decision))
                entity_decisions.append((decision, candidate))
                if decision.get("decision") == "reject":
                    rejected_ids.add(candidate["candidate_id"])

        # Decisions for candidates which disappeared or changed identity are
        # visible in the queue rather than silently reused.
        known_ids = {candidate["candidate_id"] for candidate in group}
        for candidate_id, candidate_decisions in decisions_by_candidate.items():
            if candidate_id in known_ids or not check_missing_decisions:
                continue
            for decision in candidate_decisions:
                if decision.get("entity_uri") == entity["entity_uri"]:
                    quality_issues.append(
                        _issue(
                            "REVUE",
                            "stale_decision",
                            "Decision refers to a missing or changed candidate",
                            entity_uri=entity["entity_uri"],
                            candidate_id=candidate_id,
                        )
                    )
                    stale_decision_ids.add(candidate_id)

        # Placeholders, invalid geometries and period-incompatible rows are
        # review evidence, not competing contour geometries.  Keeping them
        # out of ``active`` prevents an empty OHM placeholder from blocking a
        # unique valid partition or Admin Express candidate.
        active = [
            candidate
            for candidate in group
            if candidate["candidate_id"] not in rejected_ids
            and candidate.get("geometry_present", True) is True
            and candidate.get("geometry_valid") is not False
            and candidate.get("status") not in {"incomplete", "invalid"}
            and period_compatible(entity, candidate)
        ]
        accepted: list[tuple[Mapping[str, Any], Mapping[str, Any]]] = []
        for decision, candidate in entity_decisions:
            if decision.get("decision") != "accept":
                continue
            if candidate["candidate_id"] in rejected_ids:
                quality_issues.append(
                    _issue(
                        "REVUE",
                        "conflicting_human_decisions",
                        "A candidate cannot be both accepted and rejected",
                        entity_uri=entity["entity_uri"],
                        candidate_id=candidate["candidate_id"],
                    )
                )
                add_review(entity, candidate, "conflicting human accept/reject decisions")
                continue
            if (
                candidate.get("status") == "incomplete"
                or not _geometry_ok(candidate)
                or not _provenance_ok(candidate)
            ):
                quality_issues.append(
                    _issue(
                        "REVUE",
                        "invalid_human_acceptance",
                        "Human acceptance cannot make an invalid geometry or incomplete provenance final",
                        entity_uri=entity["entity_uri"],
                        candidate_id=candidate["candidate_id"],
                    )
                )
                add_review(entity, candidate, "human acceptance rejected by geometry/provenance controls")
                continue
            if not period_compatible(entity, candidate):
                # A human may explicitly arbitrate a partial or anachronistic
                # source period.  This is not an automatic acceptance: the
                # decision and its note remain bound to the candidate hash.
                quality_issues.append(
                    _issue(
                        "INFO",
                        "human_period_override",
                        "Human review explicitly accepted a partial or anachronistic source period",
                        entity_uri=entity["entity_uri"],
                        candidate_id=candidate["candidate_id"],
                    )
                )
            accepted.append((decision, candidate))

        selected: Mapping[str, Any] | None = None
        selected_decision = ""
        if len(accepted) > 1:
            reason = "conflicting human acceptances"
            for candidate in group:
                decision = (
                    "reject"
                    if candidate["candidate_id"] in rejected_ids
                    else "needs_review"
                )
                assignments.append(assignment(entity, candidate, decision, reason))
                add_review(entity, candidate, reason)
            continue
        if len(accepted) == 1:
            selected = accepted[0][1]
            selected_decision = "human_accept"
        elif not active:
            if not group:
                reason = "no contour candidate"
            elif len(rejected_ids) == len(group):
                reason = "all candidates rejected by human review"
            else:
                reason = "no usable contour candidate"
            for candidate in group or [None]:
                decision = (
                    "reject"
                    if candidate is not None
                    and candidate["candidate_id"] in rejected_ids
                    else "needs_review"
                )
                assignments.append(assignment(entity, candidate, decision, reason))
                add_review(entity, candidate, reason)
            continue
        else:
            # Automatic acceptance requires exactly one usable active
            # candidate and an exact, compatible, valid method.  Any other
            # usable alternative—even a fuzzy one—keeps the entity in review;
            # empty placeholders remain visible as review evidence instead.
            # Rule R6 is the single documented exception: the deterministic
            # department-commune union supersedes competing review-grade
            # candidates (fuzzy, graph clones, unvalidated partitions) of the
            # same historical department row, which stay visible as
            # non-selected alternatives.  It never supersedes an exact
            # automatic method or another deduction: two deterministic
            # derivations of the same row remain a genuine review question.
            # A sourced partition confirmed by an independent source for the
            # whole period has the same precedence over review-grade
            # alternatives (see ``_flag_independent_agreements``), and so has
            # a partition a human already validated in its own review IHM.
            union_candidate: Mapping[str, Any] | None = None
            if len(active) > 1:
                union_group = [
                    candidate
                    for candidate in active
                    if candidate.get("match_method")
                    == DEPARTMENT_COMMUNE_UNION_METHOD
                    or (
                        (
                            candidate.get("independent_agreement") is True
                            or (
                                candidate.get("match_method") == "partition_validated"
                                and candidate.get("status") == "validated"
                            )
                        )
                        and period_compatible(entity, candidate)
                    )
                ]
                if len(union_group) == 1 and all(
                    other.get("match_method") not in AUTO_MATCH_METHODS
                    for other in active
                    if other is not union_group[0]
                ):
                    union_candidate = union_group[0]
            if len(active) == 1:
                candidate = active[0]
                if (
                    candidate.get("match_method") in AUTO_MATCH_METHODS
                    and candidate.get("status") in {"proposed", "validated"}
                    and _geometry_ok(candidate)
                    and _provenance_ok(candidate)
                    and period_compatible(entity, candidate)
                    and not _partition_validation_changed(
                        candidate, previous_candidate_hashes
                    )
                ):
                    selected = candidate
                    selected_decision = "auto_accept"
            elif (
                union_candidate is not None
                and union_candidate.get("status") in {"proposed", "validated"}
                and _geometry_ok(union_candidate)
                and _provenance_ok(union_candidate)
            ):
                selected = union_candidate
                selected_decision = "auto_accept"
            if selected is None:
                if len(active) > 1:
                    reason = "multiple possible contour candidates"
                elif active and active[0].get("match_method") not in AUTO_MATCH_METHODS:
                    reason = "match requires human review"
                elif active and not _geometry_ok(active[0]):
                    reason = "candidate geometry is invalid, incomplete, empty or not CRS84"
                elif active and not _provenance_ok(active[0]):
                    reason = "candidate provenance is incomplete"
                elif active and _partition_validation_changed(
                    active[0], previous_candidate_hashes
                ):
                    reason = "historical partition validation or quality hash changed"
                elif active:
                    reason = "candidate period or entity type is incompatible"
                else:
                    reason = "no usable contour candidate"
                for candidate in group:
                    decision = (
                        "reject"
                        if candidate["candidate_id"] in rejected_ids
                        else "needs_review"
                    )
                    assignments.append(assignment(entity, candidate, decision, reason))
                    add_review(entity, candidate, reason)
                continue

        # Write one assignment for every candidate, preserving alternatives and
        # rejection reasons.  Only the selected candidate receives provenance.
        for candidate in group:
            if candidate["candidate_id"] == (selected or {}).get("candidate_id"):
                assignments.append(assignment(entity, candidate, selected_decision, "selected"))
                resolved[entity_key] = candidate["candidate_id"]
                entity_reasons[entity_key] = "validated"
                provenance.append(
                    {
                        "provenance_id": stable_hash(
                            {
                                "namespace": "contour-provenance-v2",
                                "candidate_id": candidate["candidate_id"],
                                "candidate_hash": candidate["candidate_hash"],
                                "rules_version": rules_version,
                            }
                        ),
                        "candidate_id": candidate["candidate_id"],
                        "candidate_hash": candidate["candidate_hash"],
                        "entity_uri": entity["entity_uri"],
                        "cog_row_hash": entity["cog_row_hash"],
                        "source": candidate.get("source"),
                        "source_id": candidate.get("source_id"),
                        "source_snapshot": candidate.get("source_snapshot"),
                        "source_hash": candidate.get("source_hash"),
                        "geometry_hash": candidate.get("geometry_hash"),
                        "geometry_method": candidate.get("derivation") or candidate.get("match_method"),
                        "approximation": bool(candidate.get("approximation", False)),
                        "source_period": candidate.get("source_period"),
                        "review_status": "validated",
                        "rules_version": rules_version,
                    }
                )
            elif candidate["candidate_id"] in rejected_ids:
                assignments.append(assignment(entity, candidate, "reject", "rejected by human review"))
            else:
                reason = "not selected by human review" if selected_decision == "human_accept" else "not selected"
                assignments.append(assignment(entity, candidate, "needs_review", reason))
        if not group:
            assignments.append(assignment(entity, None, "needs_review", "no contour candidate"))
            add_review(entity, None, "no contour candidate")

    # Orphan candidates are never silently dropped or assigned to a same-code
    # entity.  They remain visible for source/mapping review.
    for candidate in sorted(orphan_candidates, key=lambda row: row["candidate_id"]):
        reason = candidate.get("review_reason") or "candidate is not attached to a current COG row"
        assignments.append(assignment(None, candidate, "needs_review", reason))
        review_queue.append(
            {
                "entity_key": candidate.get("entity_key"),
                "entity_uri": candidate.get("entity_uri"),
                "cog_row_hash": candidate.get("cog_row_hash"),
                "candidate_id": candidate.get("candidate_id"),
                "candidate_hash": candidate.get("candidate_hash"),
                "review_key": candidate.get("review_key") or candidate.get("candidate_id"),
                "reason": reason,
            }
        )
        quality_issues.append(
            _issue("REVUE", "orphan_candidate", reason, candidate_id=candidate.get("candidate_id"))
        )

    # Candidate-level geometry/method diagnostics are INFO/REVIEW as appropriate;
    # they do not replace the entity-level decision above.
    for candidate in candidate_list:
        if candidate.get("geometry_present", True) and candidate.get("geometry_valid") is False:
            quality_issues.append(
                _issue("REVUE", "invalid_geometry", "Candidate geometry is not OGC-valid", candidate_id=candidate.get("candidate_id"))
            )
        if candidate.get("status") == "incomplete":
            quality_issues.append(
                _issue("REVUE", "incomplete_candidate", candidate.get("review_reason") or "Incomplete candidate", candidate_id=candidate.get("candidate_id"))
            )
        if candidate.get("match_method") in {"name_fuzzy", "ohm_name_fuzzy"}:
            quality_issues.append(
                _issue("REVUE", "fuzzy_match", "Name/fuzzy matching always requires review", candidate_id=candidate.get("candidate_id"))
            )

    assignments.sort(key=lambda row: (row["entity_key"] or "", row["candidate_id"] or "", row["decision"]))
    provenance.sort(key=lambda row: row["provenance_id"])
    review_queue.sort(key=lambda row: (row["entity_key"] or "", row["candidate_id"] or "", row["reason"]))
    quality_issues.sort(key=lambda row: (row["severity"], row["code"], row["entity_uri"], row["candidate_id"], row["message"]))
    unique_matched = {stable_hash(row): row for row in matched_decisions}
    matched_decisions = [unique_matched[key] for key in sorted(unique_matched)]

    # A manifest must contain decisions that actually produced a human accept
    # or reject assignment, not merely decisions whose identifiers matched.
    decision_records = [
        decision
        for group in decisions_by_candidate.values()
        for decision in group
    ]
    applied_decisions: list[dict[str, Any]] = []
    for assignment_row in assignments:
        if assignment_row["decision"] not in {"human_accept", "reject"}:
            continue
        wanted = "accept" if assignment_row["decision"] == "human_accept" else "reject"
        for decision in decision_records:
            if decision.get("decision") != wanted:
                continue
            if decision_matches(
                decision,
                entity_uri=assignment_row["entity_uri"],
                row_hash=assignment_row["cog_row_hash"],
                candidate_id=assignment_row["candidate_id"],
                candidate_hash=assignment_row["candidate_hash"],
                rules_version=rules_version,
            ):
                applied_decisions.append(dict(decision))
    unique_applied = {stable_hash(row): row for row in applied_decisions}
    applied_decisions = [unique_applied[key] for key in sorted(unique_applied)]
    return AssignmentComputation(
        assignments=assignments,
        provenance=provenance,
        review_queue=review_queue,
        quality_issues=quality_issues,
        resolved=resolved,
        entity_reasons=entity_reasons,
        matched_decisions=matched_decisions,
        applied_decisions=applied_decisions,
    )


# ---------------------------------------------------------------------------
# DuckDB ingestion of the common candidate table
# ---------------------------------------------------------------------------


def _sql_path(path: Path) -> str:
    return str(path.resolve()).replace("'", "''")


def _ingest_admin_express(connection: duckdb.DuckDBPyConnection) -> None:
    """Turn step-07 geometries into candidates, not final chain geometries."""

    select_sql = """
    WITH raw AS (
        SELECT
            e.entity_uri,
            e.entity_key,
            e.entity_type,
            e.cog_row_hash,
            b.insee_code AS source_entity_key,
            'adminexpress' AS source,
            'adminexpress:' || b.registry_key || ':' || b.insee_code AS source_id,
            'current' AS source_period,
            'insee_code_exact' AS match_method,
            1.0 AS match_score,
            'proposed' AS status,
            b.geometry,
            sha256(ST_AsBinary(b.geometry)) AS geometry_hash,
            'adminexpress_current' AS derivation,
            CAST(NULL AS VARCHAR) AS graph_path,
            e.entity_key AS review_key,
            b.source_snapshot,
            b.source_hash,
            CAST(NULL AS VARCHAR) AS review_reason,
            false AS approximation,
            'adminexpress:' || b.registry_key || ':' || b.insee_code AS component_id,
            CAST(NULL AS DATE) AS source_start_date,
            CAST(NULL AS DATE) AS source_end_date
        FROM cog_base_geometries b
        JOIN cog_entities e ON e.entity_key = b.entity_key
        WHERE b.geometry IS NOT NULL
    ), identified AS (
        SELECT
            *,
            sha256(concat_ws('|', 'adminexpress-candidate-v1', entity_key, source_id, geometry_hash)) AS candidate_id
        FROM raw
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
        sha256(concat_ws('|', candidate_id, source_snapshot, source_hash, geometry_hash, match_method, derivation)) AS candidate_hash,
        review_reason,
        approximation,
        component_id,
        source_start_date,
        source_end_date
    FROM identified
    """
    insert_candidate_rows_sql(connection, "contour_candidates", select_sql)


def _ingest_normalized_candidates(
    connection: duckdb.DuckDBPyConnection,
    current_stored_data: InfoCurrentStoredData,
    registry_key: str,
) -> None:
    if registry_key not in current_stored_data.data:
        return
    metadata = current_stored_data.get_data(registry_key)
    if not isinstance(metadata, GeoParquetFileMetadata):
        raise TypeError(f"{registry_key} must be a candidate GeoParquet table")
    columns = ", ".join(CANDIDATE_FIELD_NAMES)
    insert_candidate_rows_sql(
        connection,
        "contour_candidates",
        f"SELECT {columns} FROM read_parquet('{_sql_path(metadata.path)}')",
    )


def _partition_join(
    target_keys: tuple[str, ...],
    *,
    foreign: bool = False,
) -> str:
    keys = ", ".join(f"'{key}'" for key in target_keys)
    if foreign:
        return """
            e.insee_code = p.insee_code
            AND e.start_date = p.start_date
            AND (
                (p.famille = 'pays' AND e.registry_key = 'insee_pays')
                OR (p.famille = 'territoires' AND e.registry_key = 'insee_territoire')
            )
        """
    return f"""
        e.registry_key IN ({keys})
        AND e.insee_code = p.insee_code
        AND e.start_date >= p.start_date
        AND (p.end_date IS NULL OR e.start_date < p.end_date)
        AND (e.end_date IS NULL OR e.end_date <= p.end_date)
    """


def _partition_quality_snapshot(registry_key: str, path: Path) -> str | None:
    """Hash the machine-readable quality evidence of a partition.

    The partition file alone does not prove that its quality controls are
    unchanged.  Including this hash in the candidate snapshot makes a changed
    quality report invalidate both automatic acceptance and old decisions.
    """

    quality_names = {
        "morocco_protectorate_1943_1956": ("rapport_qualite.csv",),
        "tunisia_protectorate_1943_1956": ("rapport_qualite.csv",),
        "algeria_departments_1943_1962": ("rapport_qualite.csv",),
        "former_colonies_1943_2007": ("former_colonies_coverage.csv",),
        "foreign_territories_1943_current": ("foreign_territories_coverage.csv",),
    }.get(registry_key, ())
    gates_path = path.parent / "gates.json"
    quality_paths = [gates_path, *(path.parent / name for name in quality_names)]
    if not gates_path.is_file() or not all(item.is_file() for item in quality_paths):
        return None
    try:
        gates = json.loads(gates_path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        return None
    if not isinstance(gates, dict):
        return None
    checks = gates.get("checks")
    inputs = gates.get("inputs")
    spec = gates.get("spec")
    if (
        not isinstance(checks, dict)
        or not checks
        or not all(value is True for value in checks.values())
        or not isinstance(inputs, dict)
        or not inputs
        or not isinstance(spec, dict)
    ):
        return None
    return stable_hash(
        {item.name: file_hash(item) for item in sorted(quality_paths, key=lambda item: item.name)}
    )


def held_partition_codes(catalog: EntityCatalog) -> dict[str, set[str]]:
    """Communes whose territory later formed several, with all their codes.

    A protectorate partition has one cell per INSEE code for its whole period.
    Before a commune was divided, its contour is the union of its cell and of
    the cells of the communes created from it.
    """

    next_event = {
        row["entity_key"]: event
        for event in _event_groups(catalog)
        for row in event.ending
        if row.get("entity_type") == "communes"
    }

    def visit(row: Mapping[str, Any], trail: frozenset[str]) -> set[str]:
        key = str(row["entity_key"])
        code = str(row.get("insee_code"))
        event = next_event.get(key)
        if event is None or key in trail:
            return {code}
        if event.operation == "division" or (
            event.operation == "continuity"
            and event.starting[0].get("insee_code") == row.get("insee_code")
        ):
            return {code}.union(*(visit(new, trail | {key}) for new in event.starting))
        return {code}

    held = {
        str(row["entity_key"]): visit(row, frozenset())
        for event in next_event.values()
        for row in event.ending
    }
    return {key: codes for key, codes in held.items() if len(codes) > 1}


def _ingest_partition(
    connection: duckdb.DuckDBPyConnection,
    *,
    registry_key: str,
    path: Path,
    target_keys: tuple[str, ...],
    foreign: bool = False,
    unassigned: bool = False,
) -> None:
    """Normalize one existing approximation partition into candidates."""

    connection.execute(
        "CREATE TEMPORARY TABLE IF NOT EXISTS partition_held_codes "
        "(entity_key VARCHAR, insee_code VARCHAR)"
    )

    snapshot = file_hash(path)
    quality_snapshot = _partition_quality_snapshot(registry_key, path)
    candidate_snapshot = (
        stable_hash({"partition": snapshot, "quality": quality_snapshot})
        if quality_snapshot is not None
        else snapshot
    )
    match_method = "partition_validated" if quality_snapshot is not None else "partition_candidate"
    join = _partition_join(target_keys, foreign=foreign)
    # Steps 14 and 15 carry the decisions already taken in their review IHM.
    columns = {
        row[0]
        for row in connection.execute(
            f"DESCRIBE SELECT * FROM read_parquet('{_sql_path(path)}')"
        ).fetchall()
    }
    validated = "WHEN p.validated THEN 'validated' " if "validated" in columns else ""
    if unassigned:
        entity_select = """
            CAST(NULL AS VARCHAR) AS entity_uri,
            CAST(NULL AS VARCHAR) AS entity_key,
            CAST(NULL AS VARCHAR) AS entity_type,
            CAST(NULL AS VARCHAR) AS cog_row_hash
        """
        join_clause = f"LEFT JOIN cog_entities e ON {join}"
        where_clause = "WHERE e.entity_key IS NULL"
        review_key = f"'{registry_key}:' || p.insee_code || ':' || CAST(p.start_date AS VARCHAR)"
    else:
        entity_select = """
            e.entity_uri,
            e.entity_key,
            e.entity_type,
            e.cog_row_hash
        """
        join_clause = f"""JOIN cog_entities e ON {join}
        LEFT JOIN held_cells h ON h.entity_key = e.entity_key"""
        where_clause = ""
        review_key = "e.entity_key"
    family_type = "p.famille" if foreign else "'unknown'"
    # Only the one-cell-per-code partitions need the later communes added.
    geometry = "CAST(p.geometry AS GEOMETRY('OGC:CRS84'))"
    derivation = "COALESCE(p.geometry_source, 'external_partition') || ':partition'"
    held_cells = ""
    if not unassigned:
        held_cells = f"""held_cells AS (
        SELECT c.entity_key, CAST(ST_CollectionExtract(ST_Union_Agg(q.geometry), 3)
            AS GEOMETRY('OGC:CRS84')) AS geometry
        FROM partition_held_codes c
        JOIN read_parquet('{_sql_path(path)}') q ON q.insee_code = c.insee_code
        WHERE {str(not foreign and 'insee_communes' in target_keys).lower()}
        GROUP BY c.entity_key
    ), """
        geometry = f"COALESCE(h.geometry, {geometry})"
        derivation += " || CASE WHEN h.geometry IS NULL THEN '' ELSE ':with_later_communes' END"
    select_sql = f"""
    WITH {held_cells}raw AS (
        SELECT
            {entity_select},
            p.insee_code AS source_entity_key,
            COALESCE(p.geometry_source, 'external_partition') AS source,
            'partition:{registry_key}:' || p.insee_code || ':' || CAST(p.start_date AS VARCHAR) || ':' || COALESCE(p.geometry_source, 'unknown') AS source_id,
            CAST(p.start_date AS VARCHAR) || '/' || COALESCE(CAST(p.end_date AS VARCHAR), '..') AS source_period,
            '{match_method}' AS match_method,
            0.5 AS match_score,
            CASE {validated}WHEN p.needs_review THEN 'needs_review' ELSE 'proposed' END AS status,
            {geometry} AS geometry,
            sha256(ST_AsBinary({geometry})) AS geometry_hash,
            {derivation} AS derivation,
            CAST(NULL AS VARCHAR) AS graph_path,
            {review_key} AS review_key,
            '{candidate_snapshot}' AS source_snapshot,
            '{snapshot}' AS source_hash,
            COALESCE(p.notes, CASE WHEN p.needs_review THEN 'partition marked needs_review' ELSE NULL END) AS review_reason,
            true AS approximation,
            COALESCE(p.geometry_source, 'external_partition') || ':' || p.insee_code AS component_id,
            p.start_date AS source_start_date,
            p.end_date AS source_end_date,
            {family_type} AS source_entity_type
        FROM read_parquet('{_sql_path(path)}') p
        {join_clause}
        {where_clause}
    ), identified AS (
        SELECT
            *,
            sha256(concat_ws('|', 'partition-candidate-v1', registry_key, source_entity_key, source_id, entity_key, geometry_hash)) AS candidate_id
        FROM raw
        CROSS JOIN (SELECT '{registry_key}' AS registry_key) AS partition_identity
    )
    SELECT
        candidate_id,
        entity_uri,
        source_entity_key,
        COALESCE(entity_type, source_entity_type) AS entity_type,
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
        sha256(concat_ws('|', candidate_id, source_snapshot, source_hash, geometry_hash, match_method, derivation)) AS candidate_hash,
        review_reason,
        approximation,
        component_id,
        source_start_date,
        source_end_date
    FROM identified
    """
    insert_candidate_rows_sql(connection, "contour_candidates", select_sql)


def _ingest_partitions(
    connection: duckdb.DuckDBPyConnection,
    current_stored_data: InfoCurrentStoredData,
    catalog: EntityCatalog | None = None,
) -> None:
    held = held_partition_codes(catalog) if catalog is not None else {}
    connection.execute(
        "CREATE OR REPLACE TEMPORARY TABLE partition_held_codes "
        "(entity_key VARCHAR, insee_code VARCHAR)"
    )
    if held:
        connection.executemany(
            "INSERT INTO partition_held_codes VALUES (?, ?)",
            [(key, code) for key, codes in sorted(held.items()) for code in sorted(codes)],
        )
    partitions = (
        ("morocco_protectorate_1943_1956", ("insee_communes", "insee_collectivites_outremer"), False),
        ("tunisia_protectorate_1943_1956", ("insee_communes", "insee_collectivites_outremer"), False),
        ("algeria_departments_1943_1962", ("insee_communes", "insee_departements"), False),
        ("former_colonies_1943_2007", ("insee_collectivites_outremer",), False),
        ("foreign_territories_1943_current", (), True),
    )
    for registry_key, target_keys, foreign in partitions:
        if registry_key not in current_stored_data.data:
            continue
        metadata = current_stored_data.get_data(registry_key)
        if not isinstance(metadata, GeoParquetFileMetadata):
            logger.warning("Skipping non-Parquet partition %s", registry_key)
            continue
        for unassigned in (False, True):
            _ingest_partition(
                connection,
                registry_key=registry_key,
                path=metadata.path,
                target_keys=target_keys,
                foreign=foreign,
                unassigned=unassigned,
            )


def validate_candidate_geometries(connection: duckdb.DuckDBPyConnection) -> None:
    """Mark invalid candidates for review; never repair them silently.

    The validity checks come from the content-addressed geometry-checks
    cache (see :mod:`rnipp_geo_data_collector.contours.geometry_checks`):
    ``ST_IsValid``/``ST_IsEmpty`` are computed once per distinct geometry
    and reused across passes and runs.  Rows without a geometry hash —
    not canonicalized yet — fall back to the direct checks.  The UPDATE is
    issued unconditionally on every call, appending the review reason again
    on rows a previous call already flagged: the historical semantics, kept
    so the review reports stay byte-identical.
    """

    ensure_geometry_checks(connection)
    connection.execute(
        f"""
        UPDATE contour_candidates
        SET status = 'invalid',
            review_reason = concat_ws('; ', review_reason, 'invalid or empty OGC geometry')
        FROM {CHECKS_TABLE} checks
        WHERE checks.geometry_hash = contour_candidates.geometry_hash
          AND contour_candidates.geometry IS NOT NULL
          AND NOT (checks.is_valid AND NOT checks.is_empty)
        """
    )
    connection.execute(
        """
        UPDATE contour_candidates
        SET status = 'invalid',
            review_reason = concat_ws('; ', review_reason, 'invalid or empty OGC geometry')
        WHERE geometry IS NOT NULL
          AND geometry_hash IS NULL
          AND (NOT ST_IsValid(geometry) OR ST_IsEmpty(geometry))
        """
    )


def load_candidate_info(connection: duckdb.DuckDBPyConnection) -> list[dict[str, Any]]:
    """Read candidate metadata and spatial checks without fetching geometries.

    The spatial checks are read from the content-addressed geometry-checks
    cache (see :mod:`rnipp_geo_data_collector.contours.geometry_checks`)
    instead of being recomputed on every call; rows without a geometry hash
    fall back to the direct checks, so the result is identical to computing
    ``ST_IsValid``/``ST_IsEmpty``/``ST_CRS``/``ST_GeometryType`` per row.
    """

    ensure_geometry_checks(connection)
    columns = [name for name in CANDIDATE_FIELD_NAMES if name != "geometry"]
    selected = ", ".join(f"contour_candidates.{name}" for name in columns)
    result = connection.execute(
        f"""
        SELECT
            {selected},
            contour_candidates.geometry IS NOT NULL AS geometry_present,
            CASE
                WHEN contour_candidates.geometry IS NULL THEN NULL
                WHEN contour_candidates.geometry_hash IS NOT NULL THEN checks.is_valid
                ELSE ST_IsValid(contour_candidates.geometry)
            END AS geometry_valid,
            CASE
                WHEN contour_candidates.geometry IS NULL THEN NULL
                WHEN contour_candidates.geometry_hash IS NOT NULL THEN checks.is_empty
                ELSE ST_IsEmpty(contour_candidates.geometry)
            END AS geometry_empty,
            CASE
                WHEN contour_candidates.geometry IS NULL THEN NULL
                WHEN contour_candidates.geometry_hash IS NOT NULL THEN checks.crs
                ELSE ST_CRS(contour_candidates.geometry)
            END AS crs,
            CASE
                WHEN contour_candidates.geometry IS NULL THEN NULL
                WHEN contour_candidates.geometry_hash IS NOT NULL THEN checks.geometry_type
                ELSE ST_GeometryType(contour_candidates.geometry)
            END AS geometry_type
        FROM contour_candidates
        LEFT JOIN {CHECKS_TABLE} checks
            ON checks.geometry_hash = contour_candidates.geometry_hash
        ORDER BY candidate_id
        """
    )
    names = [item[0] for item in result.description]
    rows = [dict(zip(names, row, strict=True)) for row in result.fetchall()]
    _flag_independent_agreements(connection, rows)
    return rows


def _flag_independent_agreements(
    connection: duckdb.DuckDBPyConnection, rows: list[dict[str, Any]]
) -> None:
    """Flag the sourced partitions that OpenHistoricalMap confirms.

    A fuzzy name match is not accepted alone, but it is an independent
    drawing.  A partition proposed without reservation is confirmed when at
    least one such drawing covers its whole period and all of those that do
    have the same contour within ``INDEPENDENT_AGREEMENT_IOU``.  Drawings of
    another or an unknown period prove nothing and are ignored.
    """

    groups: dict[Any, list[dict[str, Any]]] = defaultdict(list)
    for row in rows:
        if (
            row.get("match_method") in {"partition_validated", "ohm_name_fuzzy"}
            and row.get("status") in {"proposed", "validated"}
            and row.get("entity_key")
            and _geometry_ok(row)
        ):
            groups[row["entity_key"]].append(row)
    for group in groups.values():
        partitions = [r for r in group if r["match_method"] == "partition_validated"]
        if len(partitions) != 1:
            continue
        partition = partitions[0]
        start = _as_date(partition.get("source_start_date"))
        end = _as_date(partition.get("source_end_date"))
        if start is None or end is None:
            continue
        covering = [
            row
            for row in group
            if row is not partition
            and (first := _as_date(row.get("source_start_date"))) is not None
            and first <= start
            and ((last := _as_date(row.get("source_end_date"))) is None or last >= end)
        ]
        if not covering:
            continue
        # Foreign outlines may carry self-touching rings: compare repaired
        # copies, the exported geometries are left untouched.
        lowest = connection.execute(
            f"""
            WITH p AS (
                SELECT ST_MakeValid(geometry) AS g FROM contour_candidates
                WHERE candidate_id = ?
            ), o AS (
                SELECT ST_MakeValid(geometry) AS g FROM contour_candidates
                WHERE candidate_id IN ({", ".join("?" for _ in covering)})
            )
            SELECT min(
                ST_Area(ST_Intersection(p.g, o.g)) / ST_Area(ST_Union(p.g, o.g))
            ) FROM p, o
            """,
            [partition["candidate_id"], *(row["candidate_id"] for row in covering)],
        ).fetchone()
        partition["independent_agreement"] = (
            lowest is not None
            and lowest[0] is not None
            and lowest[0] >= INDEPENDENT_AGREEMENT_IOU
        )


ASSIGNMENT_COLUMNS = (
    "assignment_id",
    "entity_key",
    "entity_uri",
    "cog_row_hash",
    "candidate_id",
    "candidate_hash",
    "decision",
    "reason",
    "rules_version",
    "review_key",
    "provenance_id",
)
PROVENANCE_COLUMNS = (
    "provenance_id",
    "candidate_id",
    "candidate_hash",
    "entity_uri",
    "cog_row_hash",
    "source",
    "source_id",
    "source_snapshot",
    "source_hash",
    "geometry_hash",
    "geometry_method",
    "approximation",
    "source_period",
    "review_status",
    "rules_version",
)


def _write_dict_table(
    connection: duckdb.DuckDBPyConnection,
    table_name: str,
    columns: tuple[str, ...],
    rows: list[dict[str, Any]],
    output_path: Path,
    *,
    boolean_columns: Iterable[str] = (),
) -> None:
    connection.execute(f"DROP TABLE IF EXISTS {table_name}")
    boolean_names = set(boolean_columns)
    column_definitions = [
        f"{name} BOOLEAN" if name in boolean_names else f"{name} VARCHAR"
        for name in columns
    ]
    connection.execute(
        f"CREATE TABLE {table_name} ({', '.join(column_definitions)})"
    )
    if rows:
        connection.executemany(
            f"INSERT INTO {table_name} ({', '.join(columns)}) VALUES ({', '.join('?' for _ in columns)})",
            [[row.get(column) for column in columns] for row in rows],
        )
    connection.execute(
        f"COPY (SELECT * FROM {table_name} ORDER BY {columns[0]}) TO '{_sql_path(output_path)}' (FORMAT PARQUET)"
    )


def write_assignment_tables(
    connection: duckdb.DuckDBPyConnection,
    current_stored_data: InfoCurrentStoredData,
    output_dir: Path,
    computation: AssignmentComputation,
) -> dict[str, Path]:
    """Persist assignments and provenance as separate technical deliverables."""

    output_dir.mkdir(parents=True, exist_ok=True)
    assignment_path = output_dir / "contour_assignments.parquet"
    provenance_path = output_dir / "contour_provenance.parquet"
    _write_dict_table(connection, "contour_assignments", ASSIGNMENT_COLUMNS, computation.assignments, assignment_path)
    _write_dict_table(
        connection,
        "contour_provenance",
        PROVENANCE_COLUMNS,
        computation.provenance,
        provenance_path,
        boolean_columns={"approximation"},
    )
    for key, path in (("contour_assignments", assignment_path), ("contour_provenance", provenance_path)):
        metadata = GeoParquetFileMetadata(
            path=path,
            colnames=[
                BooleanColumnDataType(name=column)
                if key == "contour_provenance" and column == "approximation"
                else StringColumnDataType(name=column)
                for column in (
                    ASSIGNMENT_COLUMNS
                    if key == "contour_assignments"
                    else PROVENANCE_COLUMNS
                )
            ],
        )
        if key in current_stored_data.data:
            current_stored_data.replace_data(key=key, value=metadata)
        else:
            current_stored_data.add_data(key=key, value=metadata)
    return {"assignments": assignment_path, "provenance": provenance_path}


def write_resolution_reports(
    output_dir: Path,
    computation: AssignmentComputation,
    *,
    catalog: EntityCatalog,
    previous_manifest: Mapping[str, Any] | None = None,
    decisions: Mapping[str, Any] | None = None,
) -> dict[str, Path]:
    """Write the mandatory review, quality and annual-delta reports."""

    output_dir.mkdir(parents=True, exist_ok=True)
    review_path = write_csv_atomic(
        output_dir / "review_queue.csv",
        ["entity_key", "entity_uri", "cog_row_hash", "candidate_id", "candidate_hash", "review_key", "reason"],
        computation.review_queue,
    )
    quality_path = write_csv_atomic(
        output_dir / "quality_report.csv",
        ["severity", "code", "entity_uri", "candidate_id", "message"],
        computation.quality_issues,
    )
    previous_rows = (previous_manifest or {}).get("cog_row_hashes", {})
    previous_decision_data = (previous_manifest or {}).get("decisions", {}) or {}
    previous_decisions = previous_decision_data.get("bindings", previous_decision_data)
    delta = annual_delta_rows(
        catalog.row_hashes,
        previous_rows,
        previous_decisions=previous_decisions,
        current_decisions=decisions or {},
    )
    delta_path = write_csv_atomic(
        output_dir / "annual_delta.csv",
        ["change_type", "entity_uri", "previous_cog_row_hash", "cog_row_hash", "decision_status", "reason", "decision_key"],
        delta,
    )
    return {"review_queue": review_path, "quality_report": quality_path, "annual_delta": delta_path}


@dataclass
class ResolutionResult:
    catalog: EntityCatalog
    computation: AssignmentComputation
    candidate_path: Path
    output_paths: dict[str, Path]


def _derivation_blocked_targets(
    catalog: EntityCatalog,
    candidate_info: Iterable[Mapping[str, Any]],
    computation: AssignmentComputation,
    decisions: Iterable[Mapping[str, Any]],
    *,
    exempt: Iterable[str] = (),
) -> set[str]:
    """Protect explicit human review and already ambiguous direct evidence.

    Entities listed in ``exempt`` are rule R6 targets: competing review-grade
    direct candidates (fuzzy, graph clones, ambiguous evidence) no longer
    block their deduction planning, because the deterministic department
    union supersedes them at acceptance time.  A human acceptance still blocks
    every entity, exempt or not, as long as the accepted candidate is there:
    when a rule produced it, the rule must run again to produce it.  A
    rejection only discards its own candidate: the reviewer found no right
    contour, which a rule may provide.
    """

    candidate_info = list(candidate_info)
    # ``None``: a decision on the entity as a whole.
    present = {None, *(c.get("candidate_id") for c in candidate_info)}
    rows = {row["entity_key"]: row for row in catalog.rows}
    decision_uris = {
        decision.get("entity_uri")
        for decision in decisions
        if decision.get("entity_uri") is not None
        and decision.get("decision") != "reject"
        and decision.get("candidate_id") in present
    }
    blocked = {
        key for key, row in rows.items() if row.get("entity_uri") in decision_uris
    }
    exempt_keys = set(exempt)
    groups: dict[str, list[Mapping[str, Any]]] = defaultdict(list)
    for candidate in candidate_info:
        entity_key = candidate.get("entity_key")
        if (
            isinstance(entity_key, str)
            and entity_key in rows
            and candidate.get("source") != DERIVED_SOURCE
        ):
            groups[entity_key].append(candidate)
    for entity_key, group in groups.items():
        if entity_key in computation.resolved:
            continue
        if entity_key in exempt_keys:
            continue
        usable = [
            candidate
            for candidate in group
            if candidate.get("geometry_present", True) is True
            and candidate.get("geometry_valid") is not False
            and candidate.get("status") not in {"incomplete", "invalid"}
        ]
        if len(usable) > 1:
            blocked.add(entity_key)
        elif usable and (
            usable[0].get("match_method") not in AUTO_MATCH_METHODS
            or usable[0].get("status") == "needs_review"
        ):
            if usable[0].get("match_method") in DEDUCTION_EVIDENCE_METHODS:
                # Admin Express associated/difference candidates are the
                # evidence rules R1/R2 consume or recompute under the rule
                # preconditions; their review status is the artifact those
                # rules replace and must not block the deduction planning.
                # Human decisions still block through decision_uris above.
                continue
            # Do not use a new graph deduction to bypass a fuzzy, partition
            # or otherwise explicitly review-requiring direct candidate.
            blocked.add(entity_key)
    return blocked


def resolve_contour_candidates(
    duckdb_connection: duckdb.DuckDBPyConnection,
    current_stored_data: InfoCurrentStoredData,
    output_dir: Path,
    *,
    review_file: str | Path | None = None,
    rules_version: str = DEFAULT_RULES_VERSION,
    previous_manifest: Mapping[str, Any] | None = None,
) -> ResolutionResult:
    """Step 16 — assemble and resolve all candidates without network access."""

    output_dir.mkdir(parents=True, exist_ok=True)
    catalog = load_entity_catalog(duckdb_connection, current_stored_data)
    create_entity_table(duckdb_connection, catalog)
    create_base_geometry_view(duckdb_connection, catalog)
    create_candidate_table(duckdb_connection, "contour_candidates")
    _ingest_admin_express(duckdb_connection)
    _ingest_normalized_candidates(duckdb_connection, current_stored_data, "contour_candidates_osm")
    _ingest_normalized_candidates(duckdb_connection, current_stored_data, "contour_candidates_ohm")
    _ingest_normalized_candidates(
        duckdb_connection, current_stored_data, "contour_candidates_french_communes"
    )
    _ingest_normalized_candidates(
        duckdb_connection,
        current_stored_data,
        "contour_candidates_recursive_voronoi",
    )
    _ingest_partitions(duckdb_connection, current_stored_data, catalog)
    # Canonicalize before validating: the canonicalization fills the
    # geometry hashes the geometry-checks cache is keyed by, so the
    # validation reads the checks instead of recomputing ST_IsValid on the
    # whole table.  The two orders are equivalent — make_candidate keeps an
    # existing status, and the validation only ever sets 'invalid'.
    canonicalize_candidate_table(duckdb_connection, "contour_candidates")
    validate_candidate_geometries(duckdb_connection)
    current_decisions = load_review_decisions(
        review_file, rules_version=rules_version
    )
    annual_decisions = previous_review_decisions(
        previous_manifest, rules_version=rules_version
    )
    decisions = list(
        merge_review_decisions(current_decisions, annual_decisions)
    )
    previous_candidate_hashes = (
        previous_manifest.get("candidate_hashes", {})
        if previous_manifest is not None
        else None
    )
    candidate_info = load_candidate_info(duckdb_connection)
    computation = compute_assignments(
        catalog,
        candidate_info,
        decisions=decisions,
        rules_version=rules_version,
        previous_candidate_hashes=previous_candidate_hashes,
        check_missing_decisions=False,
    )

    # A deduction can become a known source for a later link in the history
    # graph.  Re-resolve after each batch so chains propagate to a fixed point,
    # while attempted specs prevent invalid deductions from being retried.
    # Once the event-driven rules are exhausted, a commune absorbed then
    # re-established takes back its later contour, and the chain resumes.
    attempted: set[str] = set()
    exhausted = False
    while True:
        blocked_targets = _derivation_blocked_targets(
            catalog, candidate_info, computation, decisions
        )
        specs = (
            []
            if exhausted
            else plan_historical_deductions(
                catalog,
                candidate_info,
                computation.resolved,
                blocked_targets=blocked_targets,
                attempted=attempted,
            )
        )
        last_resort = not specs
        if last_resort:
            specs = plan_reinstated_communes(
                catalog,
                candidate_info,
                computation.resolved,
                blocked_targets=blocked_targets,
                attempted=attempted,
            )
        if not specs:
            break
        attempted.update(spec.spec_id for spec in specs)
        inserted = apply_historical_deductions(duckdb_connection, specs)
        if not inserted:
            if last_resort:
                break
            exhausted = True
            continue
        canonicalize_candidate_table(duckdb_connection, "contour_candidates")
        validate_candidate_geometries(duckdb_connection)
        candidate_info = load_candidate_info(duckdb_connection)
        updated = compute_assignments(
            catalog,
            candidate_info,
            decisions=decisions,
            rules_version=rules_version,
            previous_candidate_hashes=previous_candidate_hashes,
            check_missing_decisions=False,
        )
        exhausted = set(updated.resolved) == set(computation.resolved)
        computation = updated
        if exhausted and last_resort:
            break

    # Rule R6 — historical metropolitan department rows that the event-driven
    # rules R0–R5 could not settle derive their contour from the union of
    # their member communes (COG ``parent_uri`` membership with period
    # overlap, completed through the resolved commune successor frontier).
    # Its sources are already-resolved commune contours, so one pass is
    # enough; a department whose membership cannot be completed stays review
    # evidence.  Competing review-grade direct candidates are exempted from
    # the derivation block for these targets only: the union candidate takes
    # precedence at acceptance time and the alternatives stay visible.
    union_targets = department_commune_union_targets(catalog) - set(
        computation.resolved
    )
    if union_targets:
        union_blocked = _derivation_blocked_targets(
            catalog, candidate_info, computation, decisions, exempt=union_targets
        )
        specs = plan_department_commune_unions(
            catalog,
            candidate_info,
            computation.resolved,
            blocked_targets=union_blocked,
        )
        if specs:
            inserted = apply_historical_deductions(duckdb_connection, specs)
            if inserted:
                canonicalize_candidate_table(duckdb_connection, "contour_candidates")
                validate_candidate_geometries(duckdb_connection)
                candidate_info = load_candidate_info(duckdb_connection)
                computation = compute_assignments(
                    catalog,
                    candidate_info,
                    decisions=decisions,
                    rules_version=rules_version,
                    previous_candidate_hashes=previous_candidate_hashes,
                    check_missing_decisions=False,
                )

    candidate_path = write_candidate_parquet(
        duckdb_connection, output_dir / "contour_candidates.parquet", "contour_candidates"
    )
    register_candidate_parquet(current_stored_data, "contour_candidates", candidate_path)
    # The Parquet canonicalization is idempotent, but reload once more so the
    # assignments and all hashed decision bindings describe the exported rows.
    candidate_info = load_candidate_info(duckdb_connection)
    computation = compute_assignments(
        catalog,
        candidate_info,
        decisions=decisions,
        rules_version=rules_version,
        previous_candidate_hashes=previous_candidate_hashes,
        check_missing_decisions=False,
    )
    computation = withhold_incoherent_contours(
        duckdb_connection, catalog, computation
    )
    output_paths = write_assignment_tables(
        duckdb_connection, current_stored_data, output_dir, computation
    )
    output_paths.update(
        write_resolution_reports(
            output_dir,
            computation,
            catalog=catalog,
            previous_manifest=previous_manifest,
            decisions={
                _decision_key(row): row for row in computation.applied_decisions
            },
        )
    )
    return ResolutionResult(catalog, computation, candidate_path, output_paths)
