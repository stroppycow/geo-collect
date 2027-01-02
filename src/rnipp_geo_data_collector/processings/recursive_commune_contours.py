"""Recursive orchestration of the French-commune contour rules (rule R4).

Step 09b runs between the candidate acquisitions and the network-free step
16.  It closes rules R0-R3 in memory (the same deduction engine and guards
step 16 applies), then plans a recursive Voronoi partition — rule R4 — for
every qualified commune fusion whose target contour is known and whose
predecessors have no candidate at all.  OSM place seeds are acquired for
those predecessors (cache-first, offline-capable, one request per plan), the
diagram is computed in a metric CRS and clipped to the resolved target
contour, and the cells are re-injected as rule candidates.  Closure and
planning repeat until no new plan or candidate appears.

The R4 candidates carry the target period, ``approximation=true`` and the
full provenance required by the rule (target contour hash, OSM node
identifiers and response hashes, event, rule).  They are exported to their
own Parquet, which step 16 ingests together with the other candidate sources
and resolves deterministically; this module never writes final assignments.
"""

from __future__ import annotations

import json
import logging
from collections.abc import Collection, Iterable, Mapping
from collections.abc import Set as AbstractSet
from dataclasses import dataclass
from functools import partial
from pathlib import Path
from typing import Any

import duckdb

from ..acquisition.config import AcquisitionConfig
from ..contours.deduction import (
    DERIVED_SOURCE,
    RULE_CADASTRE_PARTITION,
    RULE_RECURSIVE_VORONOI,
    SHARED_TERRITORY_METHOD,
    _ambiguous_keys,
    _cyclic_keys,
    _event_groups,
    _missing,
    _target_period,
    absorbed_communes,
    apply_historical_deductions,
    plan_historical_deductions,
    plan_reinstated_communes,
)
from ..contours.entities import (
    EntityCatalog,
    create_base_geometry_view,
    create_entity_table,
    load_entity_catalog,
)
from ..contours.model import (
    CANDIDATE_FIELD_NAMES,
    DEFAULT_RULES_VERSION,
    load_review_decisions,
    merge_review_decisions,
    previous_review_decisions,
    stable_hash,
)
from ..contours.reports import write_csv_atomic
from ..contours.resolution import (
    _derivation_blocked_targets,
    _ingest_admin_express,
    _ingest_normalized_candidates,
    _ingest_partitions,
    compute_assignments,
    load_candidate_info,
    validate_candidate_geometries,
)
from ..contours.store import (
    canonicalize_candidate_table,
    create_candidate_table,
    fetch_dictionary_rows,
    register_candidate_parquet,
    sql_string,
)
from ..metadata import InfoCurrentStoredData
from .cadastre_contours import (
    CADASTRE_DERIVED_MATCH_METHOD,
    CADASTRE_MATCH_SCORE,
    CADASTRE_SEED_SOURCE,
    CadastrePlan,
    CadastreSections,
    CommuneLineage,
    build_cadastre_partitions,
    use_cadastre_cells,
)
from .french_commune_candidates import (
    VORONOI_AREA_RELATIVE_TOLERANCE,
    PlaceSeedRequest,
    _acquire_and_prepare_seeds,
    _acquire_place_candidates,
    _compute_voronoi_cells_for_target,
    _insert_admin_centre_seed,
    _insert_osm_seed,
    _metric_crs_for_geometry,
    _select_place_seed_for_target,
    _voronoi_coverage_ok,
    _voronoi_quality_metrics,
)
from .shared_territory import build_shared_territories, plan_shared_territories
from .wikidata_places import WIKIDATA_ABSORBED_SEED_SOURCE, WikidataPlaces

logger = logging.getLogger(__name__)

RECURSIVE_VORONOI_REGISTRY_KEY = "contour_candidates_recursive_voronoi"
RECURSIVE_VORONOI_MATCH_METHOD = "cog_osm_voronoi"
RECURSIVE_VORONOI_MATCH_SCORE = 0.25
CANDIDATE_TABLE = "contour_candidates"
# Minimum metric-CRS buffer around the target while clipping Voronoi cells,
# so the final intersection with the exact CRS84 target tiles it without the
# chord artifacts a vertex-only ST_Transform would leave (see
# ``_compute_voronoi_cells_for_target``).  The effective margin grows with
# 5% of the target diagonal, which dominates for large synthetic contours.
RECURSIVE_VORONOI_CLIP_MARGIN_M = 2000.0


@dataclass(frozen=True)
class RecursiveVoronoiPlan:
    """One recursive Voronoi partition of a known fusion target.

    ``unknown_sources`` are the predecessor COG rows without any candidate;
    ``reserved_candidate_ids`` are the resolved contours of the known
    predecessors, subtracted from the target before the diagram is computed
    so the cells and the known contours partition it exactly.
    """

    plan_id: str
    event_uri: str
    target_key: str
    target_code: str | None
    target_candidate_id: str
    target_geometry_hash: str
    unknown_sources: tuple[dict[str, Any], ...]
    reserved_candidate_ids: tuple[str, ...]
    graph_path: str


def _target_geometry_sql(plan: RecursiveVoronoiPlan) -> str:
    """Return the single-row CRS84 expression of the resolved target contour."""

    return (
        f"(SELECT c.geometry FROM {CANDIDATE_TABLE} c "
        f"WHERE c.candidate_id = {sql_string(plan.target_candidate_id)})"
    )


def _reserved_union_sql(plan: RecursiveVoronoiPlan) -> str:
    """Return the single-row expression of the known predecessors' union."""

    values = ", ".join(
        sql_string(candidate_id) for candidate_id in plan.reserved_candidate_ids
    )
    return (
        f"(SELECT ST_Union_Agg(c.geometry) FROM {CANDIDATE_TABLE} c "
        f"WHERE c.candidate_id IN ({values}))"
    )


def _partition_target_sql(plan: RecursiveVoronoiPlan) -> str:
    """Return the geometry the Voronoi diagram must exactly cover.

    Without known predecessors this is the target contour; with them it is
    the target minus the reserved (known-predecessor) contours, so cells and
    reserved contours partition the target without overlap.
    """

    target = _target_geometry_sql(plan)
    if not plan.reserved_candidate_ids:
        return target
    reserved = _reserved_union_sql(plan)
    return f"(SELECT ST_CollectionExtract(ST_Difference({target}, {reserved}), 3))"


def _date_sql(value: Any) -> str:
    if _missing(value):
        return "NULL"
    if hasattr(value, "isoformat"):
        return sql_string(str(value.isoformat())[:10])
    return sql_string(str(value)[:10])


def _resolve_to_fixed_point(
    connection: duckdb.DuckDBPyConnection,
    catalog: EntityCatalog,
    *,
    decisions: list[dict[str, Any]],
    rules_version: str,
    previous_candidate_hashes: Mapping[str, str] | None,
    attempted: set[str],
) -> tuple[list[dict[str, Any]], Any]:
    """Run the step-16 deduction closure to a fixed point.

    The loop mirrors ``resolve_contour_candidates`` exactly — same guards,
    same acceptance, same re-resolution after each inserted batch — so the
    in-memory state this module plans R4 against is the state step 16 will
    rebuild.  ``attempted`` is shared across rounds so an invalid deduction
    is never retried while new R4 candidates accumulate.
    """

    candidate_info = load_candidate_info(connection)
    computation = compute_assignments(
        catalog,
        candidate_info,
        decisions=decisions,
        rules_version=rules_version,
        previous_candidate_hashes=previous_candidate_hashes,
        check_missing_decisions=False,
    )
    while True:
        blocked_targets = _derivation_blocked_targets(
            catalog, candidate_info, computation, decisions
        )
        specs = plan_historical_deductions(
            catalog,
            candidate_info,
            computation.resolved,
            blocked_targets=blocked_targets,
            attempted=attempted,
        )
        if not specs:
            break
        attempted.update(spec.spec_id for spec in specs)
        inserted = apply_historical_deductions(connection, specs)
        if not inserted:
            break
        canonicalize_candidate_table(connection, CANDIDATE_TABLE)
        validate_candidate_geometries(connection)
        candidate_info = load_candidate_info(connection)
        updated = compute_assignments(
            catalog,
            candidate_info,
            decisions=decisions,
            rules_version=rules_version,
            previous_candidate_hashes=previous_candidate_hashes,
            check_missing_decisions=False,
        )
        if set(updated.resolved) == set(computation.resolved):
            computation = updated
            break
        computation = updated
    return candidate_info, computation


def _plan_recursive_voronoi(
    catalog: EntityCatalog,
    candidate_info: Iterable[Mapping[str, Any]],
    resolved: Mapping[str, str],
    *,
    blocked_targets: Iterable[str] = (),
    excluded_plan_ids: Iterable[str] = (),
) -> list[RecursiveVoronoiPlan]:
    """Plan R4 only after the R0-R3 closure, for fully seedable groups.

    A qualified fusion is planned when its target is resolved, at least two
    predecessors are unresolved, and every unresolved predecessor has no
    candidate at all: a predecessor with any evidence is left to rules R1/R2
    or to human review instead of being re-partitioned here.  Ambiguous,
    many-to-many, cross-type and cyclic events, entities bound to a human
    decision, and predecessors without a usable COG period stay out of the
    plan; an INSEE code reused after an interruption never blocks a plan.
    """

    candidates = [dict(candidate) for candidate in candidate_info]
    by_id = {
        str(candidate["candidate_id"]): candidate
        for candidate in candidates
        if candidate.get("candidate_id") is not None
    }
    has_candidate: set[str] = set()
    for candidate in candidates:
        entity_key = candidate.get("entity_key")
        if isinstance(entity_key, str):
            has_candidate.add(entity_key)
    events = _event_groups(catalog)
    blocked_keys = _ambiguous_keys(catalog) | _cyclic_keys(events)
    blocked = set(blocked_targets)
    excluded = set(excluded_plan_ids)
    plans: list[RecursiveVoronoiPlan] = []
    for event in events:
        if event.operation != "fusion":
            continue
        event_keys = {row["entity_key"] for row in (*event.ending, *event.starting)}
        if event_keys & blocked_keys:
            continue
        target = event.starting[0]
        target_key = target["entity_key"]
        if target_key not in resolved:
            continue
        target_candidate = by_id.get(str(resolved[target_key]))
        if (
            target_candidate is None
            or target_candidate.get("entity_key") != target_key
        ):
            continue
        unknown = [
            row for row in event.ending if row["entity_key"] not in resolved
        ]
        if len(unknown) < 2:
            # Zero: rules R1-R3 already closed the event (R5 consistency).
            # One: rule R2 computes the unique missing predecessor.
            continue
        if any(row["entity_key"] in has_candidate for row in unknown):
            continue
        if any(row["entity_key"] in blocked for row in unknown):
            continue
        if any(_target_period(row) is None for row in unknown):
            continue
        reserved = tuple(
            str(resolved[row["entity_key"]])
            for row in event.ending
            if row["entity_key"] in resolved
        )
        plan_id = stable_hash(
            {
                "namespace": "recursive-voronoi-v1",
                "event_uri": event.uri,
                "target_key": target_key,
                "source_keys": tuple(
                    sorted(str(row["entity_key"]) for row in unknown)
                ),
                "target_geometry_hash": str(
                    target_candidate.get("geometry_hash") or ""
                ),
            }
        )
        if plan_id in excluded:
            continue
        plans.append(
            RecursiveVoronoiPlan(
                plan_id=plan_id,
                event_uri=event.uri,
                target_key=target_key,
                target_code=target.get("insee_code"),
                target_candidate_id=str(resolved[target_key]),
                target_geometry_hash=str(
                    target_candidate.get("geometry_hash") or ""
                ),
                unknown_sources=tuple(unknown),
                reserved_candidate_ids=reserved,
                graph_path=json.dumps(event.edges, ensure_ascii=False),
            )
        )
    return sorted(plans, key=lambda plan: plan.plan_id)


def _prepare_recursive_seeds(
    connection: duckdb.DuckDBPyConnection,
    plans: list[RecursiveVoronoiPlan],
    acquisition_errors: dict[str, str],
    wikidata: WikidataPlaces | None = None,
    absorbed: Mapping[str, Collection[str]] | None = None,
    *,
    last_resort: bool = True,
) -> tuple[list[RecursiveVoronoiPlan], list[dict[str, Any]]]:
    """Locate the seat of each unknown predecessor, or report the gaps."""

    connection.execute("DROP TABLE IF EXISTS fc_voronoi_seeds")
    connection.execute(
        """
        CREATE TEMPORARY TABLE fc_voronoi_seeds (
            plan_id VARCHAR,
            source_key VARCHAR,
            seed_geometry GEOMETRY('OGC:CRS84'),
            seed_source VARCHAR,
            seed_id VARCHAR,
            response_hash VARCHAR
        )
        """
    )
    ready: list[RecursiveVoronoiPlan] = []
    report: list[dict[str, Any]] = []
    for plan in plans:
        partition_sql = _partition_target_sql(plan)
        missing: list[dict[str, Any]] = []
        for source in plan.unknown_sources:
            node = _select_place_seed_for_target(
                connection,
                plan.plan_id,
                str(source["entity_key"]),
                source.get("insee_code"),
                partition_sql,
            )
            if node is not None:
                _insert_osm_seed(
                    connection, plan.plan_id, str(source["entity_key"]), node
                )
                continue
            if last_resort and wikidata is not None and wikidata.insert_seed(
                connection, plan.plan_id, source, partition_sql
            ):
                continue
            missing.append(source)
        if len(missing) == 1 and _insert_admin_centre_seed(
            connection, plan.plan_id, missing[0], plan.target_code, partition_sql
        ):
            missing = []
        if missing:
            reason = "missing or ambiguous OSM place seeds for: " + ", ".join(
                str(source.get("label") or source["entity_key"]) for source in missing
            )
            if plan.plan_id in acquisition_errors:
                reason += "; " + acquisition_errors[plan.plan_id]
            report.append(
                {
                    "plan_id": plan.plan_id,
                    "event_uri": plan.event_uri,
                    "target_entity_key": plan.target_key,
                    "mode": "voronoi_incomplete",
                    "reason": reason,
                    "candidates": 0,
                }
            )
            continue
        if wikidata is not None and absorbed:
            wikidata.insert_absorbed_seeds(
                connection, plan.plan_id, plan.unknown_sources, absorbed, partition_sql
            )
        ready.append(plan)
    return ready, report


def _insert_rule_candidate(
    connection: duckdb.DuckDBPyConnection,
    *,
    entity_key: str,
    source_id: str,
    component_id: str,
    period: tuple[str, Any, Any],
    match_method: str,
    match_score: float,
    geometry_sql: str,
    derivation: str,
    graph_path: str,
    source_snapshot: str,
    source_hash: str,
) -> None:
    """Insert one approximate rule contour carrying the period of its row."""

    source_period, source_start, source_end = period
    connection.execute(
        f"""
        INSERT INTO {CANDIDATE_TABLE} ({", ".join(CANDIDATE_FIELD_NAMES)})
        SELECT
            CAST(NULL AS VARCHAR) AS candidate_id,
            e.entity_uri,
            e.entity_key AS source_entity_key,
            e.entity_type,
            e.cog_row_hash,
            {sql_string(DERIVED_SOURCE)} AS source,
            {sql_string(source_id)} AS source_id,
            {sql_string(source_period)} AS source_period,
            {sql_string(match_method)} AS match_method,
            {match_score} AS match_score,
            'proposed' AS status,
            cell.geometry AS geometry,
            sha256(ST_AsBinary(cell.geometry)) AS geometry_hash,
            {sql_string(derivation)} AS derivation,
            {sql_string(graph_path)} AS graph_path,
            e.entity_key AS review_key,
            e.entity_key,
            {sql_string(source_snapshot)} AS source_snapshot,
            {sql_string(source_hash)} AS source_hash,
            CAST(NULL AS VARCHAR) AS candidate_hash,
            CAST(NULL AS VARCHAR) AS review_reason,
            TRUE AS approximation,
            {sql_string(component_id)} AS component_id,
            {_date_sql(source_start)} AS source_start_date,
            {_date_sql(source_end)} AS source_end_date
        FROM ({geometry_sql}) cell
        JOIN cog_entities e ON e.entity_key = {sql_string(entity_key)}
        WHERE cell.geometry IS NOT NULL
          AND ST_IsValid(cell.geometry)
          AND NOT ST_IsEmpty(cell.geometry)
          AND ST_GeometryType(cell.geometry) IN ('POLYGON', 'MULTIPOLYGON')
        """
    )


def _insert_recursive_voronoi_candidates(
    connection: duckdb.DuckDBPyConnection,
    plans: list[RecursiveVoronoiPlan],
    cadastre_plans: AbstractSet[str] = frozenset(),
) -> tuple[int, list[dict[str, Any]]]:
    """Validate each partition and insert its cells as rule candidates.

    The plans listed in ``cadastre_plans`` already own surveyed cells.
    """

    before_row = connection.execute(
        f"SELECT count(*) FROM {CANDIDATE_TABLE}"
    ).fetchone()
    before_total = int(before_row[0]) if before_row is not None else 0
    report: list[dict[str, Any]] = []
    for plan in plans:
        partition_sql = _partition_target_sql(plan)
        try:
            if plan.plan_id in cadastre_plans:
                use_cadastre_cells(connection, plan.plan_id)
            else:
                metric_crs = _metric_crs_for_geometry(connection, partition_sql)
                _compute_voronoi_cells_for_target(
                    connection,
                    plan.plan_id,
                    partition_sql,
                    metric_crs,
                    clip_margin_m=RECURSIVE_VORONOI_CLIP_MARGIN_M,
                )
        except (duckdb.Error, ValueError) as error:
            report.append(
                {
                    "plan_id": plan.plan_id,
                    "event_uri": plan.event_uri,
                    "target_entity_key": plan.target_key,
                    "mode": "voronoi_invalid",
                    "reason": str(error),
                    "candidates": 0,
                }
            )
            continue
        cells = fetch_dictionary_rows(
            connection,
            f"""
            SELECT
                source_key,
                ST_IsValid(geometry) AS valid,
                ST_IsEmpty(geometry) AS empty,
                ST_GeometryType(geometry) AS geometry_type
            FROM fc_voronoi_cells
            WHERE plan_id = {sql_string(plan.plan_id)}
            """,
        )
        expected = {str(source["entity_key"]) for source in plan.unknown_sources}
        valid = (
            {row["source_key"] for row in cells} == expected
            and len(cells) == len(expected)
            and all(
                row["valid"] is True
                and row["empty"] is False
                and row["geometry_type"] in {"POLYGON", "MULTIPOLYGON"}
                for row in cells
            )
        )
        if not valid:
            report.append(
                {
                    "plan_id": plan.plan_id,
                    "event_uri": plan.event_uri,
                    "target_entity_key": plan.target_key,
                    "mode": "voronoi_invalid",
                    "reason": "Voronoi produced missing, empty, or invalid cells",
                    "candidates": 0,
                }
            )
            continue
        if plan.reserved_candidate_ids:
            reserved_check = connection.execute(
                f"""
                SELECT ST_Area(ST_Difference(r.geometry, t.geometry))
                    <= {VORONOI_AREA_RELATIVE_TOLERANCE} * ST_Area(t.geometry)
                    AS covered
                FROM (SELECT ({_target_geometry_sql(plan)}) AS geometry) t,
                     (SELECT ({_reserved_union_sql(plan)}) AS geometry) r
                """
            ).fetchone()
            if reserved_check is None or reserved_check[0] is not True:
                report.append(
                    {
                        "plan_id": plan.plan_id,
                        "event_uri": plan.event_uri,
                        "target_entity_key": plan.target_key,
                        "mode": "voronoi_invalid",
                        "reason": "known predecessor contours are not covered by the target",
                        "candidates": 0,
                    }
                )
                continue
        try:
            quality = _voronoi_quality_metrics(connection, partition_sql)
        except duckdb.Error as error:
            report.append(
                {
                    "plan_id": plan.plan_id,
                    "event_uri": plan.event_uri,
                    "target_entity_key": plan.target_key,
                    "mode": "voronoi_invalid",
                    "reason": f"Voronoi quality validation failed: {error}",
                    "candidates": 0,
                }
            )
            continue
        overlaps_ok = quality is not None and (quality["overlapping_pairs"] or 0) == 0
        if not _voronoi_coverage_ok(quality) or not overlaps_ok:
            if quality is None:
                detail = "unavailable"
            else:
                missing = quality["missing_area_m2"]
                extra = quality["extra_area_m2"]
                missing_text = (
                    f"{missing:.6f}" if missing is not None else "unavailable"
                )
                extra_text = f"{extra:.6f}" if extra is not None else "unavailable"
                detail = (
                    f"missing={missing_text} m², extra={extra_text} m², "
                    f"overlapping_pairs={quality['overlapping_pairs']}"
                )
            report.append(
                {
                    "plan_id": plan.plan_id,
                    "event_uri": plan.event_uri,
                    "target_entity_key": plan.target_key,
                    "mode": "voronoi_invalid",
                    "reason": f"Voronoi coverage/overlap validation failed ({detail})",
                    "candidates": 0,
                }
            )
            continue
        seed_rows = fetch_dictionary_rows(
            connection,
            f"""
            SELECT source_key, seed_source, seed_id, response_hash
            FROM fc_voronoi_seeds
            WHERE plan_id = {sql_string(plan.plan_id)}
            ORDER BY seed_source = {sql_string(WIKIDATA_ABSORBED_SEED_SOURCE)}, seed_id
            """,
        )
        # The own seat comes first, then those of the absorbed communes.
        seeds_by_source: dict[str, list[dict[str, Any]]] = {}
        for row in seed_rows:
            seeds_by_source.setdefault(str(row["source_key"]), []).append(row)
        graph_path = plan.graph_path
        for source in plan.unknown_sources:
            entity_key = str(source["entity_key"])
            seeds = seeds_by_source.get(entity_key)
            period = _target_period(source)
            if not seeds or period is None:
                continue
            seed = seeds[0]
            source_period = period[0]
            surveyed = seed["seed_source"] == CADASTRE_SEED_SOURCE
            match_method = (
                CADASTRE_DERIVED_MATCH_METHOD
                if surveyed
                else RECURSIVE_VORONOI_MATCH_METHOD
            )
            match_score = (
                CADASTRE_MATCH_SCORE if surveyed else RECURSIVE_VORONOI_MATCH_SCORE
            )
            rule = RULE_CADASTRE_PARTITION if surveyed else RULE_RECURSIVE_VORONOI
            seed_identities = [
                {
                    "entity_key": entity_key,
                    "seed_source": str(row["seed_source"]),
                    "seed_id": str(row["seed_id"]),
                    "response_hash": str(row["response_hash"]),
                }
                for row in seeds
            ]
            derivation = json.dumps(
                {
                    "rule": rule,
                    "event_uri": plan.event_uri,
                    "target_entity_key": plan.target_key,
                    "target_period": source_period,
                    "target_geometry_hash": plan.target_geometry_hash,
                    "coverage_candidate_id": plan.target_candidate_id,
                    "sources": seed_identities,
                },
                ensure_ascii=False,
                sort_keys=True,
            )
            source_snapshot = stable_hash(
                {
                    "namespace": "recursive-voronoi-snapshot-v1",
                    "event_uri": plan.event_uri,
                    "rule": rule,
                    "target_candidate_id": plan.target_candidate_id,
                    "target_geometry_hash": plan.target_geometry_hash,
                    "seeds": seed_identities,
                }
            )
            source_hash = stable_hash(
                {
                    "namespace": "recursive-voronoi-input-v1",
                    "event_uri": plan.event_uri,
                    "inputs": [
                        [plan.target_candidate_id, plan.target_geometry_hash],
                        *(
                            [identity["seed_id"], identity["response_hash"]]
                            for identity in seed_identities
                        ),
                    ],
                }
            )
            _insert_rule_candidate(
                connection,
                entity_key=entity_key,
                source_id=f"recursive-voronoi:{plan.plan_id}:{entity_key}:{seed['seed_id']}",
                component_id=f"recursive-voronoi:{plan.plan_id}:{entity_key}",
                period=period,
                match_method=match_method,
                match_score=match_score,
                geometry_sql=(
                    "SELECT geometry FROM fc_voronoi_cells "
                    f"WHERE plan_id = {sql_string(plan.plan_id)} "
                    f"AND source_key = {sql_string(entity_key)}"
                ),
                derivation=derivation,
                graph_path=graph_path,
                source_snapshot=source_snapshot,
                source_hash=source_hash,
            )
        report.append(
            {
                "plan_id": plan.plan_id,
                "event_uri": plan.event_uri,
                "target_entity_key": plan.target_key,
                "mode": (
                    "cadastre" if plan.plan_id in cadastre_plans else "voronoi"
                ),
                "reason": (
                    "Cadastral sections grouped by former-commune prefix; "
                    "CRS84 coverage/overlap validated"
                    if plan.plan_id in cadastre_plans
                    else "Voronoi cells clipped to the resolved target contour "
                    "using unique OSM place seeds; CRS84 coverage/overlap "
                    "validated"
                ),
                "candidates": 0,
            }
        )
    canonicalize_candidate_table(connection, CANDIDATE_TABLE)
    for row in report:
        row["candidates"] = _plan_candidate_count(connection, row["plan_id"])
    after_row = connection.execute(
        f"SELECT count(*) FROM {CANDIDATE_TABLE}"
    ).fetchone()
    after_total = int(after_row[0]) if after_row is not None else 0
    return after_total - before_total, report


def _plan_candidate_count(
    connection: duckdb.DuckDBPyConnection, plan_id: str
) -> int:
    row = connection.execute(
        f"""
        SELECT count(*) FROM {CANDIDATE_TABLE}
        WHERE component_id LIKE ?
        """,
        [f"recursive-voronoi:{plan_id}:%"],
    ).fetchone()
    if row is None:
        raise RuntimeError("Unable to count recursive Voronoi candidates")
    return int(row[0])


def _write_recursive_parquet(
    connection: duckdb.DuckDBPyConnection, destination: Path
) -> Path:
    """Export the rule-R4 candidates, in deterministic candidate_id order."""

    canonicalize_candidate_table(connection, CANDIDATE_TABLE)
    destination.parent.mkdir(parents=True, exist_ok=True)
    connection.execute(
        f"""
        COPY (
            SELECT * FROM {CANDIDATE_TABLE}
            WHERE match_method IN (
                {sql_string(RECURSIVE_VORONOI_MATCH_METHOD)},
                {sql_string(CADASTRE_DERIVED_MATCH_METHOD)},
                {sql_string(SHARED_TERRITORY_METHOD)}
            )
            ORDER BY candidate_id
        )
        TO '{destination.resolve()}'
        (FORMAT PARQUET)
        """
    )
    return destination


def _drop_temporary_tables(connection: duckdb.DuckDBPyConnection) -> None:
    for table in (
        "fc_place_candidates",
        "fc_minor_place_candidates",
        "fc_admin_centres",
        "fc_voronoi_seeds",
        "fc_voronoi_target_m",
        "fc_voronoi_clip_m",
        "fc_voronoi_seeds_m",
        "fc_voronoi_diagram_seeds_m",
        "fc_voronoi_cells_m",
        "fc_voronoi_cells",
        "fc_shared_cells",
    ):
        connection.execute(f"DROP TABLE IF EXISTS {table}")


def build_recursive_commune_contours(
    duckdb_connection: duckdb.DuckDBPyConnection,
    current_stored_data: InfoCurrentStoredData,
    output_dir: Path,
    *,
    acquisition_config: AcquisitionConfig | None = None,
    offline: bool = False,
    offline_raw_dir: Path | None = None,
    cache_first: bool = False,
    qlever_cache_first: bool = False,
    qlever_offline_raw_dir: Path | None = None,
    retry_failed_errors: bool = False,
    review_file: str | Path | None = None,
    rules_version: str = DEFAULT_RULES_VERSION,
    previous_manifest: Mapping[str, Any] | None = None,
    cadastre_sections: CadastreSections | None = None,
    wikidata_places: WikidataPlaces | None = None,
) -> Path:
    """Step 09b — recursive Voronoi orchestration for French communes.

    Closes rules R0-R3 in memory, plans rule R4 for qualified fusions with a
    known target and wholly undocumented predecessors, acquires unique OSM
    place seeds, computes and validates the clipped Voronoi cells, and
    repeats until a fixed point.  The rule candidates are exported for step
    16, which remains the single network-free resolution authority.  An
    acquisition failure only leaves its own plan in the step-16 review queue.
    With ``cadastre_sections``, the cadastral prefixes are preferred to the
    Voronoi cells whenever they determine every unknown predecessor.
    ``wikidata_places`` locates by INSEE code the seats OSM does not name and
    the communes a predecessor had absorbed.  Once no fusion can be partitioned
    any more, the many-to-many events are estimated (``shared_territory``) and
    the closure resumes with their contours.
    """

    if qlever_cache_first and (
        acquisition_config is None or not acquisition_config.qlever.enabled
    ):
        raise ValueError(
            "--qlever-cache-first requires the QLever fallback to be enabled "
            "(qlever.enabled: true in the acquisition config)"
        )

    output_dir = Path(output_dir)
    output_dir.mkdir(parents=True, exist_ok=True)
    catalog = load_entity_catalog(duckdb_connection, current_stored_data)
    create_entity_table(duckdb_connection, catalog)
    create_base_geometry_view(duckdb_connection, catalog)
    create_candidate_table(duckdb_connection, CANDIDATE_TABLE)
    _ingest_admin_express(duckdb_connection)
    _ingest_normalized_candidates(
        duckdb_connection, current_stored_data, "contour_candidates_osm"
    )
    _ingest_normalized_candidates(
        duckdb_connection, current_stored_data, "contour_candidates_ohm"
    )
    _ingest_normalized_candidates(
        duckdb_connection, current_stored_data, "contour_candidates_french_communes"
    )
    _ingest_partitions(duckdb_connection, current_stored_data, catalog)
    # Canonicalize before validating so the geometry hashes key the
    # geometry-checks cache (see resolution.validate_candidate_geometries);
    # the two orders are equivalent for the resulting table state.
    canonicalize_candidate_table(duckdb_connection, CANDIDATE_TABLE)
    validate_candidate_geometries(duckdb_connection)
    decisions = list(
        merge_review_decisions(
            load_review_decisions(review_file, rules_version=rules_version),
            previous_review_decisions(previous_manifest, rules_version=rules_version),
        )
    )
    previous_candidate_hashes = (
        previous_manifest.get("candidate_hashes", {})
        if previous_manifest is not None
        else None
    )

    lineage = CommuneLineage(catalog) if cadastre_sections is not None else None
    absorbed = absorbed_communes(catalog)
    if wikidata_places is not None:
        wikidata_places.load(duckdb_connection)
    attempted: set[str] = set()
    planned: set[str] = set()
    report: list[dict[str, Any]] = []
    try:
        while True:
            candidate_info, computation = _resolve_to_fixed_point(
                duckdb_connection,
                catalog,
                decisions=decisions,
                rules_version=rules_version,
                previous_candidate_hashes=previous_candidate_hashes,
                attempted=attempted,
            )
            blocked_targets = _derivation_blocked_targets(
                catalog, candidate_info, computation, decisions
            )
            plans = _plan_recursive_voronoi(
                catalog,
                candidate_info,
                computation.resolved,
                blocked_targets=blocked_targets,
                excluded_plan_ids=planned,
            )
            if not plans:
                shared = plan_shared_territories(
                    catalog,
                    candidate_info,
                    computation.resolved,
                    blocked_targets=blocked_targets,
                    excluded_plan_ids=planned,
                )
                if not shared:
                    break
                planned.update(plan.plan_id for plan in shared)
                shared_report = build_shared_territories(
                    duckdb_connection,
                    shared,
                    wikidata_places,
                    partial(_insert_rule_candidate, duckdb_connection),
                )
                report.extend(shared_report)
                if not any(row["candidates"] for row in shared_report):
                    break
                canonicalize_candidate_table(duckdb_connection, CANDIDATE_TABLE)
                validate_candidate_geometries(duckdb_connection)
                continue
            # A commune re-established later has a surveyed contour: it is
            # reserved before its siblings are estimated.
            estimated = {
                source["entity_key"] for plan in plans for source in plan.unknown_sources
            }
            reinstated = [
                spec
                for spec in plan_reinstated_communes(
                    catalog,
                    candidate_info,
                    computation.resolved,
                    blocked_targets=blocked_targets,
                    attempted=attempted,
                )
                if spec.target_key in estimated
            ]
            if reinstated:
                attempted.update(spec.spec_id for spec in reinstated)
                if apply_historical_deductions(duckdb_connection, reinstated):
                    canonicalize_candidate_table(duckdb_connection, CANDIDATE_TABLE)
                    validate_candidate_geometries(duckdb_connection)
                    continue
            planned.update(plan.plan_id for plan in plans)
            if acquisition_config is None:
                for plan in plans:
                    report.append(
                        {
                            "plan_id": plan.plan_id,
                            "event_uri": plan.event_uri,
                            "target_entity_key": plan.target_key,
                            "mode": "voronoi_required",
                            "reason": "no acquisition configuration",
                            "candidates": 0,
                        }
                    )
                break
            requests = [
                PlaceSeedRequest(
                    plan_id=plan.plan_id,
                    target_geometry_sql=_partition_target_sql(plan),
                    sources=tuple(
                        {"entity_key": source["entity_key"], "label": source.get("label")}
                        for source in plan.unknown_sources
                    ),
                    target_code=plan.target_code,
                )
                for plan in plans
            ]
            ready, seed_report = _acquire_and_prepare_seeds(
                requests,
                acquire=partial(
                    _acquire_place_candidates,
                    duckdb_connection,
                    catalog,
                    acquisition_config=acquisition_config,
                    raw_dir=output_dir.parent / "08_processing" / "raw",
                    offline_raw_dir=offline_raw_dir,
                    offline=offline,
                    cache_first=cache_first,
                    qlever_cache_first=qlever_cache_first,
                    qlever_offline_raw_dir=qlever_offline_raw_dir,
                    retry_failed_errors=retry_failed_errors,
                ),
                prepare=partial(
                    _prepare_recursive_seeds,
                    duckdb_connection,
                    plans,
                    wikidata=wikidata_places,
                    absorbed=absorbed,
                ),
            )
            surveyed = build_cadastre_partitions(
                duckdb_connection,
                cadastre_sections,
                lineage,
                [
                    CadastrePlan(
                        plan.plan_id, _partition_target_sql(plan), plan.unknown_sources
                    )
                    for plan in plans
                ],
            )
            report.extend(
                row for row in seed_report if row["plan_id"] not in surveyed
            )
            located = {plan.plan_id for plan in ready} | surveyed
            _, insert_report = _insert_recursive_voronoi_candidates(
                duckdb_connection,
                [plan for plan in plans if plan.plan_id in located],
                surveyed,
            )
            report.extend(insert_report)
    finally:
        _drop_temporary_tables(duckdb_connection)

    candidate_path = _write_recursive_parquet(
        duckdb_connection, output_dir / "recursive_voronoi_candidates.parquet"
    )
    register_candidate_parquet(
        current_stored_data, RECURSIVE_VORONOI_REGISTRY_KEY, candidate_path
    )
    write_csv_atomic(
        output_dir / "recursive_voronoi_report.csv",
        ["plan_id", "event_uri", "target_entity_key", "mode", "reason", "candidates"],
        sorted(report, key=lambda row: row["plan_id"]),
    )
    logger.info(
        "Recursive commune contours: %d partition plans, %d rule candidates",
        len(planned),
        sum(row["candidates"] for row in report if row["mode"] in {"voronoi", "cadastre", "shared"}),
    )
    return candidate_path