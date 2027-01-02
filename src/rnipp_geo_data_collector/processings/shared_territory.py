"""Communes before a many-to-many event (rule ``shared_territory``).

The COG says that a commune was shared between its neighbours, or created from
parts of them, without describing the parts.  The contours after the event are
known, so the territory to redistribute is known too; only the inner limits
are estimated:

- **suppressed commune**: inside each commune that received a part, the area
  closer to the suppressed seat than to the seat of the receiving commune;
- **created commune**: its area goes back to the neighbours it touches, each
  point to the nearest one.

The contours before the event therefore tile exactly the contours after it.
"""

from __future__ import annotations

import json
import logging
from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from typing import Any

import duckdb

from ..contours.deduction import (
    ASSOCIATED_GAP_TOLERANCE,
    RULE_SHARED_TERRITORY,
    SHARED_TERRITORY_METHOD,
    SharedTerritoryEvent,
    _ambiguous_keys,
    _target_period,
    shared_territory_events,
)
from ..contours.entities import EntityCatalog
from ..contours.model import stable_hash
from ..contours.store import sql_string
from .french_commune_candidates import (
    _compute_voronoi_cells_for_target,
    _metric_crs_for_geometry,
)
from .wikidata_places import WikidataPlaces

logger = logging.getLogger(__name__)

SHARED_TERRITORY_SCORE = 0.2
SHARED_CELLS_TABLE = "fc_shared_cells"
CLIP_MARGIN_M = 2000.0
# Vertices of the created commune lying on a neighbour (degrees, about 1 m).
TOUCH_TOLERANCE = 1e-5
# Enough points to follow the common limit, few enough for a quick diagram.
MAX_LIMIT_POINTS = 150


@dataclass(frozen=True)
class SharedTerritoryPlan:
    plan_id: str
    event: SharedTerritoryEvent
    # Entity key of each commune after the event -> its resolved candidate.
    after: Mapping[str, Mapping[str, Any]]

    def geometry_sql(self, row: Mapping[str, Any]) -> str:
        candidate_id = str(self.after[row["entity_key"]]["candidate_id"])
        return (
            "(SELECT geometry FROM contour_candidates "
            f"WHERE candidate_id = {sql_string(candidate_id)})"
        )


def plan_shared_territories(
    catalog: EntityCatalog,
    candidate_info: Iterable[Mapping[str, Any]],
    resolved: Mapping[str, str],
    *,
    blocked_targets: Iterable[str] = (),
    excluded_plan_ids: Iterable[str] = (),
) -> list[SharedTerritoryPlan]:
    """Plan the events whose later contours are all known and earlier none."""

    by_id = {str(row["candidate_id"]): row for row in candidate_info}
    with_candidate = {row.get("entity_key") for row in by_id.values()}
    blocked = set(blocked_targets) | _ambiguous_keys(catalog)
    excluded = set(excluded_plan_ids)
    plans = []
    for event in shared_territory_events(catalog):
        keys = {row["entity_key"] for row in (*event.ending, *event.starting)}
        before = {row["entity_key"] for row in event.ending}
        after = {row["entity_key"]: resolved.get(row["entity_key"]) for row in event.starting}
        if (
            keys & blocked
            or before & with_candidate
            or any(_target_period(row) is None for row in event.ending)
            or any(value is None or str(value) not in by_id for value in after.values())
        ):
            continue
        contours = {key: by_id[str(value)] for key, value in after.items()}
        plan_id = stable_hash(
            {
                "namespace": "shared-territory-v1",
                "event_uri": event.uri,
                "after": sorted(
                    (key, str(row.get("geometry_hash"))) for key, row in contours.items()
                ),
            }
        )
        if plan_id not in excluded:
            plans.append(SharedTerritoryPlan(plan_id, event, contours))
    return plans


def _reset_seeds(connection: duckdb.DuckDBPyConnection, plan_id: str) -> None:
    connection.execute(
        """
        CREATE TEMPORARY TABLE IF NOT EXISTS fc_voronoi_seeds (
            plan_id VARCHAR, source_key VARCHAR,
            seed_geometry GEOMETRY('OGC:CRS84'), seed_source VARCHAR,
            seed_id VARCHAR, response_hash VARCHAR
        )
        """
    )
    connection.execute("DELETE FROM fc_voronoi_seeds WHERE plan_id = ?", [plan_id])


def _add_cells(
    connection: duckdb.DuckDBPyConnection, plan_id: str, area_sql: str
) -> None:
    _compute_voronoi_cells_for_target(
        connection,
        plan_id,
        area_sql,
        _metric_crs_for_geometry(connection, area_sql),
        clip_margin_m=CLIP_MARGIN_M,
    )
    connection.execute(
        f"""
        INSERT INTO {SHARED_CELLS_TABLE}
        SELECT source_key, geometry FROM fc_voronoi_cells
        WHERE geometry IS NOT NULL AND NOT ST_IsEmpty(geometry)
        """
    )


def _share_suppressed(
    connection: duckdb.DuckDBPyConnection,
    plan: SharedTerritoryPlan,
    places: WikidataPlaces,
) -> str | None:
    """Cut the suppressed communes out of the ones that received them."""

    event = plan.event
    whole = (
        "(SELECT ST_Union_Agg(geometry) FROM contour_candidates WHERE candidate_id IN ("
        + ", ".join(sql_string(str(row["candidate_id"])) for row in plan.after.values())
        + "))"
    )
    for before, after in event.kept:
        area = plan.geometry_sql(after)
        part = f"{plan.plan_id}:{after['insee_code']}"
        _reset_seeds(connection, part)
        if not places.insert_seed(connection, part, before, area):
            return f"no located seat for {before.get('label')}"
        for suppressed in event.suppressed:
            if not places.insert_seed(connection, part, suppressed, whole):
                return f"no located seat for {suppressed.get('label')}"
        _add_cells(connection, part, area)
    return None


def _share_created(
    connection: duckdb.DuckDBPyConnection, plan: SharedTerritoryPlan
) -> str | None:
    """Give the created communes back to the neighbours they touch."""

    event = plan.event
    for before, after in event.kept:
        connection.execute(
            f"INSERT INTO {SHARED_CELLS_TABLE} SELECT ?, {plan.geometry_sql(after)}",
            [before["entity_key"]],
        )
    neighbours = " UNION ALL ".join(
        f"SELECT {sql_string(str(before['entity_key']))} AS source_key, "
        f"{plan.geometry_sql(after)} AS geometry"
        for before, after in event.kept
    )
    for created in event.created:
        area = plan.geometry_sql(created)
        part = f"{plan.plan_id}:{created['insee_code']}"
        _reset_seeds(connection, part)
        connection.execute(
            f"""
            INSERT INTO fc_voronoi_seeds
            WITH vertices AS (
                SELECT DISTINCT ST_X(p) AS x, ST_Y(p) AS y
                FROM (SELECT unnest(ST_Dump(ST_Points({area}))).geom AS p)
            ), touching AS (
                SELECT v.x, v.y, n.source_key
                FROM vertices v JOIN ({neighbours}) n
                  ON ST_DWithin(n.geometry, ST_Point(v.x, v.y), {TOUCH_TOLERANCE})
                QUALIFY row_number() OVER (
                    PARTITION BY v.x, v.y
                    ORDER BY ST_Distance(n.geometry, ST_Point(v.x, v.y)), n.source_key
                ) = 1
            ), numbered AS (
                SELECT *, row_number() OVER (PARTITION BY source_key ORDER BY x, y) AS n,
                       count(*) OVER (PARTITION BY source_key) AS total
                FROM touching
            )
            SELECT ?, source_key, CAST(ST_Point(x, y) AS GEOMETRY('OGC:CRS84')),
                   'common_limit', concat(x, ' ', y), ''
            FROM numbered
            WHERE (n - 1) % CAST(ceil(total / {MAX_LIMIT_POINTS}) AS BIGINT) = 0
            """,
            [part],
        )
        found = connection.execute(
            "SELECT count(*) FROM fc_voronoi_seeds WHERE plan_id = ?", [part]
        ).fetchone()
        if found is None or not found[0]:
            return f"{created.get('label')} touches none of its former communes"
        _add_cells(connection, part, area)
    return None


def _estimate(
    connection: duckdb.DuckDBPyConnection,
    plan: SharedTerritoryPlan,
    places: WikidataPlaces | None,
) -> str | None:
    """Fill the cells table with one contour per earlier commune."""

    connection.execute(
        f"""
        CREATE OR REPLACE TEMPORARY TABLE {SHARED_CELLS_TABLE} (
            source_key VARCHAR, geometry GEOMETRY('OGC:CRS84')
        )
        """
    )
    if plan.event.created:
        problem = _share_created(connection, plan)
    elif places is None:
        problem = "no source locates the suppressed communes"
    else:
        problem = _share_suppressed(connection, plan, places)
    if problem is not None:
        return problem
    connection.execute(
        f"""
        CREATE OR REPLACE TEMPORARY TABLE {SHARED_CELLS_TABLE} AS
        SELECT source_key, CAST(ST_CollectionExtract(ST_Union_Agg(geometry), 3)
            AS GEOMETRY('OGC:CRS84')) AS geometry
        FROM {SHARED_CELLS_TABLE} GROUP BY source_key
        """
    )
    after = ", ".join(
        sql_string(str(row["candidate_id"])) for row in plan.after.values()
    )
    row = connection.execute(
        f"""
        SELECT (SELECT count(*) FROM {SHARED_CELLS_TABLE}
                WHERE ST_IsValid(geometry) AND NOT ST_IsEmpty(geometry)),
               (SELECT sum(ST_Area(geometry)) FROM {SHARED_CELLS_TABLE}),
               (SELECT ST_Area(ST_Union_Agg(geometry)) FROM {SHARED_CELLS_TABLE}),
               (SELECT sum(ST_Area(geometry)) FROM contour_candidates
                WHERE candidate_id IN ({after}))
        """
    ).fetchone()
    if row is None or row[0] != len(plan.event.ending):
        return "an earlier commune gets no valid contour"
    _count, total, union, expected = row
    tolerance = ASSOCIATED_GAP_TOLERANCE * expected
    if abs(total - expected) > tolerance or total - union > tolerance:
        return "the earlier contours do not tile the later ones"
    return None


def build_shared_territories(
    connection: duckdb.DuckDBPyConnection,
    plans: Iterable[SharedTerritoryPlan],
    places: WikidataPlaces | None,
    insert: Any,
) -> list[dict[str, Any]]:
    """Estimate each plan and insert its contours through ``insert``."""

    report = []
    for plan in plans:
        try:
            problem = _estimate(connection, plan, places)
        except (duckdb.Error, ValueError) as error:
            problem = f"geometry error: {error}"
        event = plan.event
        if problem is None:
            sources = [
                {
                    "role": "after",
                    "entity_key": key,
                    "candidate_id": row.get("candidate_id"),
                    "geometry_hash": row.get("geometry_hash"),
                }
                for key, row in sorted(plan.after.items())
            ]
            snapshot = stable_hash(
                {
                    "namespace": "shared-territory-snapshot-v1",
                    "event_uri": event.uri,
                    "sources": sources,
                    "places": places.response_hash
                    if places is not None and event.suppressed
                    else "",
                }
            )
            for source in event.ending:
                key = str(source["entity_key"])
                period = _target_period(source)
                if period is None:  # pragma: no cover - checked by the planner
                    continue
                insert(
                    entity_key=key,
                    source_id=f"shared-territory:{plan.plan_id}:{key}",
                    component_id=f"shared-territory:{plan.plan_id}:{key}",
                    period=period,
                    match_method=SHARED_TERRITORY_METHOD,
                    match_score=SHARED_TERRITORY_SCORE,
                    geometry_sql=(
                        f"SELECT geometry FROM {SHARED_CELLS_TABLE} "
                        f"WHERE source_key = {sql_string(key)}"
                    ),
                    derivation=json.dumps(
                        {
                            "rule": RULE_SHARED_TERRITORY,
                            "event_uri": event.uri,
                            "target_entity_key": key,
                            "target_period": period[0],
                            "suppressed": [r["entity_key"] for r in event.suppressed],
                            "created": [r["entity_key"] for r in event.created],
                            "sources": sources,
                        },
                        ensure_ascii=False,
                        sort_keys=True,
                    ),
                    graph_path=json.dumps(
                        [[b["entity_key"], a["entity_key"]] for b, a in event.kept],
                        ensure_ascii=False,
                    ),
                    source_snapshot=snapshot,
                    source_hash=snapshot,
                )
        report.append(
            {
                "plan_id": plan.plan_id,
                "event_uri": event.uri,
                "target_entity_key": "|".join(sorted(plan.after)),
                "mode": "shared" if problem is None else "shared_incomplete",
                "reason": problem
                or "Earlier contours estimated from the later ones; territory conserved",
                "candidates": 0 if problem else len(event.ending),
            }
        )
    return report
