"""Blocking coherence controls of the commune contours.

Two invariants follow from the COG movements alone:

- an event redistributes a territory, it neither creates nor loses any: the
  communes before and after it cover the same area;
- a merged commune contains each commune it absorbed.

A contour accepted automatically that breaks one of them is withheld: it goes
to the review queue instead of the final files, like any unresolved contour,
and never fails the run.  A human acceptance is only reported.
"""

from __future__ import annotations

from collections import defaultdict
from collections.abc import Iterable, Mapping
from dataclasses import dataclass, replace
from typing import TYPE_CHECKING, Any

import duckdb

from .deduction import ASSOCIATED_GAP_TOLERANCE, _event_groups, _missing
from .entities import EntityCatalog
from .model import stable_hash

if TYPE_CHECKING:
    from .resolution import AssignmentComputation

PLACES_TABLE = "wikidata_commune_places"
# Below this area (m²) a relative gap is digitization noise.
MIN_GAP_M2 = 20_000.0
# Share of an absorbed commune that must lie in the merged one.
MIN_ABSORBED_SHARE = 0.5
# An absorbed seat may sit on the limit (degrees, about 300 m).
SEAT_TOLERANCE = 0.003


@dataclass(frozen=True)
class CoherenceFinding:
    code: str
    message: str
    suspects: tuple[str, ...]


def _commune_events(
    catalog: EntityCatalog,
) -> dict[str, tuple[list[dict[str, Any]], list[dict[str, Any]]]]:
    sides: dict[str, tuple[list[dict[str, Any]], list[dict[str, Any]]]] = defaultdict(
        lambda: ([], [])
    )
    for row in catalog.rows:
        for index, field in enumerate(("end_event_uri", "start_event_uri")):
            if not _missing(row.get(field)):
                sides[str(row[field])][index].append(row)
    return {
        uri: (before, after)
        for uri, (before, after) in sorted(sides.items())
        if before
        and after
        and all(row.get("entity_type") == "communes" for row in (*before, *after))
    }


def _name(row: Mapping[str, Any]) -> str:
    return (
        f"{row.get('insee_code')} {row.get('label')} "
        f"({str(row.get('start_date'))[:10]}/{str(row.get('end_date') or '..')[:10]})"
    )


def coherence_findings(
    connection: duckdb.DuckDBPyConnection,
    catalog: EntityCatalog,
    resolved: Mapping[str, str],
) -> list[CoherenceFinding]:
    """Check both invariants on the resolved communes."""

    events = _commune_events(catalog)
    complete = {
        uri: sides
        for uri, sides in events.items()
        if all(row["entity_key"] in resolved for side in sides for row in side)
    }
    merged = [
        (event.starting[0], row)
        for event in _event_groups(catalog)
        if event.operation == "fusion"
        and event.starting[0].get("entity_type") == "communes"
        and event.starting[0]["entity_key"] in resolved
        for row in event.ending
        if row.get("insee_code") != event.starting[0].get("insee_code")
    ]
    if not complete and not merged:
        return []
    connection.execute("SET geometry_always_xy = true")
    connection.execute(
        "CREATE OR REPLACE TEMPORARY TABLE coherence_rows "
        "(entity_key VARCHAR, candidate_id VARCHAR)"
    )
    wanted = {
        row["entity_key"] for sides in complete.values() for side in sides for row in side
    } | {row["entity_key"] for pair in merged for row in pair}
    keys = sorted(wanted & set(resolved))
    connection.execute(
        "INSERT INTO coherence_rows SELECT unnest(?::VARCHAR[]), unnest(?::VARCHAR[])",
        [keys, [resolved[key] for key in keys]],
    )
    findings: list[CoherenceFinding] = []
    try:
        areas = dict(
            connection.execute(
                """
                SELECT r.entity_key, ST_Area_Spheroid(c.geometry)
                FROM coherence_rows r JOIN contour_candidates c USING (candidate_id)
                """
            ).fetchall()
        )
        for before, after in complete.values():
            old, new = (
                sum(areas.get(row["entity_key"]) or 0.0 for row in side)
                for side in (before, after)
            )
            gap = abs(old - new)
            if gap > max(ASSOCIATED_GAP_TOLERANCE * max(old, new), MIN_GAP_M2):
                findings.append(
                    CoherenceFinding(
                        "territory_not_conserved",
                        f"{', '.join(map(_name, before))} cover {old / 1e6:.1f} km², "
                        f"then {', '.join(map(_name, after))} cover {new / 1e6:.1f} km²",
                        tuple(row["entity_key"] for row in before),
                    )
                )
        outside = _absorbed_outside(connection, catalog, merged, resolved)
    finally:
        connection.execute("DROP TABLE IF EXISTS coherence_rows")
    for target, row in merged:
        detail = outside.get((target["entity_key"], row["entity_key"]))
        if detail is not None:
            findings.append(
                CoherenceFinding(
                    "absorbed_commune_outside",
                    f"{_name(target)} absorbed {_name(row)}, {detail}",
                    (target["entity_key"],),
                )
            )
    return findings


def _current_communes(
    events: Mapping[str, tuple[list[dict[str, Any]], list[dict[str, Any]]]],
    row: Mapping[str, Any],
) -> set[str]:
    """Active communes holding today the territory of ``row``."""

    pending, seen, active = [row], set(), set()
    while pending:
        current = pending.pop()
        key = str(current["entity_key"])
        if key in seen:
            continue
        seen.add(key)
        if _missing(current.get("end_date")):
            active.add(key)
        else:
            pending.extend(events.get(str(current.get("end_event_uri")), ((), ()))[1])
    return active


def _absorbed_outside(
    connection: duckdb.DuckDBPyConnection,
    catalog: EntityCatalog,
    merged: Iterable[tuple[Mapping[str, Any], Mapping[str, Any]]],
    resolved: Mapping[str, str],
) -> dict[tuple[str, str], str]:
    """Absorbed communes lying outside the merged one, by contour or seat."""

    pairs = [
        (str(target["entity_key"]), str(row["entity_key"]), str(row.get("insee_code")))
        for target, row in merged
    ]
    if not pairs:
        return {}
    targets, olds, codes = (list(column) for column in zip(*pairs, strict=True))
    connection.execute(
        """
        CREATE OR REPLACE TEMPORARY TABLE coherence_pairs AS
        SELECT unnest(?::VARCHAR[]) AS target_key, unnest(?::VARCHAR[]) AS old_key,
               unnest(?::VARCHAR[]) AS code
        """,
        [targets, olds, codes],
    )
    try:
        rows = connection.execute(
            f"""
            SELECT p.target_key, p.old_key,
                   printf('of which only %d%% lies inside', CAST(100 * share AS INTEGER))
            FROM (
                SELECT p.*, ST_Area(ST_Intersection(o.geometry, t.geometry))
                       / nullif(ST_Area(o.geometry), 0) AS share
                FROM coherence_pairs p
                JOIN coherence_rows tr ON tr.entity_key = p.target_key
                JOIN contour_candidates t ON t.candidate_id = tr.candidate_id
                JOIN coherence_rows r ON r.entity_key = p.old_key
                JOIN contour_candidates o ON o.candidate_id = r.candidate_id
                WHERE o.geometry_hash <> t.geometry_hash
            ) p WHERE share < {MIN_ABSORBED_SHARE}
            """
        ).fetchall()
        located = connection.execute(
            "SELECT count(*) FROM duckdb_tables() WHERE table_name = ?", [PLACES_TABLE]
        ).fetchone()
        if located is not None and located[0]:
            # A point outside the current communes too is a homonym or misplaced:
            # it says nothing about the merged commune.
            events = _commune_events(catalog)
            current = [
                (target["entity_key"], resolved[key])
                for target in {t["entity_key"]: t for t, _row in merged}.values()
                for key in sorted(_current_communes(events, target))
                if key in resolved
            ]
            columns = [list(column) for column in zip(*current, strict=True)] or [[], []]
            connection.execute(
                """
                CREATE OR REPLACE TEMPORARY TABLE coherence_current AS
                SELECT unnest(?::VARCHAR[]) AS target_key,
                       unnest(?::VARCHAR[]) AS candidate_id
                """,
                columns,
            )
            rows += connection.execute(
                f"""
                SELECT p.target_key, p.old_key,
                       printf('whose seat is %.1f km outside', 111 * min(d))
                FROM (
                    SELECT p.*, ST_Distance(t.geometry, ST_Point(w.lon, w.lat)) AS d
                    FROM coherence_pairs p
                    JOIN coherence_rows tr ON tr.entity_key = p.target_key
                    JOIN contour_candidates t ON t.candidate_id = tr.candidate_id
                    JOIN {PLACES_TABLE} w ON w.code = p.code
                    WHERE t.source <> 'adminexpress'
                      AND p.old_key NOT IN (SELECT entity_key FROM coherence_rows)
                      AND EXISTS (
                          SELECT 1 FROM coherence_current x
                          JOIN contour_candidates a ON a.candidate_id = x.candidate_id
                          WHERE x.target_key = p.target_key
                            AND ST_Intersects(a.geometry, ST_Point(w.lon, w.lat))
                      )
                ) p
                GROUP BY p.target_key, p.old_key
                HAVING min(d) > {SEAT_TOLERANCE}
                """
            ).fetchall()
    finally:
        connection.execute("DROP TABLE IF EXISTS coherence_pairs")
        connection.execute("DROP TABLE IF EXISTS coherence_current")
    return {(target, old): detail for target, old, detail in rows}


def withhold_incoherent_contours(
    connection: duckdb.DuckDBPyConnection,
    catalog: EntityCatalog,
    computation: AssignmentComputation,
) -> AssignmentComputation:
    """Report the findings and withdraw the automatic contours they refute."""

    findings = coherence_findings(connection, catalog, computation.resolved)
    if not findings:
        return computation
    rows = {row["entity_key"]: row for row in catalog.rows}
    accepted = {
        row["entity_key"]: row
        for row in computation.assignments
        if row["decision"] in {"auto_accept", "human_accept"}
    }
    withheld: dict[str, str] = {}
    issues = list(computation.quality_issues)
    for finding in findings:
        human = any(
            accepted[key]["decision"] == "human_accept"
            for key in finding.suspects
            if key in accepted
        )
        for key in finding.suspects:
            if not human:
                withheld.setdefault(key, f"{finding.code}: {finding.message}")
            issues.append(
                {
                    "severity": "REVUE" if human else "BLOQUANT",
                    "code": finding.code,
                    "entity_uri": str(rows[key]["entity_uri"]),
                    "candidate_id": str(computation.resolved[key]),
                    "message": finding.message,
                }
            )
    assignments = []
    queue = list(computation.review_queue)
    removed = set()
    for row in computation.assignments:
        key = row["entity_key"]
        if key in withheld and row["decision"] == "auto_accept":
            removed.add(row["provenance_id"])
            row = {
                **row,
                "assignment_id": stable_hash(
                    {
                        "namespace": "contour-assignment-v1",
                        "entity_key": key,
                        "candidate_id": row["candidate_id"],
                        "decision": "needs_review",
                        "rules_version": row["rules_version"],
                    }
                ),
                "decision": "needs_review",
                "reason": withheld[key],
                "provenance_id": None,
            }
            queue.append(
                {
                    field: row[field]
                    for field in (
                        "entity_key",
                        "entity_uri",
                        "cog_row_hash",
                        "candidate_id",
                        "candidate_hash",
                        "reason",
                    )
                }
                | {"review_key": key}
            )
        assignments.append(row)
    return replace(
        computation,
        assignments=sorted(
            assignments,
            key=lambda r: (r["entity_key"] or "", r["candidate_id"] or "", r["decision"]),
        ),
        provenance=[
            row for row in computation.provenance if row["provenance_id"] not in removed
        ],
        review_queue=sorted(
            queue,
            key=lambda r: (r["entity_key"] or "", r["candidate_id"] or "", r["reason"]),
        ),
        quality_issues=sorted(
            issues,
            key=lambda r: (
                r["severity"], r["code"], r["entity_uri"], r["candidate_id"], r["message"]
            ),
        ),
        resolved={k: v for k, v in computation.resolved.items() if k not in withheld},
        entity_reasons={**computation.entity_reasons, **withheld},
    )
