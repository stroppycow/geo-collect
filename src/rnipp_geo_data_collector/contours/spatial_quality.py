"""Plausibility findings on the validated foreign and overseas contours.

These checks never change an assignment: they add ``REVUE`` rows to the final
quality report.  Overlaps can be legitimate (the COG lets a State coexist with
its seceding republics), so they are findings, not errors.
"""

from __future__ import annotations

from collections import defaultdict
from collections.abc import Mapping
from itertools import pairwise
from typing import Any

import duckdb

from .entities import EntityCatalog

FOREIGN_REGISTRY_KEYS = frozenset(
    {"insee_pays", "insee_territoire", "insee_collectivites_outremer"}
)
# Share of the smaller contour covered by another entity at a same date.
OVERLAP_SHARE = 0.10
# Area ratio between two successive rows of one entity (same code and label).
AREA_JUMP_RATIO = 1.25
# Candidate pairs are searched on simplified contours, then confirmed exactly.
SIMPLIFICATION_DEGREES = 0.02


def spatial_quality_issues(
    connection: duckdb.DuckDBPyConnection,
    catalog: EntityCatalog,
    resolved: Mapping[str, str],
) -> list[dict[str, str]]:
    """Report overlaps at a same date and unexplained area jumps."""

    rows = {
        row["entity_key"]: row
        for row in catalog.rows
        if row.get("registry_key") in FOREIGN_REGISTRY_KEYS
        and row["entity_key"] in resolved
        and row.get("start_date")
    }
    if not rows:
        return []

    def issue(code: str, key: str, message: str) -> dict[str, str]:
        return {
            "severity": "REVUE",
            "code": code,
            "entity_uri": str(rows[key]["entity_uri"]),
            "candidate_id": str(resolved[key]),
            "message": message,
        }

    def name(key: str) -> str:
        row = rows[key]
        end = str(row.get("end_date") or "")[:10] or "…"
        return f"{row.get('label')} ({str(row['start_date'])[:10]}/{end})"

    connection.execute("SET geometry_always_xy = true")
    connection.execute(
        """
        CREATE OR REPLACE TEMPORARY TABLE spatial_quality_rows (
            entity_key VARCHAR, candidate_id VARCHAR, s DATE, e DATE
        )
        """
    )
    connection.executemany(
        "INSERT INTO spatial_quality_rows VALUES (?, ?, ?, ?)",
        [
            (
                key,
                resolved[key],
                str(row["start_date"])[:10],
                str(row.get("end_date") or "9999-12-31")[:10],
            )
            for key, row in sorted(rows.items())
        ],
    )
    connection.execute(
        f"""
        CREATE OR REPLACE TEMPORARY TABLE spatial_quality_geometries AS
        SELECT r.*, c.geometry, ST_MakeValid(ST_SimplifyPreserveTopology(
                   c.geometry, {SIMPLIFICATION_DEGREES})) AS simplified,
               ST_Area_Spheroid(c.geometry) AS area_m2
        FROM spatial_quality_rows r
        JOIN contour_candidates c USING (candidate_id)
        """
    )
    try:
        overlaps = connection.execute(
            f"""
            WITH pairs AS (
                SELECT a.entity_key AS a_key, b.entity_key AS b_key,
                       a.geometry AS a_geometry, b.geometry AS b_geometry,
                       ST_Area(ST_Intersection(a.simplified, b.simplified))
                         / nullif(least(ST_Area(a.simplified),
                                        ST_Area(b.simplified)), 0) AS share
                FROM spatial_quality_geometries a
                JOIN spatial_quality_geometries b
                  ON a.entity_key < b.entity_key AND a.s < b.e AND b.s < a.e
                 AND a.s < a.e AND b.s < b.e
                 AND ST_Intersects(a.simplified, b.simplified)
            ), confirmed AS MATERIALIZED (
                SELECT a_key, b_key,
                       ST_Area(ST_Intersection(a_geometry, b_geometry))
                         / least(ST_Area(a_geometry), ST_Area(b_geometry)) AS share
                FROM pairs WHERE share > {OVERLAP_SHARE}
            )
            SELECT * FROM confirmed WHERE share > {OVERLAP_SHARE}
            ORDER BY a_key, b_key
            """
        ).fetchall()
        areas = dict(
            connection.execute(
                "SELECT entity_key, area_m2 FROM spatial_quality_geometries"
            ).fetchall()
        )
    finally:
        connection.execute("DROP TABLE IF EXISTS spatial_quality_geometries")
        connection.execute("DROP TABLE IF EXISTS spatial_quality_rows")

    issues = [
        issue(
            "contour_overlap",
            a_key,
            f"{name(a_key)} overlaps {name(b_key)}: "
            f"{100 * share:.0f}% of the smaller contour",
        )
        for a_key, b_key, share in overlaps
    ]
    series: dict[tuple[Any, ...], list[str]] = defaultdict(list)
    for key, row in rows.items():
        if areas.get(key):
            series[(row["registry_key"], row.get("insee_code"), row.get("label"))].append(key)
    for keys in series.values():
        keys.sort(key=lambda key: str(rows[key]["start_date"]))
        for before, after in pairwise(keys):
            ratio = areas[after] / areas[before]
            if max(ratio, 1 / ratio) > AREA_JUMP_RATIO:
                issues.append(
                    issue(
                        "contour_area_jump",
                        after,
                        f"{name(before)} covers {areas[before] / 1e6:.0f} km², "
                        f"{name(after)} covers {areas[after] / 1e6:.0f} km²",
                    )
                )
    return issues
