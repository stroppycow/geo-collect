"""DuckDB storage helpers for the common contour candidate table."""

from __future__ import annotations

import json
import re
from collections.abc import Iterable, Mapping
from pathlib import Path
from typing import Any

import duckdb

from ..metadata import (
    GeometryColumnDataType,
    GeoParquetFileMetadata,
    InfoCurrentStoredData,
    StringColumnDataType,
)
from .model import CANDIDATE_FIELD_NAMES, make_candidate

_IDENTIFIER = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")


def _identifier(value: str) -> str:
    if not _IDENTIFIER.fullmatch(value):
        raise ValueError(f"Unsafe DuckDB identifier {value!r}")
    return value


def candidate_colnames() -> list[Any]:
    """Metadata column descriptors for a candidate GeoParquet table."""

    return [
        GeometryColumnDataType(name="geometry")
        if name == "geometry"
        else StringColumnDataType(name=name)
        for name in CANDIDATE_FIELD_NAMES
    ]


def create_candidate_table(
    connection: duckdb.DuckDBPyConnection,
    table_name: str = "contour_candidates",
) -> None:
    """Create an empty candidate table with the common contract schema."""

    table = _identifier(table_name)
    connection.execute(f"DROP TABLE IF EXISTS {table}")
    connection.execute(f"DROP TABLE IF EXISTS {_canonical_seen_table(table)}")
    connection.execute(
        f"""
        CREATE TABLE {table} (
            candidate_id VARCHAR,
            entity_uri VARCHAR,
            source_entity_key VARCHAR,
            entity_type VARCHAR,
            cog_row_hash VARCHAR,
            source VARCHAR,
            source_id VARCHAR,
            source_period VARCHAR,
            match_method VARCHAR,
            match_score DOUBLE,
            status VARCHAR,
            geometry GEOMETRY('OGC:CRS84'),
            geometry_hash VARCHAR,
            derivation VARCHAR,
            graph_path VARCHAR,
            review_key VARCHAR,
            entity_key VARCHAR,
            source_snapshot VARCHAR,
            source_hash VARCHAR,
            candidate_hash VARCHAR,
            review_reason VARCHAR,
            approximation BOOLEAN,
            component_id VARCHAR,
            source_start_date DATE,
            source_end_date DATE
        )
        """
    )


def _geometry_expression(value: Any) -> tuple[str, Any]:
    if value is None:
        return "NULL", None
    if isinstance(value, str):
        return "ST_GeomFromText(?)", value
    if isinstance(value, (dict, list)):
        return "ST_GeomFromGeoJSON(?)", json.dumps(value, ensure_ascii=False)
    raise TypeError(f"Unsupported geometry representation {type(value).__name__}")


def insert_candidates(
    connection: duckdb.DuckDBPyConnection,
    candidates: Iterable[Mapping[str, Any]],
    table_name: str = "contour_candidates",
) -> int:
    """Insert Python candidates while keeping geometries native to DuckDB."""

    table = _identifier(table_name)
    rows = list(candidates)
    if not rows:
        return 0

    # DuckDB's prepared statements have one SQL expression for the whole
    # batch.  Group WKT, GeoJSON and NULL geometries so mixed Python inputs
    # remain supported without converting or simplifying any geometry.
    groups: dict[str, list[list[Any]]] = {"null": [], "wkt": [], "geojson": []}
    for candidate in rows:
        geometry = candidate.get("geometry")
        if geometry is None:
            kind = "null"
        elif isinstance(geometry, str):
            kind = "wkt"
        elif isinstance(geometry, (dict, list)):
            kind = "geojson"
        else:
            raise TypeError(f"Unsupported geometry representation {type(geometry).__name__}")
        row: list[Any] = []
        for name in CANDIDATE_FIELD_NAMES:
            if name == "geometry":
                if kind == "null":
                    row.append(None)
                elif kind == "wkt":
                    row.append(geometry)
                else:
                    row.append(json.dumps(geometry, ensure_ascii=False))
            else:
                row.append(candidate.get(name))
        groups[kind].append(row)

    for kind, values in groups.items():
        if not values:
            continue
        if kind == "null":
            geometry_sql = "?"
        elif kind == "wkt":
            geometry_sql = "ST_GeomFromText(?)"
        else:
            geometry_sql = "ST_GeomFromGeoJSON(?)"
        sql_placeholders = [
            geometry_sql if name == "geometry" else "?"
            for name in CANDIDATE_FIELD_NAMES
        ]
        connection.executemany(
            f"INSERT INTO {table} ({', '.join(CANDIDATE_FIELD_NAMES)}) "
            f"VALUES ({', '.join(sql_placeholders)})",
            values,
        )
    return len(rows)


def insert_candidate_rows_sql(
    connection: duckdb.DuckDBPyConnection,
    table_name: str,
    select_sql: str,
) -> None:
    """Insert a SQL projection into the common candidate schema."""

    table = _identifier(table_name)
    connection.execute(
        f"INSERT INTO {table} ({', '.join(CANDIDATE_FIELD_NAMES)}) {select_sql}"
    )


def _canonical_seen_table(table: str) -> str:
    """Name of the per-table bookkeeping table of canonicalized identities."""

    return f"{table}_canonical_seen"


def canonicalize_candidate_table(
    connection: duckdb.DuckDBPyConnection,
    table_name: str = "contour_candidates",
) -> None:
    """Use DuckDB's binary geometry hash in every candidate identity.

    Python acquisition code initially has WKT/GeoJSON strings, while SQL
    builders already have native geometries.  Hashing those different
    representations would make the same contour produce different IDs.
    Recompute the binary hash and the deterministic candidate bindings in a
    single idempotent pass before writing the candidate table.

    The pass is incremental: a bookkeeping table (``<table>_canonical_seen``,
    dropped and rebuilt with the candidate table) remembers, for every
    candidate identity already canonicalized, the ``derivation`` and
    ``geometry_hash`` it was computed from.  Only rows whose identity may
    have changed are recomputed — new rows, rows whose ``derivation`` was
    rewritten in place (historical deductions), rows whose ``geometry_hash``
    changed, rows still missing a default (``status``/``approximation``/
    ``candidate_hash``) and rows never seen.  ``derivation`` is the only
    identity field the pipeline mutates in place; every other identity
    change goes through INSERT/DELETE, and a new row is always recomputed.
    The recomputation itself is unchanged: the same deterministic
    ``make_candidate`` bindings, with the same exact-duplicate removal, and
    the updates are applied as one batched statement instead of one
    ``UPDATE`` per row.
    """

    table = _identifier(table_name)
    is_table = connection.execute(
        "SELECT count(*) FROM duckdb_tables() WHERE table_name = ?", [table]
    ).fetchone()
    if is_table is None or not is_table[0]:
        return
    non_geometry = [name for name in CANDIDATE_FIELD_NAMES if name != "geometry"]
    seen = _canonical_seen_table(table)
    connection.execute(
        f"""
        CREATE TABLE IF NOT EXISTS {seen} (
            candidate_id VARCHAR PRIMARY KEY,
            derivation VARCHAR,
            geometry_hash VARCHAR
        )
        """
    )
    result = connection.execute(
        f"""
        SELECT
            c.rowid,
            {", ".join(f"c.{name}" for name in non_geometry)},
            CASE WHEN c.geometry IS NULL THEN NULL
                 ELSE sha256(ST_AsBinary(c.geometry)) END AS canonical_geometry_hash
        FROM {table} c
        LEFT JOIN {seen} s ON s.candidate_id = c.candidate_id
        WHERE c.candidate_hash IS NULL
           OR s.candidate_id IS NULL
           OR s.derivation IS DISTINCT FROM c.derivation
           OR s.geometry_hash IS DISTINCT FROM c.geometry_hash
           OR c.status IS NULL
           OR c.approximation IS NULL
        ORDER BY c.rowid
        """
    )
    names = ["rowid", *non_geometry, "canonical_geometry_hash"]
    identity_columns = (
        "geometry_hash",
        "candidate_id",
        "candidate_hash",
        "status",
        "approximation",
    )
    updates: list[list[Any]] = []
    duplicate_rowids: list[int] = []
    seen_ids: set[str] = set()
    for values in result.fetchall():
        row = dict(zip(names, values, strict=True))
        rowid = row.pop("rowid")
        row["geometry_hash"] = row.pop("canonical_geometry_hash")
        row["geometry"] = None
        canonical = make_candidate(row)
        candidate_id = str(canonical["candidate_id"])
        if candidate_id in seen_ids:
            # Exact duplicate identities are the same candidate, not two
            # geometries to be silently merged.
            duplicate_rowids.append(int(rowid))
            continue
        seen_ids.add(candidate_id)
        updates.append(
            [canonical.get(name) for name in identity_columns]
            + [rowid, row.get("derivation")]
        )
    if updates:
        stage = f"{table}_canonical_stage"
        connection.execute(f"DROP TABLE IF EXISTS {stage}")
        connection.execute(
            f"""
            CREATE TEMPORARY TABLE {stage} (
                rowid BIGINT,
                geometry_hash VARCHAR,
                candidate_id VARCHAR,
                candidate_hash VARCHAR,
                status VARCHAR,
                approximation BOOLEAN,
                derivation VARCHAR
            )
            """
        )
        # One batched INSERT (parallel UNNEST of the column lists) instead of
        # one prepared statement per row: the per-row executemany dominated
        # the canonicalization cost on large candidate tables.
        # Each staged row holds the identity columns, then the rowid and the
        # derivation the bindings were canonicalized from.
        identity_count = len(identity_columns)
        staged: list[list[Any]] = (
            [[update[identity_count] for update in updates]]
            + [
                [update[column] for update in updates]
                for column in range(identity_count)
            ]
            + [[update[identity_count + 1] for update in updates]]
        )
        connection.execute(
            f"""
            INSERT INTO {stage}
            SELECT
                UNNEST($1::BIGINT[]),
                UNNEST($2::VARCHAR[]),
                UNNEST($3::VARCHAR[]),
                UNNEST($4::VARCHAR[]),
                UNNEST($5::VARCHAR[]),
                UNNEST($6::BOOLEAN[]),
                UNNEST($7::VARCHAR[])
            """,
            staged,
        )
        connection.execute(
            f"""
            UPDATE {table}
            SET geometry_hash = {stage}.geometry_hash,
                candidate_id = {stage}.candidate_id,
                candidate_hash = {stage}.candidate_hash,
                status = {stage}.status,
                approximation = {stage}.approximation
            FROM {stage}
            WHERE {table}.rowid = {stage}.rowid
            """
        )
        connection.execute(
            f"DELETE FROM {seen} WHERE candidate_id IN (SELECT candidate_id FROM {stage})"
        )
        connection.execute(
            f"""
            INSERT INTO {seen}
            SELECT candidate_id, derivation, geometry_hash FROM {stage}
            """
        )
        connection.execute(f"DROP TABLE IF EXISTS {stage}")
    if duplicate_rowids:
        connection.execute(
            f"DELETE FROM {table} WHERE rowid IN (SELECT UNNEST($1::BIGINT[]))",
            [duplicate_rowids],
        )


def write_candidate_parquet(
    connection: duckdb.DuckDBPyConnection,
    output_path: str | Path,
    table_name: str = "contour_candidates",
) -> Path:
    """Write candidates in deterministic candidate_id order."""

    destination = Path(output_path)
    destination.parent.mkdir(parents=True, exist_ok=True)
    table = _identifier(table_name)
    canonicalize_candidate_table(connection, table)
    connection.execute(
        f"""
        COPY (SELECT * FROM {table} ORDER BY candidate_id)
        TO '{destination.resolve()}'
        (FORMAT PARQUET)
        """
    )
    return destination


def register_candidate_parquet(
    current_stored_data: InfoCurrentStoredData,
    key: str,
    path: str | Path,
) -> GeoParquetFileMetadata:
    metadata = GeoParquetFileMetadata(path=Path(path), colnames=candidate_colnames())
    if key in current_stored_data.data:
        current_stored_data.replace_data(key=key, value=metadata)
    else:
        current_stored_data.add_data(key=key, value=metadata)
    return metadata


def sql_string(value: Any) -> str:
    """Quote a value for a trusted, internally generated SQL literal."""

    if value is None:
        return "NULL"
    return "'" + str(value).replace("'", "''") + "'"


def fetch_dictionary_rows(
    connection: duckdb.DuckDBPyConnection,
    query: str,
    parameters: list[Any] | None = None,
) -> list[dict[str, Any]]:
    """Fetch rows as dictionaries using DuckDB's description metadata."""

    result = connection.execute(query, parameters or [])
    names = [item[0] for item in result.description]
    return [dict(zip(names, row, strict=True)) for row in result.fetchall()]
