"""Content-addressed cache of the geometry validity checks.

``ST_IsValid``, ``ST_IsEmpty``, ``ST_CRS`` and ``ST_GeometryType`` are
deterministic functions of the geometry bytes and of the spatial library
build.  The contour pipeline recomputes them on every pass over the
candidate table (step 09b closure, step 16 closure, steps 17/18); on a
large candidate table a single ``ST_IsValid`` pass costs tens of seconds
and the closure loops repeat it after every deduction batch.

This module caches the checks across runs, keyed by ``geometry_hash`` —
the ``sha256(ST_AsBinary(geometry))`` canonical hash already carried by
every candidate — so the checks are computed once per distinct geometry
and reused by later runs:

- in memory, in the ``_geometry_checks`` table of the DuckDB connection
  (:func:`ensure_geometry_checks` only computes the hashes missing from
  that table);
- across runs, in a versioned manifest plus a Parquet file, exported by
  the ``cache`` command under ``<cache>/derived/`` and read back by a
  later ``collect`` run through ``--offline-data-directory`` (see
  :func:`preload_geometry_check_cache` and :func:`save_geometry_check_cache`).

The manifest pins the cache semantics: schema version, the DuckDB and
spatial extension versions behind ``ST_IsValid`` and the hash algorithm.
A cache written by another build is never trusted.  A missing, stale or
corrupt cache is simply recomputed — never an error, even in strict
offline mode — because the checks are pure and cheap enough to redo.

The cache is deliberately kept apart from the raw ``overpass/`` and
``qlever/`` directories: it holds no acquisition response, only derived
metadata about geometries the pipeline itself produced.
"""

from __future__ import annotations

import hashlib
import json
import logging
import os
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import duckdb

from .store import _identifier

logger = logging.getLogger(__name__)

#: In-memory table holding the cached checks of the current connection.
CHECKS_TABLE = "_geometry_checks"

#: Columns of the cache, in canonical order.
CHECKS_COLUMNS = ("geometry_hash", "is_valid", "is_empty", "crs", "geometry_type")

#: Bumped when the check semantics change (columns, hash, interpretation).
CHECKS_SCHEMA_VERSION = 1

#: Location of the geometry-checks cache inside ``_derived_cache/`` (working
#: directory) and inside ``derived/`` (offline data directory / cache export).
GEOMETRY_CHECKS_CACHE_SUBDIR = Path("contours") / "geometry_checks"

CHECKS_PARQUET_NAME = "geometry_checks.parquet"
CHECKS_MANIFEST_NAME = "manifest.json"

#: Algorithm producing the cache keys; pinned in the manifest.
_GEOMETRY_HASH_ALGORITHM = "sha256(ST_AsBinary)"


def _sql_path(path: Path) -> str:
    return str(path.resolve()).replace("'", "''")


def _file_sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def spatial_fingerprint(connection: duckdb.DuckDBPyConnection) -> dict[str, str]:
    """Version fingerprint pinning the semantics of the spatial checks.

    ``ST_IsValid`` and friends bundle the GEOS library shipped with the
    DuckDB spatial extension: the DuckDB version and the extension version
    together identify the exact check behaviour a cache was written with.
    """

    versions: dict[str, str] = {}
    row = connection.execute("SELECT version()").fetchone()
    if row is not None and row[0] is not None:
        versions["duckdb_version"] = str(row[0])
    row = connection.execute(
        "SELECT extension_version FROM duckdb_extensions() "
        "WHERE extension_name = 'spatial' AND installed"
    ).fetchone()
    if row is not None and row[0] is not None:
        versions["spatial_extension_version"] = str(row[0])
    return versions


def create_geometry_checks_table(connection: duckdb.DuckDBPyConnection) -> None:
    """Create the empty in-memory checks table (idempotent)."""

    connection.execute(
        f"""
        CREATE TABLE IF NOT EXISTS {CHECKS_TABLE} (
            geometry_hash VARCHAR PRIMARY KEY,
            is_valid BOOLEAN,
            is_empty BOOLEAN,
            crs VARCHAR,
            geometry_type VARCHAR
        )
        """
    )


def preload_geometry_check_cache(
    connection: duckdb.DuckDBPyConnection,
    directory: Path | str | None,
) -> int | None:
    """Load a persisted geometry-checks cache into the connection.

    ``directory`` is ``<offline-data-directory>/derived/contours/geometry_checks/``.
    Returns the number of entries loaded, or ``None`` when no usable cache
    was found: no directory, missing files, incompatible manifest (different
    schema, DuckDB or spatial version), hash mismatch or unreadable Parquet.
    A cache that cannot be trusted is ignored and recomputed — this never
    raises, so a corrupt cache cannot break an offline run.
    """

    if directory is None:
        return None
    directory = Path(directory)
    manifest_path = directory / CHECKS_MANIFEST_NAME
    parquet_path = directory / CHECKS_PARQUET_NAME
    if not manifest_path.is_file() or not parquet_path.is_file():
        logger.info(
            "Derived geometry-checks cache: no cache at %s — recomputing", directory
        )
        return None
    try:
        manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    except (OSError, ValueError) as error:
        logger.warning(
            "Derived geometry-checks cache: manifest %s is unreadable (%s) — "
            "recomputing",
            manifest_path,
            error,
        )
        return None
    if not isinstance(manifest, dict):
        logger.warning(
            "Derived geometry-checks cache: manifest %s is not an object — recomputing",
            manifest_path,
        )
        return None
    if (
        manifest.get("cache_kind") != "geometry_checks"
        or manifest.get("schema_version") != CHECKS_SCHEMA_VERSION
    ):
        logger.info(
            "Derived geometry-checks cache at %s targets another cache "
            "(kind=%r, schema=%r, expected kind='geometry_checks', schema=%r) — "
            "recomputing",
            directory,
            manifest.get("cache_kind"),
            manifest.get("schema_version"),
            CHECKS_SCHEMA_VERSION,
        )
        return None
    if tuple(manifest.get("columns") or ()) != CHECKS_COLUMNS:
        logger.info(
            "Derived geometry-checks cache at %s holds other columns (%r) — "
            "recomputing",
            directory,
            manifest.get("columns"),
        )
        return None
    if manifest.get("geometry_hash_algorithm") != _GEOMETRY_HASH_ALGORITHM:
        logger.info(
            "Derived geometry-checks cache at %s uses another geometry hash "
            "(%r) — recomputing",
            directory,
            manifest.get("geometry_hash_algorithm"),
        )
        return None
    for key, value in spatial_fingerprint(connection).items():
        if manifest.get(key) != value:
            logger.info(
                "Derived geometry-checks cache at %s was written by another "
                "build (%s=%r, now %r) — recomputing",
                directory,
                key,
                manifest.get(key),
                value,
            )
            return None
    expected_sha256 = manifest.get("geometry_checks_sha256")
    if not isinstance(expected_sha256, str) or not expected_sha256:
        logger.warning(
            "Derived geometry-checks cache: manifest %s carries no Parquet "
            "hash — recomputing",
            manifest_path,
        )
        return None
    if _file_sha256(parquet_path) != expected_sha256:
        logger.warning(
            "Derived geometry-checks cache: %s does not match the manifest "
            "hash — recomputing",
            parquet_path,
        )
        return None
    create_geometry_checks_table(connection)
    try:
        connection.execute(
            f"""
            INSERT INTO {CHECKS_TABLE}
            SELECT {", ".join(CHECKS_COLUMNS)}
            FROM read_parquet('{_sql_path(parquet_path)}')
            """
        )
    except duckdb.Error as error:
        logger.warning(
            "Derived geometry-checks cache: %s is unreadable (%s) — recomputing",
            parquet_path,
            error,
        )
        return None
    count_row = connection.execute(f"SELECT count(*) FROM {CHECKS_TABLE}").fetchone()
    count = int(count_row[0]) if count_row is not None else 0
    logger.info(
        "Derived geometry-checks cache: loaded %d entry(ies) from %s",
        count,
        directory,
    )
    return count


def save_geometry_check_cache(
    connection: duckdb.DuckDBPyConnection,
    directory: Path | str,
) -> Path | None:
    """Persist the in-memory checks table to ``directory``.

    Writes ``geometry_checks.parquet`` and ``manifest.json`` (the manifest
    is the commit marker: it is written last and pins the Parquet hash).
    The Parquet is written to a temporary file first and renamed, so an
    interrupted export never leaves a cache the manifest would trust.
    Returns the directory, or ``None`` when there was nothing to export
    (no checks computed during this run).
    """

    create_geometry_checks_table(connection)
    count_row = connection.execute(f"SELECT count(*) FROM {CHECKS_TABLE}").fetchone()
    count = int(count_row[0]) if count_row is not None else 0
    if not count:
        logger.info(
            "Derived geometry-checks cache: no check computed this run — "
            "nothing to export"
        )
        return None
    directory = Path(directory)
    directory.mkdir(parents=True, exist_ok=True)
    parquet_path = directory / CHECKS_PARQUET_NAME
    manifest_path = directory / CHECKS_MANIFEST_NAME
    temporary_parquet = directory / f".{CHECKS_PARQUET_NAME}.tmp"
    temporary_manifest = directory / f".{CHECKS_MANIFEST_NAME}.tmp"
    connection.execute(
        f"""
        COPY (
            SELECT {", ".join(CHECKS_COLUMNS)}
            FROM {CHECKS_TABLE}
            ORDER BY geometry_hash
        )
        TO '{_sql_path(temporary_parquet)}' (FORMAT PARQUET)
        """
    )
    manifest: dict[str, Any] = {
        "cache_kind": "geometry_checks",
        "schema_version": CHECKS_SCHEMA_VERSION,
        "columns": list(CHECKS_COLUMNS),
        "geometry_hash_algorithm": _GEOMETRY_HASH_ALGORITHM,
        "entry_count": count,
        "created_at": datetime.now(UTC).isoformat(timespec="seconds"),
        "geometry_checks_sha256": _file_sha256(temporary_parquet),
        **spatial_fingerprint(connection),
    }
    temporary_manifest.write_text(
        json.dumps(manifest, indent=2, sort_keys=True) + "\n", encoding="utf-8"
    )
    os.replace(temporary_parquet, parquet_path)
    os.replace(temporary_manifest, manifest_path)
    logger.info(
        "Derived geometry-checks cache: exported %d entry(ies) to %s",
        count,
        directory,
    )
    return directory


def ensure_geometry_checks(
    connection: duckdb.DuckDBPyConnection,
    table_name: str = "contour_candidates",
) -> None:
    """Compute the checks of every geometry hash missing from the cache.

    Only the geometries whose ``geometry_hash`` is absent from
    ``_geometry_checks`` are checked (a hash is the ``sha256`` of the
    geometry bytes: identical hashes are identical geometries, so one
    check serves every candidate sharing a geometry).  Rows without a
    geometry hash are left to the callers' direct-check fallbacks.
    """

    table = _identifier(table_name)
    create_geometry_checks_table(connection)
    connection.execute(
        f"""
        INSERT INTO {CHECKS_TABLE}
        SELECT
            missing.geometry_hash,
            ST_IsValid(missing.geometry),
            ST_IsEmpty(missing.geometry),
            ST_CRS(missing.geometry),
            ST_GeometryType(missing.geometry)
        FROM (
            SELECT c.geometry_hash, any_value(c.geometry) AS geometry
            FROM {table} c
            LEFT JOIN {CHECKS_TABLE} cache
                ON cache.geometry_hash = c.geometry_hash
            WHERE c.geometry IS NOT NULL
              AND c.geometry_hash IS NOT NULL
              AND cache.geometry_hash IS NULL
            GROUP BY c.geometry_hash
        ) missing
        """
    )
