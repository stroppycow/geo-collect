"""COG entity catalogues shared by contour resolution and materialisation."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any

import duckdb

from ..metadata import (
    GeoCSVFileMetadata,
    GeometryColumnDataType,
    GeoParquetFileMetadata,
    InfoCurrentStoredData,
)
from .model import NON_COG_ROW_COLUMNS, cog_row_hash, file_hash

CHAIN_REGISTRY_KEYS: tuple[str, ...] = (
    "insee_departements",
    "insee_collectivites_outremer",
    "insee_districts",
    "insee_circonscriptions",
    "insee_arrondissements_municipaux",
    "insee_communes",
)

IDENTITY_REGISTRY_KEYS: tuple[str, ...] = ("insee_pays", "insee_territoire")

ENTITY_TYPES: dict[str, str] = {
    "insee_departements": "departements",
    "insee_collectivites_outremer": "collectivites_outremer",
    "insee_districts": "districts",
    "insee_circonscriptions": "circonscriptions",
    "insee_arrondissements_municipaux": "arrondissements_municipaux",
    "insee_communes": "communes",
    "insee_pays": "pays",
    "insee_territoire": "territoires",
}

OUTPUT_FILENAMES: dict[str, str] = {
    "insee_departements": "departements.parquet",
    "insee_collectivites_outremer": "collectivites_outremer.parquet",
    "insee_districts": "districts.parquet",
    "insee_circonscriptions": "circonscriptions.parquet",
    "insee_arrondissements_municipaux": "arrondissements_municipaux.parquet",
    "insee_communes": "communes.parquet",
    "insee_pays": "pays.parquet",
    "insee_territoire": "territoires.parquet",
}

REQUIRED_COLUMNS = (
    "uri",
    "insee_code",
    "label",
    "start_date",
    "end_date",
    "start_event_uri",
    "end_event_uri",
)


@dataclass(frozen=True)
class EntityCatalog:
    """Rows and source metadata for all COG registries in one run."""

    rows: tuple[dict[str, Any], ...]
    metadata: dict[str, GeoCSVFileMetadata | GeoParquetFileMetadata]
    geometry_metadata: dict[str, GeoParquetFileMetadata] = field(default_factory=dict)

    @property
    def by_entity_key(self) -> dict[str, dict[str, Any]]:
        return {row["entity_key"]: row for row in self.rows}

    @property
    def row_hashes(self) -> dict[str, str]:
        # URI is the public annual-delta key for globally unique rows.  If a
        # malformed input reuses a URI across registries, use composite keys
        # for every collision rather than silently overwriting one row.
        uri_counts: dict[str, int] = {}
        for row in self.rows:
            uri = row["entity_uri"]
            uri_counts[uri] = uri_counts.get(uri, 0) + 1
        result: dict[str, str] = {}
        for row in self.rows:
            key = (
                row["entity_uri"]
                if uri_counts[row["entity_uri"]] == 1
                else row["entity_key"]
            )
            result[key] = row["cog_row_hash"]
        return result


def _metadata_for(
    current_stored_data: InfoCurrentStoredData,
    registry_key: str,
) -> GeoCSVFileMetadata | GeoParquetFileMetadata:
    metadata = current_stored_data.get_data(key=registry_key)
    if not isinstance(metadata, (GeoCSVFileMetadata, GeoParquetFileMetadata)):
        raise TypeError(f"COG registry {registry_key} has unsupported metadata")
    return metadata


def _selected_columns(
    metadata: GeoCSVFileMetadata | GeoParquetFileMetadata,
) -> list[str]:
    names: list[str] = []
    for column in metadata.colnames:
        if isinstance(column, GeometryColumnDataType):
            continue
        if column.name in NON_COG_ROW_COLUMNS:
            continue
        if column.name not in names:
            names.append(column.name)
    missing = [name for name in REQUIRED_COLUMNS if name not in names]
    if missing:
        raise ValueError(f"COG registry {metadata.path} lacks columns {missing}")
    return names


def load_entity_catalog(
    duckdb_connection: duckdb.DuckDBPyConnection,
    current_stored_data: InfoCurrentStoredData,
    *,
    include_identities: bool = True,
) -> EntityCatalog:
    """Read COG rows without fetching their potentially large geometries."""

    keys = list(CHAIN_REGISTRY_KEYS)
    if include_identities:
        keys.extend(IDENTITY_REGISTRY_KEYS)
    metadata_by_key: dict[str, GeoCSVFileMetadata | GeoParquetFileMetadata] = {}
    geometry_metadata: dict[str, GeoParquetFileMetadata] = {}
    rows: list[dict[str, Any]] = []
    for registry_key in keys:
        input_key = (
            f"cog_input_{registry_key}"
            if f"cog_input_{registry_key}" in current_stored_data.data
            else registry_key
        )
        metadata = _metadata_for(current_stored_data, input_key)
        metadata_by_key[registry_key] = metadata
        if registry_key in CHAIN_REGISTRY_KEYS:
            geometry_key = (
                f"cog_step07_{registry_key}"
                if f"cog_step07_{registry_key}" in current_stored_data.data
                else registry_key
            )
            geometry_metadata_value = current_stored_data.get_data(geometry_key)
            if isinstance(geometry_metadata_value, GeoParquetFileMetadata):
                geometry_metadata[registry_key] = geometry_metadata_value
        selected = _selected_columns(metadata)
        import_query = metadata.get_duckdb_sql_import_query(keep_colnames=selected)
        quoted = ", ".join(f'"{name}"' for name in selected)
        result = duckdb_connection.execute(
            f"SELECT {quoted} FROM ({import_query}) AS cog_source"
        )
        names = [item[0] for item in result.description]
        for values in result.fetchall():
            source_row = dict(zip(names, values, strict=True))
            uri = source_row.get("uri")
            if not isinstance(uri, str) or not uri:
                raise ValueError(f"COG registry {registry_key} contains a row without URI")
            row = dict(source_row)
            row.update(
                {
                    "registry_key": registry_key,
                    "entity_type": ENTITY_TYPES[registry_key],
                    "entity_uri": uri,
                    "entity_key": f"{registry_key}|{uri}",
                    "source_path": str(metadata.path.resolve()),
                }
            )
            row["cog_row_hash"] = cog_row_hash(
                {
                    **source_row,
                    "registry_key": registry_key,
                    "entity_type": ENTITY_TYPES[registry_key],
                }
            )
            rows.append(row)
    rows.sort(key=lambda row: (row["registry_key"], row["entity_uri"], row["start_date"] or ""))
    return EntityCatalog(
        rows=tuple(rows),
        metadata=metadata_by_key,
        geometry_metadata=geometry_metadata,
    )


def create_entity_table(
    duckdb_connection: duckdb.DuckDBPyConnection,
    catalog: EntityCatalog,
    table_name: str = "cog_entities",
) -> None:
    """Materialise the lightweight catalog used by SQL resolution."""

    if table_name != "cog_entities":
        raise ValueError("Only the internal cog_entities table name is supported")
    duckdb_connection.execute("DROP TABLE IF EXISTS cog_entities")
    duckdb_connection.execute(
        """
        CREATE TABLE cog_entities (
            registry_key VARCHAR,
            entity_type VARCHAR,
            entity_uri VARCHAR,
            entity_key VARCHAR,
            insee_code VARCHAR,
            label VARCHAR,
            start_date DATE,
            end_date DATE,
            start_event_uri VARCHAR,
            end_event_uri VARCHAR,
            cog_row_hash VARCHAR,
            source_path VARCHAR
        )
        """
    )
    duckdb_connection.executemany(
        """
        INSERT INTO cog_entities VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        """,
        [
            (
                row["registry_key"],
                row["entity_type"],
                row["entity_uri"],
                row["entity_key"],
                row["insee_code"],
                row["label"],
                row["start_date"],
                row["end_date"],
                row["start_event_uri"],
                row["end_event_uri"],
                row["cog_row_hash"],
                row["source_path"],
            )
            for row in catalog.rows
        ],
    )


def create_base_geometry_view(
    duckdb_connection: duckdb.DuckDBPyConnection,
    catalog: EntityCatalog,
) -> None:
    """Create a lightweight union of the six step-07 geometry inputs."""

    selects = []
    for registry_key in CHAIN_REGISTRY_KEYS:
        metadata = catalog.geometry_metadata.get(registry_key, catalog.metadata[registry_key])
        if not isinstance(metadata, GeoParquetFileMetadata):
            raise TypeError(f"Step-07 input {registry_key} must be GeoParquet")
        path = str(metadata.path.resolve()).replace("'", "''")
        snapshot = file_hash(metadata.path)
        selects.append(
            f"""
            SELECT
                '{registry_key}' AS registry_key,
                '{ENTITY_TYPES[registry_key]}' AS entity_type,
                uri,
                '{registry_key}' || '|' || uri AS entity_key,
                insee_code,
                start_date,
                end_date,
                CAST(geometry AS GEOMETRY('OGC:CRS84')) AS geometry,
                geometry_source,
                '{snapshot}' AS source_snapshot,
                '{snapshot}' AS source_hash
            FROM read_parquet('{path}')
            """
        )
    duckdb_connection.execute(
        "CREATE OR REPLACE TEMPORARY VIEW cog_base_geometries AS "
        + " UNION ALL ".join(selects)
    )


def validate_catalog(catalog: EntityCatalog) -> list[dict[str, str]]:
    """Return global identity problems without hiding any entity row."""

    issues: list[dict[str, str]] = []
    by_uri: dict[str, list[dict[str, Any]]] = {}
    by_key: dict[str, list[dict[str, Any]]] = {}
    for row in catalog.rows:
        by_uri.setdefault(row["entity_uri"], []).append(row)
        by_key.setdefault(row["entity_key"], []).append(row)
    for uri, rows in sorted(by_uri.items()):
        if len(rows) > 1:
            issues.append(
                {
                    "severity": "BLOQUANT",
                    "code": "duplicate_global_uri",
                    "entity_uri": uri,
                    "message": f"URI appears {len(rows)} times across COG registries",
                }
            )
    for key, rows in sorted(by_key.items()):
        if len(rows) > 1:
            issues.append(
                {
                    "severity": "BLOQUANT",
                    "code": "duplicate_entity_key",
                    "entity_uri": key,
                    "message": f"Composite entity key appears {len(rows)} times",
                }
            )
    return issues


def source_file_hashes(catalog: EntityCatalog) -> dict[str, str]:
    """Hash COG inputs under stable logical keys.

    Absolute working-directory paths must not participate in acquisition
    identities: the same raw inputs copied into two different output folders
    represent the same COG snapshot and must reuse the same cache entries.
    """

    from .model import file_hash

    return {
        key: file_hash(metadata.path)
        for key, metadata in sorted(catalog.metadata.items())
    }
