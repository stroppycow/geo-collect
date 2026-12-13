import logging
import re
from pathlib import Path
from typing import NamedTuple

import duckdb

from ..metadata import (
    GeoCSVFileMetadata,
    GeometryColumnDataType,
    GeoParquetFileMetadata,
    InfoCurrentStoredData,
    StringColumnDataType,
)

logger = logging.getLogger(__name__)


class GeometryMergeSpec(NamedTuple):
    """Matching specification of one COG entity type against its Admin Express
    COG contours."""

    entity: str
    registry_key: str
    adminexpress_registry_key: str | None
    output_filename: str


GEOMETRY_MERGE_SPECS: tuple[GeometryMergeSpec, ...] = (
    GeometryMergeSpec(
        entity="departements",
        registry_key="insee_departements",
        adminexpress_registry_key="adminexpress_departements",
        output_filename="departements.parquet",
    ),
    GeometryMergeSpec(
        entity="collectivites_outremer",
        registry_key="insee_collectivites_outremer",
        adminexpress_registry_key="adminexpress_collectivites_territoriales",
        output_filename="collectivites_outremer.parquet",
    ),
    GeometryMergeSpec(
        entity="districts",
        registry_key="insee_districts",
        adminexpress_registry_key=None,
        output_filename="districts.parquet",
    ),
    GeometryMergeSpec(
        entity="circonscriptions",
        registry_key="insee_circonscriptions",
        adminexpress_registry_key=None,
        output_filename="circonscriptions.parquet",
    ),
    GeometryMergeSpec(
        entity="arrondissements_municipaux",
        registry_key="insee_arrondissements_municipaux",
        adminexpress_registry_key="adminexpress_arrondissements_municipaux",
        output_filename="arrondissements_municipaux.parquet",
    ),
    GeometryMergeSpec(
        entity="communes",
        registry_key="insee_communes",
        adminexpress_registry_key="adminexpress_communes",
        output_filename="communes.parquet",
    ),
)


def _merge_entity_geometry(
    duckdb_connection: duckdb.DuckDBPyConnection,
    spec: GeometryMergeSpec,
    output_dir: Path,
    current_stored_data: InfoCurrentStoredData,
) -> None:
    """Left-join one COG entity table to its Admin Express contours.

    Every row of the COG table (historical or current) is kept; only the
    currently valid rows (``end_date IS NULL``) are matched on the INSEE
    geographic code, so that a matched row gets the current contour of its
    code and every other row gets a NULL geometry. The trailing
    ``geometry_source`` column records the provenance of each contour:
    ``adminexpress`` for a matched row, NULL when the row has no geometry.
    """
    cog_metadata = current_stored_data.get_data(key=spec.registry_key)
    if not isinstance(cog_metadata, GeoCSVFileMetadata):
        raise TypeError(
            f"The metadata for the {spec.entity} table is not a GeoCSVFileMetadata"
        )

    geometry_column = GeometryColumnDataType(name="geometry")
    source_column = StringColumnDataType(name="geometry_source")
    output_colnames = list(cog_metadata.colnames) + [
        geometry_column,
        source_column,
    ]

    cog_view_name = f"cog_{spec.entity}"
    duckdb_connection.execute(
        f"""
        CREATE OR REPLACE TEMPORARY VIEW {cog_view_name} AS
        {cog_metadata.get_duckdb_sql_import_query()}
        """
    )

    if spec.adminexpress_registry_key is None:
        # No Admin Express layer covers this entity (e.g. the TAAF districts):
        # every row keeps a NULL geometry.
        select_query = f"""
            SELECT
                {", ".join(c.name for c in cog_metadata.colnames)},
                CAST(NULL AS {geometry_column.duckdb_type}) AS geometry,
                CAST(NULL AS {source_column.duckdb_type}) AS geometry_source
            FROM {cog_view_name}
            ORDER BY insee_code, start_date
        """
    else:
        adminexpress_metadata = current_stored_data.get_data(
            key=spec.adminexpress_registry_key
        )
        if not isinstance(adminexpress_metadata, GeoParquetFileMetadata):
            raise TypeError(
                f"The metadata for the {spec.adminexpress_registry_key} table "
                "is not a GeoParquetFileMetadata"
            )
        adminexpress_view_name = f"adminexpress_{spec.entity}"
        duckdb_connection.execute(
            f"""
            CREATE OR REPLACE TEMPORARY VIEW {adminexpress_view_name} AS
            {
                adminexpress_metadata.get_duckdb_sql_import_query(
                    keep_colnames=["code_insee", "geometrie"]
                )
            }
            """
        )
        select_query = f"""
            SELECT
                {", ".join(f"c.{c.name}" for c in cog_metadata.colnames)},
                ae.geometrie AS geometry,
                CASE WHEN ae.geometrie IS NOT NULL THEN 'adminexpress' END
                    AS geometry_source
            FROM {cog_view_name} c
            LEFT JOIN {adminexpress_view_name} ae
                ON c.end_date IS NULL AND c.insee_code = ae.code_insee
            ORDER BY c.insee_code, c.start_date
        """

    output_parquet_path = output_dir / spec.output_filename
    duckdb_connection.execute(
        f"""
        COPY ({select_query})
        TO '{output_parquet_path.resolve()!s}'
        (FORMAT PARQUET)
        """
    )

    counts = duckdb_connection.execute(
        f"""
        SELECT count(*), count(geometry), sum(CASE WHEN end_date IS NULL THEN 1 ELSE 0 END)
        FROM ({select_query})
        """
    ).fetchone()
    if counts is None:
        raise RuntimeError(
            f"Failed to count the rows of the merged {spec.entity} table"
        )
    total, matched, active = counts
    logger.info(
        f"{spec.entity}: {total} COG rows written to {output_parquet_path}, "
        f"{active} currently valid rows, {matched} matched with an Admin Express "
        f"geometry, {total - matched} with a NULL geometry"
    )

    current_stored_data.replace_data(
        key=spec.registry_key,
        value=GeoParquetFileMetadata(
            path=output_parquet_path,
            colnames=output_colnames,
        ),
    )


def merge_adminexpress_geometry(
    duckdb_connection: duckdb.DuckDBPyConnection,
    current_stored_data: InfoCurrentStoredData,
    output_dir: Path,
) -> None:
    """Attach the current Admin Express COG contours to the historized COG
    entities by LEFT JOIN on the INSEE geographic code.

    For each entity type (departements, collectivites_outremer, districts,
    circonscriptions, arrondissements_municipaux, communes), a new
    GeoParquet file is produced
    with all the COG columns plus two trailing columns: ``geometry`` (native
    ``GEOMETRY('OGC:CRS84')``, NULL for the rows with no matching contour)
    and ``geometry_source`` (``adminexpress`` for a matched row, NULL when
    the row has no contour — the two columns are NULL together).
    Every COG row — historical or currently valid — is preserved: the join
    only associates a geometry to the rows with ``end_date IS NULL`` whose
    INSEE code exists in the corresponding Admin Express layer. The registry
    is updated with the new files.

    Args:
        duckdb_connection: Active DuckDB connection with the spatial
            extension loaded (needed to read and write GeoParquet files).
        current_stored_data: Registry of the currently stored datasets.
        output_dir: Directory where the enriched GeoParquet files are written
            (``07_processing``).
    """
    logger.info(
        "Merging the Admin Express COG geometries into the COG tables "
        "(LEFT JOIN on the INSEE geographic code)"
    )
    output_dir.mkdir(parents=True, exist_ok=True)

    for spec in GEOMETRY_MERGE_SPECS:
        _merge_entity_geometry(
            duckdb_connection=duckdb_connection,
            spec=spec,
            output_dir=output_dir,
            current_stored_data=current_stored_data,
        )

    logger.info(
        re.sub(
            string="""
            Added the geometry column (Admin Express COG contours, LEFT JOIN
            on the INSEE geographic code) to the departements,
            collectivites_outremer, districts, circonscriptions,
            arrondissements_municipaux and communes tables.
            """.replace("\r\n", "\n")
            .replace("\n", " ")
            .replace("\t", " "),
            pattern=r"[ ]+",
            repl=" ",
        )
    )
