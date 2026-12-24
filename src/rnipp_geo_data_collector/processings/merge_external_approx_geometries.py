import csv
import logging
from pathlib import Path

import duckdb

from ..metadata import GeoParquetFileMetadata, InfoCurrentStoredData

logger = logging.getLogger(__name__)


# Registry keys of the four approximate external partitions, as registered by
# their add-on steps (11: Morocco, 12: Tunisia, 13: Algeria, 14: the former
# French colonies and concessions). Each is a GeoParquetFileMetadata carrying
# the partition contour of every entity of the protectorate / department /
# former-colony partition, with its INSEE code, its period and an
# ``external_approx_*`` geometry_source. The foreign-territories partition
# (step 15, ``pays`` + ``territoires`` registries) is a standalone
# deliverable — those identity registries carry no geometry column, so it is
# never backfilled here.
MOROCCO_PARTITION_REGISTRY_KEY = "morocco_protectorate_1943_1956"
TUNISIA_PARTITION_REGISTRY_KEY = "tunisia_protectorate_1943_1956"
ALGERIA_PARTITION_REGISTRY_KEY = "algeria_departments_1943_1962"
FORMER_COLONIES_PARTITION_REGISTRY_KEY = "former_colonies_1943_2007"

PARTITION_REGISTRY_KEYS: tuple[str, ...] = (
    MOROCCO_PARTITION_REGISTRY_KEY,
    TUNISIA_PARTITION_REGISTRY_KEY,
    ALGERIA_PARTITION_REGISTRY_KEY,
    FORMER_COLONIES_PARTITION_REGISTRY_KEY,
)

# Registry keys of the chain tables backfilled by this step: the three tables
# with an overseas counterpart in the partitions (communes, départements,
# overseas collectivités). They are registered by step 09 (``replace_data``),
# so they point at the ``09_processing`` outputs when this step runs. The
# three other chain tables (districts, circonscriptions, arrondissements
# municipaux) have no overseas counterpart in the partitions and keep pointing
# at the step-09 outputs.
BACKFILLED_REGISTRY_KEYS: tuple[str, ...] = (
    "insee_communes",
    "insee_departements",
    "insee_collectivites_outremer",
)


def merge_external_approx_geometries(
    duckdb_connection: duckdb.DuckDBPyConnection,
    current_stored_data: InfoCurrentStoredData,
    output_dir: Path,
) -> None:
    """Backfill the chain tables from the external approximate partitions.

    The Morocco (1943-1956), Tunisia (1943-1956), Algeria (1943-1962) and
    former-colonies (1943-2007) partitions of steps 11 to 13 and 14 carry
    the approximate contours of the entities of the French protectorates, of
    the four French departments of Algeria and of the former French colonies
    and concessions. Those entities mostly disappeared with the
    independences: in the COG chain they are historical rows (``end_date``
    not null) that step 09 could not deduce (no successor, no Admin Express
    layer) and therefore left with a NULL geometry. This step fills those
    NULL geometries from the partition contours, so the chain carries the
    approximate overseas contours alongside the deduced metropolitan ones.

    The join is **data-driven and period-aware** — the INSEE code alone is
    never enough, because INSEE reuses codes after a gap (95101 is both the
    former Casablanca and the current Bray-et-Lû; 91 is both the former Alger
    département and the current Essonne). A partition row fills a chain row
    when all of the following hold:

    - they share the same ``insee_code``;
    - the chain row is historical (``end_date`` not null) and still without a
      contour (``geometry`` is null) — an existing contour is never overwritten;
    - the chain row period is **contained** in the partition period
      (``chain.start_date >= partition.start_date`` and
      ``chain.end_date <= partition.end_date``), which is what separates the
      former entity (within the protectorate period) from the later one
      reusing the code (outside it).

    The partitions carry **disjoint (code, period) ranges**, so a chain row
    matches at most one partition row: the protectorate partitions cover
    disjoint code ranges, and the former-colonies partition mirrors the chain
    periods of the codes it reuses between consecutive historical rows
    (98402 Comores then Mayotte, 98501 ×2, 98406 ×2, 98204/98206/98207 ×2 —
    adjacent non-overlapping periods by construction). The ``ROW_NUMBER``
    dedup below is a defensive hardening for future multi-period code reuse:
    if a chain row ever matched several partition rows, the most specific
    partition wins (tightest period, ties broken by partition key) and the
    multiplicity is logged. A partition code may still match several chain
    rows (a code reused by several consecutive historical rows of the same
    territory, e.g. the three Berrouaghia rows of 91202), each filled with
    the same contour.

    Every row of the three backfilled tables is preserved; only the NULL
    geometries of the matched historical rows are filled, with the partition
    ``geometry_source`` (``external_approx_morocco`` / ``_tunisia`` /
    ``_algeria``, and for the former colonies the per-territory
    ``external_approx_<historical English name>`` vocabulary of the curated
    spec). The ``osm_id`` of those rows stays null (they were never
    filled from OSM). The ``09_processing`` outputs are never rewritten: the
    enriched tables are written to ``output_dir`` (``16_processing``) and the
    three registry keys are repointed there **last**, so any failure above
    leaves the registry intact (still pointing at the step-09 outputs).

    The partitions are optional add-ons: a partition that is not registered
    (its step failed or was skipped) is logged and skipped, the others still
    backfill. With no partition registered at all, the step is a no-op (the
    output directory is not even created). This step never fails the run.

    Args:
        duckdb_connection: Active DuckDB connection with the spatial
            extension loaded.
        current_stored_data: Registry of the currently stored datasets (the
            three step-09 chain outputs must be registered; the partitions
            are optional).
        output_dir: Directory where the enriched chain tables are written
            (``16_processing``).
    """
    logger.info(
        "Merging the external approximate partitions (Morocco, Tunisia and "
        "Algeria protectorates/departments, former French colonies and "
        "concessions) into the chain tables"
    )

    # Partitions: optional add-ons — skip the ones that are not registered
    # (their step failed or was skipped), never fail on them.
    partitions: list[tuple[str, GeoParquetFileMetadata]] = []
    for registry_key in PARTITION_REGISTRY_KEYS:
        if registry_key not in current_stored_data.data:
            logger.warning(
                f"External partition '{registry_key}' is not registered — "
                "skipping it (is its add-on step successful?)"
            )
            continue
        metadata = current_stored_data.get_data(key=registry_key)
        if not isinstance(metadata, GeoParquetFileMetadata):
            logger.warning(
                f"The metadata for the {registry_key} table is not a "
                "GeoParquetFileMetadata — skipping it"
            )
            continue
        partitions.append((registry_key, metadata))
    if not partitions:
        logger.info(
            "No external approximate partition registered — nothing to merge "
            "into the chain (the chain tables keep pointing at the step-09 "
            "outputs)"
        )
        return

    # Chain tables: the backfill targets — required (step 09 outputs).
    chain_metadata: dict[str, GeoParquetFileMetadata] = {}
    for registry_key in BACKFILLED_REGISTRY_KEYS:
        metadata = current_stored_data.get_data(key=registry_key)
        if not isinstance(metadata, GeoParquetFileMetadata):
            raise TypeError(
                f"The metadata for the {registry_key} table is not a "
                "GeoParquetFileMetadata (is step 09 registered?)"
            )
        chain_metadata[registry_key] = metadata

    # Union of the chain tables (common columns only): the join target of the
    # partitions.
    chain_union_selects = " UNION ALL ".join(
        f"""
        SELECT
            '{registry_key}' AS registry_key,
            uri,
            insee_code,
            label,
            start_date,
            end_date,
            geometry
        FROM read_parquet('{metadata.path.resolve()!s}')
        """
        for registry_key, metadata in chain_metadata.items()
    )
    duckdb_connection.execute(
        f"""
        CREATE OR REPLACE TEMPORARY VIEW chain_tables AS
        {chain_union_selects}
        """
    )

    # The raw matches: one row per (chain row, partition row) match, carrying
    # the chain row identity and period, its entity table, the partition
    # contour and source, and the partition period. A chain row should match
    # at most one partition row (the partitions carry disjoint
    # (code, period) ranges — see the docstring); the ROW_NUMBER dedup below
    # is a defensive hardening for future multi-period code reuse.
    partition_join_selects = " UNION ALL ".join(
        f"""
        SELECT
            c.uri,
            c.insee_code,
            c.label,
            c.start_date,
            c.end_date,
            c.registry_key,
            p.geometry,
            p.geometry_source,
            '{registry_key}' AS partition_key,
            p.start_date AS partition_start_date,
            p.end_date AS partition_end_date
        FROM read_parquet('{metadata.path.resolve()!s}') p
        JOIN chain_tables c ON c.insee_code = p.insee_code
            AND c.geometry IS NULL
            AND c.end_date IS NOT NULL
            AND c.start_date >= p.start_date
            AND c.end_date <= p.end_date
        WHERE p.geometry IS NOT NULL
        """
        for registry_key, metadata in partitions
    )
    duckdb_connection.execute(
        f"""
        CREATE OR REPLACE TEMPORARY TABLE external_geometry_matches AS
        {partition_join_selects}
        """
    )
    # Log the unexpected multiplicity (several partition rows matching the
    # same chain row) before the dedup — with the disjoint (code, period)
    # ranges there should be none, so a non-empty result flags a partition
    # overlap worth investigating.
    multi_matches = duckdb_connection.execute(
        """
        SELECT uri, count(*) AS n, string_agg(DISTINCT partition_key, ', ')
        FROM external_geometry_matches
        GROUP BY uri
        HAVING count(*) > 1
        ORDER BY n DESC, uri
        """
    ).fetchall()
    if multi_matches:
        preview = ", ".join(
            f"{uri} ({n}× {keys})" for uri, n, keys in multi_matches[:10]
        )
        logger.warning(
            f"{len(multi_matches)} chain rows matched several partition rows "
            f"({preview}{' …' if len(multi_matches) > 10 else ''}) — the most "
            "specific partition wins (tightest period, ties broken by "
            "partition key)"
        )
    # The fills: one row per chain row to backfill — the defensive ROW_NUMBER
    # dedup keeps a single deterministic match per uri (the most specific
    # partition wins: tightest period, ties broken by partition key and
    # partition start date).
    duckdb_connection.execute(
        """
        CREATE OR REPLACE TEMPORARY TABLE external_geometry_fills AS
        SELECT uri,
               insee_code,
               label,
               start_date,
               end_date,
               registry_key,
               geometry,
               geometry_source,
               partition_key
        FROM (
            SELECT *,
                   row_number() OVER (
                       PARTITION BY uri
                       ORDER BY date_diff('day', partition_start_date,
                                            partition_end_date),
                                partition_key,
                                partition_start_date
                   ) AS match_rank
            FROM external_geometry_matches
        )
        WHERE match_rank = 1
        """
    )
    fill_count = duckdb_connection.execute(
        "SELECT count(*) FROM external_geometry_fills"
    ).fetchone()
    logger.info(
        f"{fill_count[0] if fill_count else 0} chain rows matched an external "
        "partition contour"
    )

    # Export: every row of the three chain tables is preserved; only the NULL
    # geometries of the matched historical rows are filled (an existing
    # contour is never overwritten), with the partition geometry_source. The
    # row order matches the step-09 export (insee_code, start_date).
    output_dir.mkdir(parents=True, exist_ok=True)
    final_paths: dict[str, Path] = {}
    for registry_key, metadata in chain_metadata.items():
        entity = registry_key.removeprefix("insee_")
        output_parquet_path = output_dir / metadata.path.name
        final_paths[registry_key] = output_parquet_path
        duckdb_connection.execute(
            f"""
            COPY (
                SELECT t.* REPLACE (
                    COALESCE(f.geometry, CAST(t.geometry AS GEOMETRY)) AS geometry,
                    CASE
                        WHEN t.geometry IS NULL AND f.geometry IS NOT NULL
                        THEN f.geometry_source
                        ELSE t.geometry_source
                    END AS geometry_source
                )
                FROM read_parquet('{metadata.path.resolve()!s}') t
                LEFT JOIN external_geometry_fills f ON f.uri = t.uri
                ORDER BY t.insee_code, t.start_date
            )
            TO '{output_parquet_path.resolve()!s}'
            (FORMAT PARQUET)
            """
        )
        filled = duckdb_connection.execute(
            f"""
            SELECT count(*)
            FROM external_geometry_fills
            WHERE registry_key = '{registry_key}'
            """
        ).fetchone()
        logger.info(
            f"{entity}: written to {output_parquet_path}, "
            f"{filled[0] if filled else 0} rows backfilled from the partitions"
        )

    # Coverage report: one row per backfilled chain row, plus per-partition
    # the list of partition codes that found no eligible chain row (there
    # should be none once the step-09 code-reuse guard is in place).
    _write_external_geometry_coverage_report(
        duckdb_connection=duckdb_connection,
        output_dir=output_dir,
        partitions=partitions,
    )

    # Registry: repoint the three backfilled tables at the 16_processing
    # outputs — last and atomically, so a failure above leaves the registry
    # intact (still pointing at the step-09 outputs).
    for registry_key, metadata in chain_metadata.items():
        current_stored_data.replace_data(
            key=registry_key,
            value=GeoParquetFileMetadata(
                path=final_paths[registry_key],
                colnames=metadata.colnames,
            ),
        )
    logger.info(
        "External approximate merge done: the three backfilled chain tables "
        f"of {output_dir} carry the partition contours"
    )


def _write_external_geometry_coverage_report(
    duckdb_connection: duckdb.DuckDBPyConnection,
    output_dir: Path,
    partitions: list[tuple[str, GeoParquetFileMetadata]],
) -> None:
    """Write the backfill coverage report of the external partitions.

    One row per backfilled chain row (entity table, uri, INSEE code, label,
    period, partition and geometry_source), written to
    ``<output_dir>/external_geometry_coverage.csv``. For every partition, the
    codes that found no eligible chain row are logged as a warning — with the
    step-09 code-reuse guard in place there should be none, so a non-empty
    list flags a chain table that lost a contour the partition expects to
    fill. A missing report never fails the run.

    Args:
        duckdb_connection: Active DuckDB connection with the spatial
            extension loaded and the ``external_geometry_fills`` temporary
            table built.
        output_dir: Directory of the step outputs (``16_processing``).
        partitions: Registry key → metadata of the registered partitions.
    """
    report_path = output_dir / "external_geometry_coverage.csv"
    query_rows = duckdb_connection.execute(
        """
        SELECT
            registry_key,
            uri,
            insee_code,
            label,
            start_date,
            end_date,
            partition_key,
            geometry_source
        FROM external_geometry_fills
        ORDER BY partition_key, insee_code, start_date
        """
    ).fetchall()
    rows: list[dict[str, str]] = [
        {
            "entity": registry_key.removeprefix("insee_"),
            "uri": uri,
            "insee_code": insee_code,
            "label": label,
            "start_date": start_date,
            "end_date": end_date,
            "partition": partition_key,
            "geometry_source": geometry_source,
        }
        for registry_key, uri, insee_code, label, start_date, end_date, partition_key, geometry_source in query_rows
    ]
    with open(report_path, mode="w", newline="", encoding="utf-8") as report_file:
        writer = csv.DictWriter(
            report_file,
            fieldnames=[
                "entity",
                "uri",
                "insee_code",
                "label",
                "start_date",
                "end_date",
                "partition",
                "geometry_source",
            ],
        )
        writer.writeheader()
        writer.writerows(rows)

    for registry_key, metadata in partitions:
        unmatched = duckdb_connection.execute(
            f"""
            SELECT p.insee_code
            FROM read_parquet('{metadata.path.resolve()!s}') p
            WHERE p.insee_code NOT IN (
                SELECT insee_code
                FROM external_geometry_fills
                WHERE partition_key = '{registry_key}'
            )
            ORDER BY p.insee_code
            """
        ).fetchall()
        unmatched_codes = [insee_code for (insee_code,) in unmatched]
        if unmatched_codes:
            preview = ", ".join(unmatched_codes[:50])
            suffix = (
                f" (+{len(unmatched_codes) - 50} more)"
                if len(unmatched_codes) > 50
                else ""
            )
            logger.warning(
                f"{registry_key}: {len(unmatched_codes)} partition codes found "
                f"no eligible chain row: {preview}{suffix}"
            )
        else:
            logger.info(
                f"{registry_key}: every partition code found an eligible chain row"
            )
    logger.info(
        f"External geometry coverage report written to {report_path}: "
        f"{len(rows)} backfilled chain rows"
    )
