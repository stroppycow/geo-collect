import csv
import logging
from pathlib import Path

import duckdb

from ..graph.graph_event import build_history_graph_of_geo_entities
from ..metadata import GeoParquetFileMetadata, InfoCurrentStoredData

logger = logging.getLogger(__name__)


# Registry keys of the six COG entity tables processed by steps 07 and 08:
# the historical contours of each of them are deduced by this step.
HISTORICAL_GEOMETRY_REGISTRY_KEYS: tuple[str, ...] = (
    "insee_departements",
    "insee_collectivites_outremer",
    "insee_districts",
    "insee_circonscriptions",
    "insee_arrondissements_municipaux",
    "insee_communes",
)

# Registry key of the Admin Express "communes associées ou déléguées" layer:
# the only source carrying the contour of a former commune itself (the
# associated or delegated communes are generally the old communes).
COMMUNE_ASSOCIEE_OU_DELEGUEE_REGISTRY_KEY = (
    "adminexpress_communes_associees_ou_deleguees"
)

# Values written in the geometry_source column of the deduced historical
# rows (the step-07/08 values 'adminexpress' and 'osm' only mark the
# contours of the currently valid rows).
GEOMETRY_SOURCE_ADMINEXPRESS_ASSOCIEE_OU_DELEGUEE = "adminexpress_associee_ou_deleguee"
GEOMETRY_SOURCE_DEDUCED = "deduced"
GEOMETRY_SOURCE_DEDUCED_UNION = "deduced_union"
# Exact deduction: the reachable contour-carrying row shares the INSEE code
# of the historical row (re-enrolment or renaming of the same entity: the
# territory is unchanged, the contour of the latest row is the historical
# one). The two other values mark the approximate deductions (merge chains:
# the descendant territory only approximates the historical one).
GEOMETRY_SOURCE_DEDUCED_SAME_CODE = "deduced_same_code"

# Columns kept in the event graph union view: the event columns needed to
# link the historical rows to their successors. The geometry columns of the
# step-08 GeoParquet files are excluded to keep the graph light.
GRAPH_KEEP_COLUMNS: list[str] = [
    "uri",
    "insee_code",
    "label",
    "start_date",
    "end_date",
    "start_event_uri",
    "end_event_uri",
]


def _get_step_output_metadata(
    current_stored_data: InfoCurrentStoredData,
    registry_keys: tuple[str, ...],
    step_number: int,
) -> dict[str, GeoParquetFileMetadata]:
    """Registry metadata of the step-output GeoParquet files of the given
    entity tables (GeoParquetFileMetadata), with a loud error when one is
    missing or of the wrong type."""
    metadata_by_key: dict[str, GeoParquetFileMetadata] = {}
    for registry_key in registry_keys:
        metadata = current_stored_data.get_data(key=registry_key)
        if not isinstance(metadata, GeoParquetFileMetadata):
            raise TypeError(
                f"The metadata for the {registry_key} table is not a "
                f"GeoParquetFileMetadata (is step {step_number} registered?)"
            )
        metadata_by_key[registry_key] = metadata
    return metadata_by_key


def _build_movement_edges_table(
    duckdb_connection: duckdb.DuckDBPyConnection,
    graph,
) -> None:
    """Register the directed edges of the event graph in a DuckDB temporary
    table (``geo_entity_movement_edges``): an edge ``source_uri -> target_uri``
    means "the target entity descends from the source one" (they share the
    same geographic event: the source ended, the target started)."""
    duckdb_connection.execute(
        """
        CREATE OR REPLACE TEMPORARY TABLE geo_entity_movement_edges (
            source_uri VARCHAR,
            target_uri VARCHAR
        )
        """
    )
    duckdb_connection.executemany(
        "INSERT INTO geo_entity_movement_edges VALUES (?, ?)",
        [
            (graph.vs[edge.source]["uri"], graph.vs[edge.target]["uri"])
            for edge in graph.es
        ],
    )


def _deduce_historical_geometries(
    duckdb_connection: duckdb.DuckDBPyConnection,
    current_stored_data: InfoCurrentStoredData,
) -> None:
    """Build the ``historical_geometry_deductions`` temporary table: the
    contour deduced for each historical row (``end_date IS NOT NULL`` and
    ``geometry IS NULL``) of the six step-output tables, from the two
    internal sources only:

    1. the Admin Express "communes associées ou déléguées" layer (communes
       only): the layer carries the contour of the former commune itself,
       joined on its INSEE code (priority 1). The join is guarded against
       INSEE code reuse: a delegated or associated commune can only be
       rattachée to a parent commune that already existed when the historical
       row ended, so the deduction is rejected when the rattachement code
       first appears in the chain strictly after the end of the row. The
       former commune 91222 Aïn-Boucif (1947-1962) is the canonical case —
       its code was reused in 1968 by the delegated commune Estouches
       (rattachée to Méréville, a commune created in 1968); without the guard
       the layer would have given Aïn-Boucif the contour of Estouches in
       the Essonne instead of leaving it NULL for the external-approximation
       backfill (step 15);
    2. the event graph, by transitive deduction (priority 2): a historical
       row inherits the contours of the rows it reaches through the directed
       movement graph — an entity only inherits from rows of its own entity
       table. A single reachable contour-carrying row gives its contour:
       ``deduced_same_code`` when it shares the INSEE code of the historical
       row (re-enrolment or renaming of the same entity: the territory is
       unchanged), ``deduced`` otherwise (merge chain: the descendant
       territory only approximates the historical one); several reachable
       rows (a split event, chains of different depths) give the union of
       their contours (``deduced_union``). The transitivity is what
       re-enrolment and renaming chains need: steps 07/08 only fill the
       currently valid rows, so the chain of re-enrolments of a former
       entity ends on a valid row a few hops away;
    3. the same transitive deduction over the unrestricted event graph
       (priority 3), as a fallback for the rows that have no successor at
       all within their own entity table — the entity left its table at its
       end event, so it only survives in another table: the overseas status
       changes (a COM that becomes a department and back, a former commune
       that becomes a territory). Rows that keep a same-table successor are
       never deduced this way: their lineage continues inside their own
       table, and crossing tables would let, e.g., the former Comores
       territory (which lost three of its four islands at the independences)
       inherit Mayotte's contour through the renamed same-code rows of the
       Mayotte lineage.

    A row matched by both sources keeps the layer contour (the commune's own
    contour, more precise than the deduction). Rows matched by neither keep
    no deduction (they keep a NULL geometry in the outputs) — typically the
    former foreign territories (Morocco, Algeria, French protectorates…)
    that disappeared with the independences and have no successor in the
    COG.
    """
    # Union of the six step-output tables: uri, code, label, dates, geometry
    # and provenance of every row, tagged with its registry key.
    union_selects = " UNION ALL ".join(
        f"""
        SELECT
            uri,
            insee_code,
            label,
            start_date,
            end_date,
            geometry,
            geometry_source,
            '{registry_key}' AS registry_key
        FROM read_parquet('{metadata.path.resolve()!s}')
        """
        for registry_key, metadata in _get_step_output_metadata(
            current_stored_data=current_stored_data,
            registry_keys=HISTORICAL_GEOMETRY_REGISTRY_KEYS,
            step_number=8,
        ).items()
    )
    duckdb_connection.execute(
        f"""
        CREATE OR REPLACE TEMPORARY VIEW cog_entity_geometries AS
        {union_selects}
        """
    )

    # The "communes associées ou déléguées" layer of step 06: the contour of
    # every former commune still mapped as an associated or delegated commune
    # of a larger one. The rattachement commune code is kept alongside the
    # contour to guard the join against INSEE code reuse (see the
    # commune_layer_deductions CTE below).
    associee_metadata = current_stored_data.get_data(
        key=COMMUNE_ASSOCIEE_OU_DELEGUEE_REGISTRY_KEY
    )
    if not isinstance(associee_metadata, GeoParquetFileMetadata):
        raise TypeError(
            f"The metadata for the {COMMUNE_ASSOCIEE_OU_DELEGUEE_REGISTRY_KEY} "
            "table is not a GeoParquetFileMetadata (is step 06 registered?)"
        )
    duckdb_connection.execute(
        f"""
        CREATE OR REPLACE TEMPORARY VIEW adminexpress_communes_associees_ou_deleguees AS
        {
            associee_metadata.get_duckdb_sql_import_query(
                keep_colnames=[
                    "code_insee",
                    "geometrie",
                    "code_insee_de_la_commune_de_rattach",
                ]
            )
        }
        """
    )

    # Movement edges restricted to the rows of the same entity table: the
    # event graph links the rows of the six tables at their shared events,
    # and a cross-type edge would let, e.g., a commune inherit the contour
    # of a department started at the same event. This same-table edge set
    # drives the primary deduction (priority 2). The unrestricted edge set
    # (geo_entity_movement_edges) is only used as a fallback (priority 3),
    # and only for the rows that have no successor at all within their own
    # entity table: their entity left the table at its end event, so the
    # only way it survives is in another table — typically the overseas
    # status changes (a COM that becomes a department, or a former commune
    # that becomes a territory) whose successor lives in another entity
    # table. Rows that keep a same-table successor are left to the
    # same-table deduction (or to no deduction): crossing tables for them
    # would risk inheriting an unrelated contour — the former Comores
    # territory, which lost three of its four islands at the independences,
    # would otherwise inherit Mayotte's contour through the renamed
    # same-code rows of the Mayotte lineage.
    duckdb_connection.execute(
        """
        CREATE OR REPLACE TEMPORARY TABLE movement_edges_same_table AS
        SELECT e.source_uri, e.target_uri
        FROM geo_entity_movement_edges e
        JOIN cog_entity_geometries s ON s.uri = e.source_uri
        JOIN cog_entity_geometries t ON t.uri = e.target_uri
        WHERE s.registry_key = t.registry_key
        """
    )

    # First appearance of every INSEE code in the chain (earliest start_date
    # across the six tables): the lookup the INSEE code-reuse guard of the
    # "communes associées ou déléguées" layer deduction joins against (see the
    # commune_layer_deductions CTE below). Materialised as its own table so
    # the guard is a plain left join inside the deduction query instead of a
    # correlated subquery — the subquery would perturb the query plan of the
    # recursive graph traversal and re-order the accumulation of the
    # ST_Union_Agg of the deduced unions (byte-level floating-point churn on
    # contours the guard does not even touch).
    duckdb_connection.execute(
        """
        CREATE OR REPLACE TEMPORARY TABLE insee_code_first_start AS
        SELECT insee_code, min(start_date) AS first_start_date
        FROM cog_entity_geometries
        GROUP BY insee_code
        """
    )

    duckdb_connection.execute(
        f"""
        CREATE OR REPLACE TEMPORARY TABLE historical_geometry_deductions AS
        WITH RECURSIVE
        historical_rows AS (
            SELECT uri, insee_code, registry_key, end_date
            FROM cog_entity_geometries
            WHERE end_date IS NOT NULL AND geometry IS NULL
        ),
        reachable_same_table(source_uri, target_uri) AS (
            SELECT e.source_uri, e.target_uri
            FROM movement_edges_same_table e
            JOIN historical_rows h ON h.uri = e.source_uri
            UNION
            SELECT r.source_uri, e.target_uri
            FROM reachable_same_table r
            JOIN movement_edges_same_table e ON e.source_uri = r.target_uri
        ),
        fallback_rows AS (
            -- Historical rows with no successor at all within their own
            -- entity table: the only rows the cross-table fallback may
            -- deduce. A row that keeps a same-table successor is left to
            -- the same-table deduction (priority 2) or to no deduction, so
            -- a territory whose lineage continues (even into renamed
            -- same-code rows of a different territory) never inherits a
            -- contour across tables.
            SELECT h.uri, h.insee_code
            FROM historical_rows h
            WHERE NOT EXISTS (
                SELECT 1
                FROM movement_edges_same_table st
                WHERE st.source_uri = h.uri
            )
        ),
        reachable_all_edges(source_uri, target_uri) AS (
            SELECT e.source_uri, e.target_uri
            FROM geo_entity_movement_edges e
            JOIN fallback_rows h ON h.uri = e.source_uri
            UNION
            SELECT r.source_uri, e.target_uri
            FROM reachable_all_edges r
            JOIN geo_entity_movement_edges e ON e.source_uri = r.target_uri
        ),
        commune_layer_deductions AS (
            SELECT
                h.uri,
                l.geometries AS geometry,
                '{GEOMETRY_SOURCE_ADMINEXPRESS_ASSOCIEE_OU_DELEGUEE}'
                    AS geometry_source,
                1 AS priority
            FROM historical_rows h
            JOIN (
                SELECT
                    code_insee,
                    any_value(code_insee_de_la_commune_de_rattach)
                        AS parent_code,
                    ST_Union_Agg(geometrie) AS geometries
                FROM adminexpress_communes_associees_ou_deleguees
                WHERE geometrie IS NOT NULL
                GROUP BY code_insee
            ) l ON l.code_insee = h.insee_code
            LEFT JOIN insee_code_first_start cfs
                ON cfs.insee_code = l.parent_code
            WHERE h.registry_key = 'insee_communes'
                -- INSEE code-reuse guard: a delegated or associated commune
                -- can only be rattachée to a parent commune that already
                -- existed when the historical row ended. When the rattachement
                -- code first appears in the chain strictly after the end of
                -- the row, the layer row describes a later entity reusing the
                -- INSEE code (e.g. 91222 Aïn-Boucif, 1947-1962, whose code was
                -- reused in 1968 by the delegated commune Estouches, rattachée
                -- to Méréville — a commune created in 1968): the deduction is
                -- rejected and the row keeps its NULL geometry, ready for the
                -- external-approximation backfill (step 15). A rattachement
                -- code absent from the chain (NULL first_start_date) keeps the
                -- deduction: only a proven anachronism rejects it.
                AND (
                    cfs.first_start_date IS NULL
                    OR cfs.first_start_date <= h.end_date
                )
        ),
        graph_deductions_same_table AS (
            SELECT
                r.source_uri AS uri,
                CASE
                    WHEN count(*) = 1 THEN any_value(g.geometry)
                    ELSE ST_Union_Agg(g.geometry)
                END AS geometry,
                CASE
                    WHEN count(*) > 1 THEN '{GEOMETRY_SOURCE_DEDUCED_UNION}'
                    WHEN any_value(g.insee_code) = any_value(h.insee_code)
                        THEN '{GEOMETRY_SOURCE_DEDUCED_SAME_CODE}'
                    ELSE '{GEOMETRY_SOURCE_DEDUCED}'
                END AS geometry_source,
                2 AS priority
            FROM reachable_same_table r
            JOIN cog_entity_geometries g ON g.uri = r.target_uri
            JOIN historical_rows h ON h.uri = r.source_uri
            WHERE g.geometry IS NOT NULL
            GROUP BY r.source_uri
        ),
        graph_deductions_all_edges AS (
            SELECT
                r.source_uri AS uri,
                CASE
                    WHEN count(*) = 1 THEN any_value(g.geometry)
                    ELSE ST_Union_Agg(g.geometry)
                END AS geometry,
                CASE
                    WHEN count(*) > 1 THEN '{GEOMETRY_SOURCE_DEDUCED_UNION}'
                    WHEN any_value(g.insee_code) = any_value(h.insee_code)
                        THEN '{GEOMETRY_SOURCE_DEDUCED_SAME_CODE}'
                    ELSE '{GEOMETRY_SOURCE_DEDUCED}'
                END AS geometry_source,
                3 AS priority
            FROM reachable_all_edges r
            JOIN cog_entity_geometries g ON g.uri = r.target_uri
            JOIN fallback_rows h ON h.uri = r.source_uri
            WHERE g.geometry IS NOT NULL
            GROUP BY r.source_uri
        )
        SELECT uri, geometry, geometry_source
        FROM (
            SELECT * FROM commune_layer_deductions
            UNION ALL
            SELECT * FROM graph_deductions_same_table
            UNION ALL
            SELECT * FROM graph_deductions_all_edges
        )
        QUALIFY row_number() OVER (
            PARTITION BY uri ORDER BY priority ASC
        ) = 1
        """
    )
    invalid = duckdb_connection.execute(
        """
        SELECT count(*)
        FROM historical_geometry_deductions
        WHERE NOT ST_IsValid(geometry)
        """
    ).fetchone()
    if invalid is not None and invalid[0] > 0:
        logger.warning(f"{invalid[0]} deduced historical geometries are not OGC-valid")


def write_historical_geometry_coverage_report(
    duckdb_connection: duckdb.DuckDBPyConnection,
    output_dir: Path,
    final_paths: dict[str, Path],
) -> None:
    """Write the geometry coverage report of the historical rows.

    For every historical row (``end_date IS NOT NULL``) of the six entity
    tables, the source of its contour is recorded — read from the
    ``geometry_source`` column of the exported files: ``deduced_same_code``
    (exact deduction: re-enrolment or renaming of the same entity),
    ``deduced`` or ``deduced_union`` (event graph deduction: merge chain or
    split), ``adminexpress_associee_ou_deleguee`` (Admin Express "communes
    associées ou déléguées" layer), or ``none`` (NULL column value, no
    contour could be deduced — typically the former foreign territories that
    disappeared with the independences). The report is written to
    ``<output_dir>/historical_geometry_coverage.csv`` and a summary is
    logged; a missing contour never fails the run.

    Args:
        duckdb_connection: Active DuckDB connection with the spatial
            extension loaded.
        output_dir: Directory of the step outputs (``09_processing``).
        final_paths: Registry key → path of the exported GeoParquet file of
            each entity table.
    """
    report_path = output_dir / "historical_geometry_coverage.csv"
    rows: list[dict[str, str]] = []
    totals: dict[str, int] = {}
    missing: list[str] = []
    for registry_key, parquet_path in final_paths.items():
        entity = registry_key.removeprefix("insee_")
        query_rows = duckdb_connection.execute(
            f"""
            SELECT insee_code, label, end_date, geometry_source
            FROM read_parquet('{parquet_path.resolve()!s}')
            WHERE end_date IS NOT NULL
            ORDER BY insee_code, start_date
            """
        ).fetchall()
        counts: dict[str, int] = {}
        for insee_code, label, end_date, geometry_source in query_rows:
            source = geometry_source if geometry_source is not None else "none"
            if source == "none":
                missing.append(f"{entity} {insee_code} ({label})")
            counts[source] = counts.get(source, 0) + 1
            rows.append(
                {
                    "entity": entity,
                    "insee_code": insee_code,
                    "label": label,
                    "end_date": end_date,
                    "geometry_source": source,
                }
            )
        for source, count in counts.items():
            totals[source] = totals.get(source, 0) + count
        logger.info(
            f"{entity}: {len(query_rows)} historical entities — "
            + ", ".join(f"{source} {count}" for source, count in sorted(counts.items()))
        )
    with open(report_path, mode="w", newline="", encoding="utf-8") as report_file:
        writer = csv.DictWriter(
            report_file,
            fieldnames=[
                "entity",
                "insee_code",
                "label",
                "end_date",
                "geometry_source",
            ],
        )
        writer.writeheader()
        writer.writerows(rows)
    if missing:
        preview = ", ".join(missing[:50])
        suffix = f" (+{len(missing) - 50} more)" if len(missing) > 50 else ""
        logger.warning(
            f"Historical entities still without geometry ({len(missing)}): "
            f"{preview}{suffix}"
        )
    logger.info(
        f"Coverage report written to {report_path}: {len(rows)} historical "
        f"entities — "
        + ", ".join(f"{source} {count}" for source, count in sorted(totals.items()))
    )


def merge_historical_geometries(
    duckdb_connection: duckdb.DuckDBPyConnection,
    current_stored_data: InfoCurrentStoredData,
    output_dir: Path,
) -> None:
    """Deduce the contours of the historical COG entities from the data the
    pipeline already holds — no external source is queried.

    Steps 07 and 08 only fill the contours of the currently valid rows (the
    ones with a NULL ``end_date``): every historical row (an entity that no
    longer exists — a merged commune, a split département, a dissolved
    district…) keeps a NULL geometry. This step fills them by deduction,
    from the two internal sources only:

    1. the **Admin Express "communes associées ou déléguées" layer** of step
       06 (communes only): the associated and delegated communes are
       generally the old communes — the layer carries the contour of the
       former commune itself, joined on its INSEE code. The join is guarded
       against INSEE code reuse: the deduction is rejected when the layer's
       rattachement commune first appears in the chain strictly after the end
       of the historical row (the layer would then describe a later entity
       reusing the code, e.g. 91222 Aïn-Boucif → Estouches);
    2. the **event graph** (the same directed graph of the geographic entity
       movements as steps 03–05, built here over the six step-output
       tables), by **transitive deduction**: a historical row inherits the
       contours of the rows it reaches through the graph (an entity only
       inherits from rows of its own entity table). A single reachable
       contour-carrying row gives its contour — ``deduced_same_code`` when
       it shares the INSEE code of the historical row (re-enrolment or
       renaming: the territory is unchanged), ``deduced`` otherwise (merge
       chain); several reachable rows (a split event, chains of different
       depths) give the union of their contours (``deduced_union``). The
       transitivity is essential: steps 07/08 only fill the currently valid
       rows, so the re-enrolment or renaming chain of a former entity ends
       on a valid row a few hops away — the direct successors carry no
       contour yet. The same transitive deduction then runs over the
       unrestricted graph as a fallback, but only for the rows that have no
       successor at all within their own entity table: the entity left its
       table at its end event, so it only survives in another table (the
       overseas status changes — a COM that becomes a department and back,
       a former commune that becomes a territory).

    Whatever the outcome, the step preserves every row of the six step-08
    outputs and maintains the ``geometry_source`` provenance column:
    ``adminexpress``/``osm`` on the rows filled by steps 07/08 (currently
    valid rows), ``deduced_same_code``, ``deduced``, ``deduced_union`` or
    ``adminexpress_associee_ou_deleguee`` on the historical rows deduced by
    this step, NULL when no contour could be deduced. The step also writes a
    coverage report (``<output_dir>/historical_geometry_coverage.csv``)
    derived from it: for every historical row, the source of its contour. A
    missing contour never fails the run.

    Args:
        duckdb_connection: Active DuckDB connection with the spatial
            extension loaded.
        current_stored_data: Registry of the currently stored datasets (the
            six step-08 outputs and the step-06 "communes associées ou
            déléguées" layer must be registered).
        output_dir: Directory where the enriched GeoParquet files are written
            (``09_processing``).
    """
    logger.info(
        "Deducing the contours of the historical entities (rows with a "
        "non-null end_date) from the current contours, the event graph and "
        "the Admin Express 'communes associées ou déléguées' layer"
    )
    output_dir.mkdir(parents=True, exist_ok=True)

    metadata_by_key = _get_step_output_metadata(
        current_stored_data=current_stored_data,
        registry_keys=HISTORICAL_GEOMETRY_REGISTRY_KEYS,
        step_number=8,
    )

    # Event graph over the six step-output tables (event columns only: the
    # geometry columns of the views are not needed for the traversal).
    graph = build_history_graph_of_geo_entities(
        duckdb_connection=duckdb_connection,
        current_stored_data=current_stored_data,
        tables=list(HISTORICAL_GEOMETRY_REGISTRY_KEYS),
        keep_columns=GRAPH_KEEP_COLUMNS,
    )
    logger.info(
        f"Event graph built over the six entity tables: {graph.vcount()} "
        f"vertices, {graph.ecount()} edges"
    )
    _build_movement_edges_table(
        duckdb_connection=duckdb_connection,
        graph=graph,
    )

    _deduce_historical_geometries(
        duckdb_connection=duckdb_connection,
        current_stored_data=current_stored_data,
    )

    # Export: every row is preserved, the deduced contours only fill the
    # NULL geometries of the historical rows.
    final_paths: dict[str, Path] = {}
    for registry_key, metadata in metadata_by_key.items():
        entity = registry_key.removeprefix("insee_")
        output_parquet_path = output_dir / metadata.path.name
        final_paths[registry_key] = output_parquet_path
        duckdb_connection.execute(
            f"""
            COPY (
                SELECT t.* REPLACE (
                    COALESCE(d.geometry, CAST(t.geometry AS GEOMETRY)) AS geometry,
                    CASE
                        WHEN t.geometry IS NULL AND d.geometry IS NOT NULL
                        THEN d.geometry_source
                        ELSE t.geometry_source
                    END AS geometry_source
                )
                FROM read_parquet('{metadata.path.resolve()!s}') t
                LEFT JOIN historical_geometry_deductions d
                    ON d.uri = t.uri
                ORDER BY t.insee_code, t.start_date
            )
            TO '{output_parquet_path.resolve()!s}'
            (FORMAT PARQUET)
            """
        )
        counts = duckdb_connection.execute(
            f"""
            SELECT
                count(*) FILTER (WHERE end_date IS NOT NULL),
                count(*) FILTER (
                    WHERE end_date IS NOT NULL AND geometry IS NOT NULL
                )
            FROM read_parquet('{output_parquet_path.resolve()!s}')
            """
        ).fetchone()
        if counts is None:
            raise RuntimeError(
                f"Failed to count the rows of the deduced {entity} table"
            )
        historical, with_geometry = counts
        logger.info(
            f"{entity}: written to {output_parquet_path}, {historical} "
            f"historical rows, {with_geometry} with a contour"
        )
        current_stored_data.replace_data(
            key=registry_key,
            value=GeoParquetFileMetadata(
                path=output_parquet_path,
                colnames=metadata.colnames,
            ),
        )

    write_historical_geometry_coverage_report(
        duckdb_connection=duckdb_connection,
        output_dir=output_dir,
        final_paths=final_paths,
    )
    logger.info(
        "Historical geometries merge done: the six entity tables of "
        f"{output_dir} carry the deduced contours of their historical rows"
    )
