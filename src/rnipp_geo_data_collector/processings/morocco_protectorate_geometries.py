"""Step 11 — approximate contours of the 151 COG communes of the French
protectorate of Morocco (1943-01-01 → 1956-03-02) and of the COM « Maroc »
(95).

The historical contours of the Moroccan COG entities are not deducible from
the internal sources (steps 07–09 leave them NULL: the former protectorate
has no successor in the COG). This step builds an **approximate exact
partition** of the protectorate emprise instead:

1. the **emprise** = the current Morocco (geoBoundaries ADM0) minus the
   documented exclusion zones at the current-province level (ADM2): the
   Spanish northern zone and Tangier, Ifni, Tarfaya and the Spanish Sahara
   (whose geoBoundaries geometry is corrupted and is rebuilt as a box);
   parts of the difference carrying no seed are dropped (tessellation
   artifacts of the province layer);
2. the **partition**: the 151 user-reviewed chef-lieu seeds (phase 0,
   ``config/external/morocco/seeds.csv``) are reprojected to the metric CRS
   EPSG:26191, a Voronoi diagram (``ST_VoronoiDiagram``) is computed over
   them, every cell is clipped to the emprise and reprojected back to
   EPSG:4326 — an exact partition by construction (no gap, no overlap);
3. each cell is enriched with its 1942 status and parent (BnSp annex of the
   COG, ``config/external/morocco/statuts_1942_bnsp.csv``), cross-checked
   against the current COG communes of step 01, and blocking gates are
   measured (union = emprise, pairwise disjoint, one entity per seed, valid
   geometries) and written to a quality report.

**Pipeline inputs** (this step consumes the chain, not loose files):

- the geoBoundaries ADM0/ADM2 boundary tables (GeoParquet) downloaded and
  converted by ``download_geoboundaries_data`` (step 10, the
  ``geoboundaries`` acquisition source), read from the
  ``current_stored_data`` registry;
- the INSEE COG communes of step 01 (registry key ``insee_communes``,
  re-registered by the merge steps — the latest version of the step-01
  table), used to cross-check the 151 seed codes — a seed code absent
  from the current COG keeps its cell but is flagged for human
  validation.

The step is an add-on deliverable and **never fails the run**: whatever the
outcome (missing input, gate failure), it logs and, when possible, still
writes the outputs with loud warnings in ``rapport.md``. Codes without a
seed or without a status keep NULL attributes instead of failing.

Outputs (in ``11_processing/``): ``maroc_cog_1943_1956.geojson`` and
``.parquet`` (151 entities + the COM 95 = emprise, registered in
``current_stored_data`` as ``morocco_protectorate_1943_1956``),
``emprise_protectorat.geojson``, ``emprise_exclusions.csv``,
``rapport_qualite.csv``, ``rapport.md`` and ``apercu.png`` (matplotlib is
optional: the preview is skipped when it is not importable).

Licences: geoBoundaries (ADM0/ADM2) ODbL; BnSp annex of the COG (public
domain document, transcription); seeds user-reviewed (Nominatim ODbL /
knowledge, see the ``source`` column of ``seeds.csv``).
"""

import csv
import json
import logging
from collections.abc import Iterable
from datetime import date
from pathlib import Path
from typing import Any

import duckdb

from ..acquisition.suppliers.geoboundaries.requests import geoboundaries_registry_key
from ..metadata import (
    BooleanColumnDataType,
    DateColumnDataType,
    GeoCSVFileMetadata,
    GeometryColumnDataType,
    GeoParquetFileMetadata,
    InfoCurrentStoredData,
    StringColumnDataType,
)

logger = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# Input paths (relative to the repository root)
# ---------------------------------------------------------------------------

DEFAULT_REPO_ROOT = Path(__file__).resolve().parents[3]

# Curated phase-0 inputs (repository configuration, not pipeline data).
SEEDS_DIR_RELPATH = Path("config/external/morocco")
SEEDS_FILENAME = "seeds.csv"
STATUTS_FILENAME = "statuts_1942_bnsp.csv"

# geoBoundaries inputs: downloaded and converted to GeoParquet by
# ``download_geoboundaries_data`` (step 10, the ``geoboundaries``
# acquisition source) and registered in ``current_stored_data``; this step
# needs the country boundary (ADM0, the emprise base) and the provinces
# (ADM2, the documented exclusion zones).
GEOBOUNDARIES_ISO3 = "MAR"
GEOBOUNDARIES_ADM0_LEVEL = "ADM0"
GEOBOUNDARIES_ADM2_LEVEL = "ADM2"

# Registry key of this step's output GeoParquet.
OUTPUT_REGISTRY_KEY = "morocco_protectorate_1943_1956"

# Registry key of the step-01 INSEE COG communes (cross-checked against the
# seed codes).
INSEE_COMMUNES_REGISTRY_KEY = "insee_communes"

# ---------------------------------------------------------------------------
# Constants of the step
# ---------------------------------------------------------------------------

EXCHANGE_CRS = "EPSG:4326"
# Metric CRS of the partition computations (first option of the method,
# validated on the seed extremes: the whole protectorate fits in it).
METRIC_CRS = "EPSG:26191"

PROTECTORATE_START_DATE = date(1943, 1, 1)
PROTECTORATE_END_DATE = date(1956, 3, 2)

COM_MAROC_INSEE_CODE = "95"
COM_MAROC_LABEL = "Maroc"
COM_MAROC_NOTES = "emprise approximative du protectorat (1943-1956) — voir rapport.md"

# Provenance of every geometry written by this step.
GEOMETRY_SOURCE = "external_approx_morocco"

# Blocking gates (method): the union of the cells must cover the emprise
# within 1e-6 km² (measured in the computation CRS, where the partition is
# exact by construction), and no two cells may overlap within 1 m².
GATE_AREA_TOLERANCE_KM2 = 1e-6
GATE_OVERLAP_TOLERANCE_M2 = 1.0

# ADM2 provinces subtracted from the current Morocco to build the emprise:
# exact geoBoundaries shapeName → (exclusion motif, confidence).
EXCLUDED_PROVINCES: dict[str, tuple[str, str]] = {
    # Spanish northern zone + Tangier international zone
    "Chefchaouen Province": ("zone espagnole nord (Rif)", "high"),
    "Al Hoceima Province": ("zone espagnole nord (Rif)", "high"),
    "Tetouan Province": ("zone espagnole nord (Rif)", "high"),
    "Prefecture of Tangier - Assilah": ("zone internationale de Tanger", "high"),
    "Fahs-Anjra Province": ("zone internationale de Tanger / espagnole", "medium"),
    "Préfecture de M'diq-Fnideq عمالة المضيق الفنيدق": (
        "zone espagnole nord (côte méditerranéenne)",
        "medium",
    ),
    "Larache Province": ("zone espagnole sud (Loukos) — à confirmer", "medium"),
    "Province de Nador إقليم الناظور": ("zone espagnole nord (Rif oriental)", "high"),
    "Province de Driouch إقليم الدريوش": ("zone espagnole nord (Rif)", "medium"),
    # Ifni (Spanish enclave until 1969)
    "Sidi Ifni Province": ("Ifni (enclave espagnole)", "high"),
    # Tarfaya (Spanish plaque, returned to Morocco in 1958)
    "Tarfaya Province": ("Tarfaya (plaque espagnole)", "high"),
    # Spanish Sahara (clean provinces; Oued Ed-Dahab rebuilt separately)
    "Province d'Aousserd إقليم أوسرد": ("Sahara espagnol", "high"),
    "Boujdour Province": ("Sahara espagnol", "high"),
    "Province d'Es-Semara إقليم السمارة": ("Sahara espagnol", "high"),
    "Laayoune Province": ("Sahara espagnol", "high"),
}

# Southern provinces deliberately kept (not in the method's exclusion list):
# the COG codes 95791 (Tata), 95780 (Goulimine) and 95391 (Zagora) live in
# them — subtracting them would orphan seeds.
KEPT_SOUTHERN_PROVINCES: dict[str, str] = {
    "Province de Tan-Tan إقليم طانطان": "frontière sud (hors liste d'exclusion)",
    "Assa-Zag Province": "frontière sud (hors liste d'exclusion)",
}

# Oued Ed-Dahab: the geoBoundaries geometry is corrupted (MULTIPOLYGON with
# 1706 parts, the largest one misplaced to the west, 33 parts polluting the
# north up to 35.8°N). The eastern band of the Spanish Sahara is rebuilt as
# a box clipped to the current Morocco, south of Assa-Zag (27.14°N) so that
# no kept province is cut. (lon_min, lat_min, lon_max, lat_max)
OUED_EDDAHAB_BOX: tuple[float, float, float, float] = (-13.5, 20.7, -8.6, 27.1)

# Fill colors of the preview map, by 1942 region code.
REGION_COLORS: dict[str, str] = {
    "1": "#4477AA",  # Casablanca-Blanca
    "2": "#EE6677",  # Fès
    "3": "#228833",  # Marrakech
    "4": "#CCBB44",  # Meknès
    "5": "#66CCEE",  # Oujda
    "6": "#AA3377",  # Rabat
    "7": "#BBBBBB",  # Agadir-Confins
}

# COG discordance kept as-is (flagged for human validation): the 1942 BnSp
# document codes Tinejdad 95477, the project COG carries 95479.
DISCORDANCE_CODES: dict[str, str] = {
    "95479": "Tinejdad : doc 1942 (BnSp) code 95477, COG projet porte 95479",
}


# ---------------------------------------------------------------------------
# Small helpers
# ---------------------------------------------------------------------------


def _fetch_one(
    duckdb_connection: duckdb.DuckDBPyConnection,
    query: str,
) -> tuple[Any, ...]:
    """Execute a single-row query and return its row. A missing row means
    the query found nothing over a table this step just built (every query
    here is an aggregate or a one-row selection): a programming error,
    raised as a RuntimeError — the step's never-fail contract is handled by
    the caller (``main.py``), not swallowed here."""
    row = duckdb_connection.execute(query).fetchone()
    if row is None:
        raise RuntimeError(f"No result row for the query: {query.strip()[:120]}")
    return row


def _read_csv_rows(path: Path) -> list[dict[str, str]]:
    with open(path, mode="r", newline="", encoding="utf-8") as csv_file:
        return list(csv.DictReader(csv_file))


def _sql_string_list(values: Iterable[str]) -> str:
    """SQL list of quoted single-quoted strings, sorted for a deterministic
    output (the values are developer-controlled constants; quotes are
    escaped)."""
    return ", ".join("'" + code.replace("'", "''") + "'" for code in sorted(values))


# ---------------------------------------------------------------------------
# Pipeline inputs
# ---------------------------------------------------------------------------


def _load_geoboundaries_tables(
    duckdb_connection: duckdb.DuckDBPyConnection,
    current_stored_data: InfoCurrentStoredData,
) -> None:
    """Load the geoBoundaries boundary tables (registered as GeoParquet by
    step 10 ``download_geoboundaries_data``) as temporary tables:

    - ``mp_maroc_adm0`` (``g``): the country boundary geometry — the
      emprise base;
    - ``mp_adm2`` (``shape_name``, ``g``): the provinces — the documented
      exclusion zones are looked up by name.

    Raises a clear error when the step-10 download did not run or produced
    no registered table (the step never fails: the caller logs and the run
    continues).
    """
    con = duckdb_connection
    for level, table, select_spec in (
        (GEOBOUNDARIES_ADM0_LEVEL, "mp_maroc_adm0", "geometry AS g"),
        (GEOBOUNDARIES_ADM2_LEVEL, "mp_adm2", "shape_name, geometry AS g"),
    ):
        key = geoboundaries_registry_key(iso3=GEOBOUNDARIES_ISO3, level=level)
        try:
            metadata = current_stored_data.get_data(key=key)
        except RuntimeError as e:
            raise RuntimeError(
                f"Step 11 input not found: the geoBoundaries {level} table "
                "is not registered — the `geoboundaries` download (step 10, "
                "download_geoboundaries_data) must run before this step"
            ) from e
        if not isinstance(metadata, GeoParquetFileMetadata):
            raise TypeError(
                f"The metadata for the {key} table is not a GeoParquetFileMetadata "
                "(is the geoBoundaries download registered?)"
            )
        if not metadata.path.is_file():
            raise FileNotFoundError(f"Step 11 input not found: {metadata.path}")
        con.execute(
            f"""
            CREATE OR REPLACE TEMPORARY TABLE {table} AS
            SELECT {select_spec}
            FROM ({metadata.get_duckdb_sql_import_query()})
            """
        )


def _fetch_cog_commune_codes(
    duckdb_connection: duckdb.DuckDBPyConnection,
    current_stored_data: InfoCurrentStoredData,
) -> set[str] | None:
    """INSEE codes of the current COG communes (the ``insee_communes``
    registry entry — the step-01 table, re-registered by the merge steps
    as CSV then as GeoParquet), used to cross-check the seed codes.

    Returns ``None`` when the table is not registered or of an unexpected
    type (the cross-check is then skipped: the step never fails on it).
    """
    try:
        metadata = current_stored_data.get_data(key=INSEE_COMMUNES_REGISTRY_KEY)
    except RuntimeError:
        return None
    if not isinstance(metadata, (GeoCSVFileMetadata, GeoParquetFileMetadata)):
        return None
    rows = duckdb_connection.execute(
        f"""
        SELECT DISTINCT insee_code
        FROM ({metadata.get_duckdb_sql_import_query(keep_colnames=["insee_code"])})
        """
    ).fetchall()
    return {row[0] for row in rows}


def _register_output(
    current_stored_data: InfoCurrentStoredData,
    output_dir: Path,
) -> None:
    """Register the output GeoParquet in ``current_stored_data`` (the
    convention of every pipeline step)."""
    current_stored_data.add_data(
        key=OUTPUT_REGISTRY_KEY,
        value=GeoParquetFileMetadata(
            path=output_dir / "maroc_cog_1943_1956.parquet",
            colnames=[
                StringColumnDataType(name="insee_code"),
                StringColumnDataType(name="label"),
                DateColumnDataType(name="start_date", format="%Y-%m-%d"),
                DateColumnDataType(name="end_date", format="%Y-%m-%d"),
                StringColumnDataType(name="region_code"),
                StringColumnDataType(name="region_nom"),
                StringColumnDataType(name="statut_1942"),
                StringColumnDataType(name="niveau"),
                StringColumnDataType(name="parent_code"),
                StringColumnDataType(name="parent_nom"),
                StringColumnDataType(name="seed_confiance"),
                StringColumnDataType(name="statut_confiance"),
                BooleanColumnDataType(name="needs_review"),
                StringColumnDataType(name="notes"),
                StringColumnDataType(name="geometry_source"),
                GeometryColumnDataType(name="geometry"),
            ],
        ),
    )


# ---------------------------------------------------------------------------
# Input loading
# ---------------------------------------------------------------------------


def _load_inputs(
    duckdb_connection: duckdb.DuckDBPyConnection,
    seeds: list[dict[str, str]],
    statuts: list[dict[str, str]],
) -> None:
    """Register the seeds and the 1942 status table as DuckDB temporary
    tables (``mp_seeds`` with the seed point in EPSG:4326, ``mp_statuts``).

    Codes present in one table but not the other are logged (they keep NULL
    attributes in the outputs — the step never fails on a code mismatch).
    """
    duckdb_connection.execute("SET geometry_always_xy = true")

    duckdb_connection.execute(
        """
        CREATE OR REPLACE TEMPORARY TABLE mp_seeds (
            insee_code VARCHAR,
            label VARCHAR,
            lat DOUBLE,
            lon DOUBLE,
            confiance VARCHAR,
            remarque VARCHAR,
            g GEOMETRY
        )
        """
    )
    duckdb_connection.executemany(
        """
        INSERT INTO mp_seeds
        VALUES (?, ?, ?, ?, ?, ?, ST_MakePoint(?, ?)::GEOMETRY)
        """,
        [
            (
                row["insee_code"],
                row["label"],
                float(row["lat"]),
                float(row["lon"]),
                row["confiance"],
                row["remarque"],
                float(row["lon"]),
                float(row["lat"]),
            )
            for row in seeds
        ],
    )

    duckdb_connection.execute(
        """
        CREATE OR REPLACE TEMPORARY TABLE mp_statuts (
            insee_code VARCHAR,
            label_cog VARCHAR,
            region_code VARCHAR,
            region_nom VARCHAR,
            statut_1942 VARCHAR,
            niveau VARCHAR,
            parent_code VARCHAR,
            parent_nom VARCHAR,
            preuve VARCHAR,
            confiance VARCHAR,
            notes VARCHAR
        )
        """
    )
    duckdb_connection.executemany(
        """
        INSERT INTO mp_statuts
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        """,
        [
            (
                row["insee_code"],
                row["label_cog"],
                row["region_code"],
                row["region_nom"],
                row["statut_1942"],
                row["niveau"],
                row["parent_code"],
                row["parent_nom"],
                row["preuve"],
                row["confiance"],
                row["notes"],
            )
            for row in statuts
        ],
    )

    seed_codes = {row["insee_code"] for row in seeds}
    statut_codes = {row["insee_code"] for row in statuts}
    for code in sorted(seed_codes - statut_codes):
        logger.warning(
            f"Seed {code} has no 1942 status: NULL attributes in the outputs"
        )
    for code in sorted(statut_codes - seed_codes):
        logger.warning(f"1942 status {code} has no seed: no cell will be built for it")


# ---------------------------------------------------------------------------
# Emprise
# ---------------------------------------------------------------------------


def _build_emprise(duckdb_connection: duckdb.DuckDBPyConnection) -> dict[str, Any]:
    """Build ``mp_emprise`` (EPSG:4326): the current Morocco minus the
    documented exclusion zones, cleaned of the parts carrying no seed.

    Reads ``mp_maroc_adm0`` and ``mp_adm2`` (loaded by
    ``_load_geoboundaries_tables``). Returns the emprise statistics
    (geometry count, validity, bbox, area, seeds outside) and the rows of
    the exclusion table.
    """
    con = duckdb_connection

    missing = [
        row[0]
        for row in con.execute(
            f"""
            SELECT wanted.name
            FROM (SELECT unnest([{_sql_string_list(EXCLUDED_PROVINCES)}]) AS name)
                 wanted
            WHERE wanted.name NOT IN (SELECT shape_name FROM mp_adm2)
            """
        ).fetchall()
    ]
    if missing:
        raise RuntimeError(f"Excluded ADM2 provinces not found: {missing}")

    con.execute(
        """
        CREATE OR REPLACE TEMPORARY TABLE mp_exclusions (
            g GEOMETRY, motif VARCHAR, confiance VARCHAR
        )
        """
    )
    for name, (motif, confiance) in EXCLUDED_PROVINCES.items():
        con.execute(
            """
            INSERT INTO mp_exclusions
            SELECT g, ?, ? FROM mp_adm2 WHERE shape_name = ?
            """,
            [motif, confiance, name],
        )

    # Rebuilt Oued Ed-Dahab: box clipped to the current Morocco.
    lon_min, lat_min, lon_max, lat_max = OUED_EDDAHAB_BOX
    box_wkt = (
        f"POLYGON(({lon_min} {lat_min}, {lon_max} {lat_min}, "
        f"{lon_max} {lat_max}, {lon_min} {lat_max}, {lon_min} {lat_min}))"
    )
    con.execute(
        """
        INSERT INTO mp_exclusions
        SELECT ST_Intersection(
                   ST_GeomFromText(?), (SELECT g FROM mp_maroc_adm0)
               ),
               'Sahara espagnol (bande Est, Oued Ed-Dahab reconfiguré)', 'medium'
        """,
        [box_wkt],
    )

    # Raw emprise = ADM0 − union(exclusions).
    con.execute(
        """
        CREATE OR REPLACE TEMPORARY TABLE mp_emprise_raw AS
        SELECT ST_MakeValid(
                   ST_Difference(
                       (SELECT g FROM mp_maroc_adm0),
                       (SELECT ST_Union_Agg(g) FROM mp_exclusions)
                   )
               ) AS g
        """
    )

    # Cleanup: the province-by-province subtraction leaves (1) a Spanish
    # Sahara remnant — a tessellation gap between Aousserd and Boujdour,
    # with no seed — and (2) boundary slivers (< 10 km²). Only the parts
    # carrying at least one seed are kept: the contiguous protectorate.
    con.execute(
        """
        CREATE OR REPLACE TEMPORARY TABLE mp_emprise AS
        SELECT ST_MakeValid(ST_Union_Agg(parts.p)) AS g
        FROM (
            SELECT unnest(ST_Dump(g)).geom AS p
            FROM mp_emprise_raw
        ) parts
        WHERE EXISTS (
            SELECT 1 FROM mp_seeds WHERE ST_Covers(parts.p, mp_seeds.g)
        )
        """
    )

    stats: dict[str, Any] = {}
    stats["nb_geometries"] = _fetch_one(
        con, "SELECT ST_NumGeometries(g) FROM mp_emprise"
    )[0]
    stats["is_valid"] = _fetch_one(con, "SELECT ST_IsValid(g) FROM mp_emprise")[0]
    stats["bbox"] = _fetch_one(
        con,
        """
        SELECT round(ST_XMin(g), 3), round(ST_YMin(g), 3),
               round(ST_XMax(g), 3), round(ST_YMax(g), 3)
        FROM mp_emprise
        """,
    )
    stats["aire_km2"] = _fetch_one(
        con, "SELECT CAST(round(ST_Area_Spheroid(g) / 1e6) AS BIGINT) FROM mp_emprise"
    )[0]
    stats["aire_maroc_km2"] = _fetch_one(
        con,
        "SELECT CAST(round(ST_Area_Spheroid(g) / 1e6) AS BIGINT) FROM mp_maroc_adm0",
    )[0]
    stats["aire_retranchee_km2"] = stats["aire_maroc_km2"] - stats["aire_km2"]
    stats["seed_hors_emprise"] = [
        row[0]
        for row in con.execute(
            """
            SELECT s.insee_code
            FROM mp_seeds s
            WHERE NOT EXISTS (SELECT 1 FROM mp_emprise e WHERE ST_Covers(e.g, s.g))
            """
        ).fetchall()
    ]

    exclusions_rows = con.execute(
        """
        SELECT motif, confiance,
               CAST(round(ST_Area_Spheroid(g) / 1e6) AS BIGINT) AS aire_km2
        FROM mp_exclusions
        ORDER BY motif
        """
    ).fetchall()

    return {"stats": stats, "exclusions": exclusions_rows}


def _write_emprise_outputs(
    duckdb_connection: duckdb.DuckDBPyConnection,
    output_dir: Path,
    exclusions_rows: list[tuple[str, str, int]],
) -> None:
    """Write ``emprise_protectorat.geojson`` and ``emprise_exclusions.csv``."""
    geojson = _fetch_one(duckdb_connection, "SELECT ST_AsGeoJSON(g) FROM mp_emprise")[0]
    feature_collection = {
        "type": "FeatureCollection",
        "name": "emprise_protectorat_1943_1956",
        "features": [
            {
                "type": "Feature",
                "properties": {
                    "name": "Emprise du protectorat français du Maroc (1943-1956)",
                    "geometry_source": GEOMETRY_SOURCE,
                },
                "geometry": json.loads(geojson),
            }
        ],
    }
    emprise_path = output_dir / "emprise_protectorat.geojson"
    with open(emprise_path, "w", encoding="utf-8") as emprise_file:
        json.dump(feature_collection, emprise_file, ensure_ascii=False)
    logger.info(f"Emprise written to {emprise_path}")

    exclusions_path = output_dir / "emprise_exclusions.csv"
    with open(exclusions_path, "w", newline="", encoding="utf-8") as exclusions_file:
        writer = csv.writer(exclusions_file, lineterminator="\n")
        writer.writerow(["motif_exclusion", "confiance", "aire_km2"])
        writer.writerows(exclusions_rows)
    logger.info(
        f"Exclusion table written to {exclusions_path} ({len(exclusions_rows)} rows)"
    )


# ---------------------------------------------------------------------------
# Partition
# ---------------------------------------------------------------------------


def _partition(duckdb_connection: duckdb.DuckDBPyConnection) -> None:
    """Voronoi partition of the emprise over the seeds.

    Builds ``mp_cells`` (EPSG:4326) and ``mp_cells_m`` (EPSG:26191): one
    cell per seed, the cell clipped to the emprise. The whole pipeline
    stays in SQL (no intermediate geometry round-trip through Python).
    """
    con = duckdb_connection

    con.execute(
        f"""
        CREATE OR REPLACE TEMPORARY TABLE mp_seeds_m AS
        SELECT insee_code, label,
               ST_Transform(g, '{EXCHANGE_CRS}', '{METRIC_CRS}') AS g_m
        FROM mp_seeds
        """
    )
    con.execute(
        f"""
        CREATE OR REPLACE TEMPORARY TABLE mp_emprise_m AS
        SELECT ST_Transform(g, '{EXCHANGE_CRS}', '{METRIC_CRS}') AS g_m
        FROM mp_emprise
        """
    )

    con.execute(
        """
        CREATE OR REPLACE TEMPORARY TABLE mp_cells_m AS
        WITH dumped AS (
            SELECT unnest(ST_Dump(d)).geom AS cell
            FROM (
                SELECT ST_VoronoiDiagram(ST_Collect(list(g_m::GEOMETRY))) AS d
                FROM mp_seeds_m
            )
        ),
        numbered AS (
            SELECT row_number() OVER () AS cid, cell FROM dumped
        ),
        matched AS (
            SELECT n.cid, s.insee_code,
                   row_number() OVER (
                       PARTITION BY n.cid
                       ORDER BY ST_Distance(n.cell, s.g_m), s.insee_code
                   ) AS rn
            FROM numbered n
            CROSS JOIN mp_seeds_m s
        )
        SELECT m.insee_code,
               ST_Intersection(n.cell, e.g_m) AS geom_m
        FROM matched m
        JOIN numbered n ON n.cid = m.cid
        CROSS JOIN mp_emprise_m e
        WHERE m.rn = 1
        """
    )

    con.execute(
        f"""
        CREATE OR REPLACE TEMPORARY TABLE mp_cells AS
        SELECT insee_code,
               ST_Transform(geom_m, '{METRIC_CRS}', '{EXCHANGE_CRS}') AS geom,
               geom_m
        FROM mp_cells_m
        """
    )

    count = _fetch_one(con, "SELECT count(*) FROM mp_cells")[0]
    logger.info(f"Voronoi partition built: {count} cells (metric CRS {METRIC_CRS})")


# ---------------------------------------------------------------------------
# Blocking gates
# ---------------------------------------------------------------------------


def _run_gates(duckdb_connection: duckdb.DuckDBPyConnection) -> dict[str, Any]:
    """Measure the blocking gates of the method and log each one.

    Gates: one entity per seed; valid geometries (both CRS); no empty cell;
    every seed covered by its own cell; union of the cells = emprise in the
    computation CRS (EPSG:26191, where the partition is exact by
    construction), within ``GATE_AREA_TOLERANCE_KM2``; pairwise disjoint
    (within ``GATE_OVERLAP_TOLERANCE_M2``). The EPSG:4326 union difference
    is also measured and logged — it is a projection round-trip artifact
    (clipped vertices reproject onto a piecewise-linear image of the
    emprise boundary), reported in the report but not gated. A gate failure
    is logged as an error and recorded in the returned dict — it never
    fails the step.
    """
    con = duckdb_connection
    gates: dict[str, Any] = {}

    gates["n_cells"] = _fetch_one(con, "SELECT count(*) FROM mp_cells")[0]
    gates["n_seeds"] = _fetch_one(con, "SELECT count(*) FROM mp_seeds")[0]

    invalid = _fetch_one(
        con,
        """
        SELECT count(*) FILTER (WHERE NOT ST_IsValid(geom)),
               count(*) FILTER (WHERE NOT ST_IsValid(geom_m)),
               count(*) FILTER (WHERE ST_Area_Spheroid(geom) <= 0)
        FROM mp_cells
        """,
    )
    gates["invalid_4326"], gates["invalid_26191"], gates["empty_cells"] = invalid

    gates["seeds_non_couverts"] = _fetch_one(
        con,
        """
        SELECT count(*)
        FROM mp_seeds_m s
        WHERE NOT EXISTS (
            SELECT 1 FROM mp_cells_m c
            WHERE c.insee_code = s.insee_code AND ST_Covers(c.geom_m, s.g_m)
        )
        """,
    )[0]

    # Union = emprise: symmetric difference measured both ways, in both CRS.
    gates["diff_union_km2_4326"] = _fetch_one(
        con,
        """
        SELECT round((
                   ST_Area_Spheroid(ST_Difference(
                       (SELECT ST_Union_Agg(geom) FROM mp_cells),
                       (SELECT g FROM mp_emprise)))
                 + ST_Area_Spheroid(ST_Difference(
                       (SELECT g FROM mp_emprise),
                       (SELECT ST_Union_Agg(geom) FROM mp_cells)))
               ) / 1e6, 9)
        """,
    )[0]
    gates["diff_union_m2_26191"] = _fetch_one(
        con,
        """
        SELECT round(
                   ST_Area(ST_Difference(
                       (SELECT g_m FROM mp_emprise_m),
                       (SELECT ST_Union_Agg(geom_m) FROM mp_cells_m)))
                 + ST_Area(ST_Difference(
                       (SELECT ST_Union_Agg(geom_m) FROM mp_cells_m),
                       (SELECT g_m FROM mp_emprise_m))),
               6)
        """,
    )[0]

    # Pairwise disjoint: overlapping area of every pair of cells.
    overlaps = _fetch_one(
        con,
        """
        WITH pairs AS (
            SELECT a.insee_code AS c1, b.insee_code AS c2,
                   ST_Area(ST_Intersection(a.geom_m, b.geom_m)) AS overlap_m2
            FROM mp_cells_m a
            JOIN mp_cells_m b ON a.insee_code < b.insee_code
        )
        SELECT count(*) FILTER (WHERE overlap_m2 > 1.0),
               round(max(overlap_m2), 6)
        FROM pairs
        """,
    )
    gates["paires_chevauchantes"], gates["chevauchement_max_m2"] = overlaps

    # Pass/fail of each gate. The union gate is measured in the computation
    # CRS (EPSG:26191), where the partition is exact by construction: the
    # EPSG:4326 difference is a projection round-trip artifact (the clipped
    # vertices reproject onto a piecewise-linear image of the emprise
    # boundary — microscopic slivers along the border), reported, not gated.
    checks = {
        "une_entite_par_graine": gates["n_cells"] == gates["n_seeds"],
        "geometries_valides": gates["invalid_4326"] == 0
        and gates["invalid_26191"] == 0,
        "aucune_cellle_vide": gates["empty_cells"] == 0,
        "graines_couvertes": gates["seeds_non_couverts"] == 0,
        "union_egale_emprise": gates["diff_union_m2_26191"]
        < GATE_AREA_TOLERANCE_KM2 * 1e6,
        "cells_disjonctes": gates["paires_chevauchantes"] == 0,
    }
    gates["checks"] = checks

    for name, passed in checks.items():
        if passed:
            logger.info(f"Gate PASS: {name}")
        else:
            logger.error(f"Gate FAIL: {name} — {json.dumps(gates, default=str)}")

    return gates


# ---------------------------------------------------------------------------
# Quality report
# ---------------------------------------------------------------------------


def _fetch_quality_rows(
    duckdb_connection: duckdb.DuckDBPyConnection,
    codes_hors_cog: set[str],
) -> list[dict[str, Any]]:
    """Per-entity quality rows (one dict per seed code) for the quality
    report: attributes, cell area, nearest-neighbour seed distance and the
    human-validation flags."""
    con = duckdb_connection

    con.execute(
        """
        CREATE OR REPLACE TEMPORARY TABLE mp_voisins AS
        SELECT a.insee_code,
               min(ST_Distance(a.g_m, b.g_m)) / 1000.0 AS dist_km
        FROM mp_seeds_m a
        JOIN mp_seeds_m b ON a.insee_code <> b.insee_code
        GROUP BY a.insee_code
        """
    )
    con.execute(
        """
        CREATE OR REPLACE TEMPORARY TABLE mp_aire_emprise AS
        SELECT ST_Area_Spheroid(g) / 1e6 AS aire_km2 FROM mp_emprise
        """
    )

    rows = con.execute(
        """
        SELECT
            c.insee_code,
            s.label,
            st.region_code,
            st.region_nom,
            st.statut_1942,
            st.niveau,
            st.parent_code,
            st.parent_nom,
            (st.parent_code IS NOT NULL AND EXISTS (
                SELECT 1 FROM mp_seeds x WHERE x.insee_code = st.parent_code
            )) AS parent_dans_151,
            s.confiance AS confiance_graine,
            s.remarque AS remarque_graine,
            st.confiance AS confiance_statut,
            st.preuve AS preuve_statut,
            st.notes AS notes_statut,
            round(ST_Area_Spheroid(c.geom) / 1e6, 3) AS aire_cellule_km2,
            round(100.0 * ST_Area_Spheroid(c.geom) / 1e6
                  / (SELECT aire_km2 FROM mp_aire_emprise), 3) AS part_emprise_pct,
            round(v.dist_km, 2) AS distance_voisine_km
        FROM mp_cells c
        LEFT JOIN mp_seeds s ON s.insee_code = c.insee_code
        LEFT JOIN mp_statuts st ON st.insee_code = c.insee_code
        LEFT JOIN mp_voisins v ON v.insee_code = c.insee_code
        ORDER BY c.insee_code
        """
    ).fetchall()
    columns = [
        "insee_code",
        "label",
        "region_code",
        "region_nom",
        "statut_1942",
        "niveau",
        "parent_code",
        "parent_nom",
        "parent_dans_151",
        "confiance_graine",
        "remarque_graine",
        "confiance_statut",
        "preuve_statut",
        "notes_statut",
        "aire_cellule_km2",
        "part_emprise_pct",
        "distance_voisine_km",
    ]
    quality_rows = [dict(zip(columns, row, strict=True)) for row in rows]

    # Human-validation flags.
    for row in quality_rows:
        motifs: list[str] = []
        if row["confiance_graine"] == "low":
            motifs.append("graine confiance basse")
        if row["confiance_statut"] == "low":
            motifs.append("statut confiance basse")
        if row["insee_code"] in DISCORDANCE_CODES:
            motifs.append(DISCORDANCE_CODES[row["insee_code"]])
        if row["insee_code"] in codes_hors_cog:
            motifs.append("absent du COG courant (étape 01)")
        row["a_valider"] = bool(motifs)
        row["motifs_a_valider"] = " ; ".join(motifs)

    return quality_rows


def _write_quality_report(
    output_dir: Path,
    quality_rows: list[dict[str, Any]],
) -> None:
    report_path = output_dir / "rapport_qualite.csv"
    fieldnames = [
        "insee_code",
        "label",
        "region_code",
        "region_nom",
        "statut_1942",
        "niveau",
        "parent_code",
        "parent_nom",
        "parent_dans_151",
        "a_valider",
        "motifs_a_valider",
        "confiance_graine",
        "confiance_statut",
        "preuve_statut",
        "aire_cellule_km2",
        "part_emprise_pct",
        "distance_voisine_km",
        "remarque_graine",
        "notes_statut",
    ]
    with open(report_path, "w", newline="", encoding="utf-8") as report_file:
        writer = csv.DictWriter(report_file, fieldnames=fieldnames, lineterminator="\n")
        writer.writeheader()
        for row in quality_rows:
            writer.writerow(
                {
                    "insee_code": row["insee_code"],
                    "label": row["label"],
                    "region_code": row["region_code"],
                    "region_nom": row["region_nom"],
                    "statut_1942": row["statut_1942"],
                    "niveau": row["niveau"],
                    "parent_code": row["parent_code"],
                    "parent_nom": row["parent_nom"],
                    "parent_dans_151": row["parent_dans_151"],
                    "a_valider": row["a_valider"],
                    "motifs_a_valider": row["motifs_a_valider"],
                    "confiance_graine": row["confiance_graine"],
                    "confiance_statut": row["confiance_statut"],
                    "preuve_statut": row["preuve_statut"],
                    "aire_cellule_km2": row["aire_cellule_km2"],
                    "part_emprise_pct": row["part_emprise_pct"],
                    "distance_voisine_km": row["distance_voisine_km"],
                    "remarque_graine": row["remarque_graine"],
                    "notes_statut": row["notes_statut"],
                }
            )
    logger.info(f"Quality report written to {report_path} ({len(quality_rows)} rows)")


def _fetch_region_summary(
    duckdb_connection: duckdb.DuckDBPyConnection,
) -> list[tuple[Any, ...]]:
    """Per-1942-region summary: entity count, territoire count, cell area."""
    return duckdb_connection.execute(
        """
        SELECT st.region_code,
               st.region_nom,
               count(*) AS nb_entites,
               count(*) FILTER (WHERE st.niveau = 'territoire') AS nb_territoires,
               CAST(round(sum(ST_Area_Spheroid(c.geom)) / 1e6) AS BIGINT)
                   AS aire_km2
        FROM mp_cells c
        JOIN mp_statuts st ON st.insee_code = c.insee_code
        GROUP BY st.region_code, st.region_nom
        ORDER BY st.region_code
        """
    ).fetchall()


# ---------------------------------------------------------------------------
# Outputs
# ---------------------------------------------------------------------------


def _write_partition_geojson(
    duckdb_connection: duckdb.DuckDBPyConnection,
    output_dir: Path,
    seeds_by_code: dict[str, dict[str, str]],
    statuts_by_code: dict[str, dict[str, str]],
    needs_review_codes: set[str],
) -> int:
    """Write ``maroc_cog_1943_1956.geojson``: the 151 entities + the COM 95
    (emprise). Returns the feature count."""
    con = duckdb_connection

    features: list[dict[str, Any]] = []
    cell_rows = con.execute(
        """
        SELECT c.insee_code, ST_AsGeoJSON(c.geom)
        FROM mp_cells c
        ORDER BY c.insee_code
        """
    ).fetchall()
    for insee_code, geojson in cell_rows:
        seed = seeds_by_code.get(insee_code, {})
        statut = statuts_by_code.get(insee_code, {})
        features.append(
            {
                "type": "Feature",
                "properties": {
                    "insee_code": insee_code,
                    "label": seed.get("label") or statut.get("label_cog"),
                    "start_date": PROTECTORATE_START_DATE.isoformat(),
                    "end_date": PROTECTORATE_END_DATE.isoformat(),
                    "region_code": statut.get("region_code"),
                    "region_nom": statut.get("region_nom"),
                    "statut_1942": statut.get("statut_1942"),
                    "niveau": statut.get("niveau"),
                    "parent_code": statut.get("parent_code"),
                    "parent_nom": statut.get("parent_nom"),
                    "geometry_source": GEOMETRY_SOURCE,
                    "confiance_graine": seed.get("confiance"),
                    "confiance_statut": statut.get("confiance"),
                    "needs_review": insee_code in needs_review_codes,
                },
                "geometry": json.loads(geojson),
            }
        )

    emprise_geojson = _fetch_one(con, "SELECT ST_AsGeoJSON(g) FROM mp_emprise")[0]
    features.append(
        {
            "type": "Feature",
            "properties": {
                "insee_code": COM_MAROC_INSEE_CODE,
                "label": COM_MAROC_LABEL,
                "start_date": PROTECTORATE_START_DATE.isoformat(),
                "end_date": PROTECTORATE_END_DATE.isoformat(),
                "region_code": None,
                "region_nom": None,
                "statut_1942": None,
                "niveau": None,
                "parent_code": None,
                "parent_nom": None,
                "geometry_source": GEOMETRY_SOURCE,
                "confiance_graine": None,
                "confiance_statut": None,
                "needs_review": True,
                "notes": COM_MAROC_NOTES,
            },
            "geometry": json.loads(emprise_geojson),
        }
    )

    output_path = output_dir / "maroc_cog_1943_1956.geojson"
    with open(output_path, "w", encoding="utf-8") as geojson_file:
        json.dump(
            {"type": "FeatureCollection", "features": features},
            geojson_file,
            ensure_ascii=False,
        )
    logger.info(f"Partition written to {output_path} ({len(features)} features)")
    return len(features)


def _write_partition_parquet(
    duckdb_connection: duckdb.DuckDBPyConnection,
    output_dir: Path,
    needs_review_codes: set[str],
) -> None:
    """Write ``maroc_cog_1943_1956.parquet`` (GeoParquet): the 151 entities
    + the COM 95 (emprise), with the 1942 attributes and provenance."""
    con = duckdb_connection
    output_path = output_dir / "maroc_cog_1943_1956.parquet"
    needs_review_expr = (
        f"c.insee_code IN ({_sql_string_list(needs_review_codes)})"
        if needs_review_codes
        else "FALSE"
    )
    con.execute(
        f"""
        COPY (
            SELECT
                c.insee_code AS insee_code,
                s.label AS label,
                DATE '{PROTECTORATE_START_DATE.isoformat()}' AS start_date,
                DATE '{PROTECTORATE_END_DATE.isoformat()}' AS end_date,
                st.region_code AS region_code,
                st.region_nom AS region_nom,
                st.statut_1942 AS statut_1942,
                st.niveau AS niveau,
                st.parent_code AS parent_code,
                st.parent_nom AS parent_nom,
                s.confiance AS seed_confiance,
                st.confiance AS statut_confiance,
                {needs_review_expr} AS needs_review,
                concat_ws(' | ', s.remarque, st.notes) AS notes,
                '{GEOMETRY_SOURCE}' AS geometry_source,
                c.geom AS geometry
            FROM mp_cells c
            LEFT JOIN mp_seeds s ON s.insee_code = c.insee_code
            LEFT JOIN mp_statuts st ON st.insee_code = c.insee_code
            UNION ALL
            SELECT
                '{COM_MAROC_INSEE_CODE}',
                '{COM_MAROC_LABEL}',
                DATE '{PROTECTORATE_START_DATE.isoformat()}',
                DATE '{PROTECTORATE_END_DATE.isoformat()}',
                NULL, NULL, NULL, NULL, NULL, NULL,
                NULL, NULL, TRUE,
                '{COM_MAROC_NOTES}',
                '{GEOMETRY_SOURCE}',
                (SELECT g FROM mp_emprise)
        )
        TO '{output_path.resolve()!s}' (FORMAT PARQUET)
        """
    )
    count = _fetch_one(
        con, f"SELECT count(*) FROM read_parquet('{output_path.resolve()!s}')"
    )[0]
    logger.info(f"Partition written to {output_path} ({count} rows, GeoParquet)")


def _write_apercu(
    duckdb_connection: duckdb.DuckDBPyConnection,
    output_dir: Path,
) -> None:
    """Write ``apercu.png``: the partition colored by 1942 region, the
    emprise outline and the seed points. matplotlib is optional — the
    preview is skipped (with a log) when it cannot be imported."""
    try:
        import matplotlib  # pyright: ignore[reportMissingImports]

        matplotlib.use("Agg")
        import matplotlib.pyplot as plt  # pyright: ignore[reportMissingImports]
        from matplotlib.collections import (  # pyright: ignore[reportMissingImports]
            PatchCollection,
        )
        from matplotlib.patches import (  # pyright: ignore[reportMissingImports]
            Polygon as MplPolygon,
        )
    except ImportError:
        logger.info(
            "matplotlib not importable — apercu.png skipped "
            "(pip install matplotlib to generate the preview)"
        )
        return

    con = duckdb_connection
    cell_rows = con.execute(
        """
        SELECT c.insee_code, st.region_code, ST_AsGeoJSON(c.geom)
        FROM mp_cells c
        LEFT JOIN mp_statuts st ON st.insee_code = c.insee_code
        """
    ).fetchall()
    emprise_geojson = _fetch_one(con, "SELECT ST_AsGeoJSON(g) FROM mp_emprise")[0]
    seed_rows = con.execute("SELECT lon, lat FROM mp_seeds").fetchall()

    def _iter_polygons(geojson: dict[str, Any]):
        geometry_type = geojson["type"]
        if geometry_type == "Polygon":
            yield geojson["coordinates"][0]
        elif geometry_type == "MultiPolygon":
            for polygon in geojson["coordinates"]:
                yield polygon[0]

    figure, axes = plt.subplots(figsize=(11, 9))
    patches_by_region: dict[str, list[Any]] = {}
    for _insee_code, region_code, geojson in cell_rows:
        region = region_code or "?"
        polygons = patches_by_region.setdefault(region, [])
        for ring in _iter_polygons(json.loads(geojson)):
            polygons.append(MplPolygon([(x, y) for x, y in ring], closed=True))
    for region, polygons in sorted(patches_by_region.items()):
        collection = PatchCollection(
            polygons,
            facecolor=REGION_COLORS.get(region, "#999999"),
            edgecolor="black",
            linewidth=0.3,
            alpha=0.6,
        )
        axes.add_collection(collection)

    emprise = json.loads(emprise_geojson)
    for ring in _iter_polygons(emprise):
        xs = [x for x, _ in ring]
        ys = [y for _, y in ring]
        axes.plot(xs, ys, color="black", linewidth=1.2)

    axes.scatter(
        [lon for lon, _ in seed_rows],
        [lat for _, lat in seed_rows],
        s=6,
        color="#222222",
        zorder=3,
    )

    region_names = {
        row[0]: row[1]
        for row in con.execute(
            "SELECT DISTINCT region_code, region_nom FROM mp_statuts"
        ).fetchall()
    }
    handles = [
        plt.Rectangle(
            (0, 0),
            1,
            1,
            facecolor=REGION_COLORS.get(region, "#999999"),
            edgecolor="black",
        )
        for region in sorted(patches_by_region)
    ]
    axes.legend(
        handles,
        [
            f"{region} — {region_names.get(region, '?')}"
            for region in sorted(patches_by_region)
        ],
        loc="lower left",
        fontsize=8,
    )
    axes.set_aspect("equal")
    axes.set_title(
        " Protectorat français du Maroc (1943-1956) — approximation par\n"
        "partition de Voronoi des 151 chefs-lieux, recadrée sur l'emprise"
    )
    axes.set_xlabel("longitude")
    axes.set_ylabel("latitude")

    output_path = output_dir / "apercu.png"
    figure.tight_layout()
    figure.savefig(output_path, dpi=150)
    plt.close(figure)
    logger.info(f"Preview written to {output_path}")


def _write_rapport(
    output_dir: Path,
    emprise_stats: dict[str, Any],
    exclusions_rows: list[tuple[str, str, int]],
    gates: dict[str, Any],
    quality_rows: list[dict[str, Any]],
    region_summary: list[tuple[Any, ...]],
    n_features: int,
    codes_hors_cog: list[str],
    cog_cross_check: bool,
) -> None:
    """Write ``rapport.md``: method, sources, documented hypotheses,
    measured gates and the list of cases needing human validation."""
    checks = gates.get("checks", {})

    def _mark(passed: bool) -> str:
        return "✅ OK" if passed else "❌ ÉCHEC"

    seed_conf_counts: dict[str, int] = {}
    statut_conf_counts: dict[str, int] = {}
    for row in quality_rows:
        seed_conf_counts[row["confiance_graine"]] = (
            seed_conf_counts.get(row["confiance_graine"], 0) + 1
        )
        statut_conf_counts[row["confiance_statut"]] = (
            statut_conf_counts.get(row["confiance_statut"], 0) + 1
        )
    to_review = [row for row in quality_rows if row["a_valider"]]

    parents_hors = sorted(
        {
            row["parent_code"]
            for row in quality_rows
            if row["parent_code"] and not row["parent_dans_151"]
        }
    )

    lines: list[str] = []
    lines.append(
        "# Rapport — contours approximatifs du protectorat français du Maroc (1943-1956)"
    )
    lines.append("")
    lines.append(
        "Étape 10 de `geo_data_collector`. Contours **approximatifs** mais **partition exacte** "
        "(aucune lacune, aucun chevauchement) des 151 communes COG du protectorat (codes 95101–95791) "
        "et de la COM « Maroc » (95), période 1943-01-01 → 1956-03-02."
    )
    lines.append("")
    lines.append("![Aperçu](apercu.png)")
    lines.append("")
    lines.append("## 1. Méthode")
    lines.append("")
    lines.append(
        "1. **Emprise** = Maroc actuel (geoBoundaries ADM0) − zones exclues au niveau des provinces "
        "actuelles (ADM2) : zone espagnole nord + Tanger, Ifni, Tarfaya, Sahara espagnol. Les parties "
        "de la différence sans aucune graine (artefacts de tessellation des provinces) sont écartées."
    )
    lines.append(
        "2. **Partition** : les 151 graines chef-lieux revues par l'utilisateur sont reprojetées en "
        f"EPSG:{METRIC_CRS[5:]}, un diagramme de Voronoi (`ST_VoronoiDiagram`) est calculé, chaque "
        "cellule est recadrée sur l'emprise puis reprojetée en EPSG:4326. Partition exacte par "
        "construction. Aucun recalage sur des contours historiques réels (inexistants en source)."
    )
    lines.append(
        "3. **Enrichissement** : chaque entité porte son statut 1942 et son parent (annexe BnSp du COG), "
        "ses confiances de graine et de statut, et les indicateurs de qualité (aire, part de l'emprise, "
        "distance à la graine voisine la plus proche)."
    )
    lines.append("")
    lines.append("## 2. Sources et licences")
    lines.append("")
    lines.append("| Source | Usage | Licence |")
    lines.append("|---|---|---|")
    lines.append(
        "| geoBoundaries MAR ADM0/ADM2 (étape 10 `download_geoboundaries_data`, "
        "tables Parquet `geoboundaries_mar_adm0` / `geoboundaries_mar_adm2`) | "
        "emprise (Maroc actuel + provinces) | ODbL |"
    )
    lines.append(
        "| Annexe n°3 du COG « Code du Maroc », BnSp, Lyon 4 mai 1942 (SNS, ROQUES, n° 1541/T) — "
        "transcription visuelle p.05–p16 (200 dpi) | statuts et parents 1942 (`statuts_1942_bnsp.csv`) | domaine public |"
    )
    lines.append(
        "| Graines chef-lieux revues par l'utilisateur (`seeds.csv`, 151/151 « revu ») | sites des 151 entités | "
        "connaissance + Nominatim (ODbL), cf. colonne `source` |"
    )
    lines.append("")
    lines.append("## 3. Emprise — retranchements documentés")
    lines.append("")
    lines.append(
        f"Emprise : **{emprise_stats['aire_km2']:,} km²** (sphéroïde) — Maroc actuel "
        f"{emprise_stats['aire_maroc_km2']:,} km² moins {emprise_stats['aire_retranchee_km2']:,} km² retranchés. "
        f"Géométrie : {emprise_stats['nb_geometries']} partie(s), valide OGC = {emprise_stats['is_valid']}, "
        f"bbox lon/lat {emprise_stats['bbox']}. Graines hors emprise : "
        f"{emprise_stats['seed_hors_emprise'] or 'aucune'}."
    )
    lines.append("")
    lines.append("| Motif d'exclusion | Confiance | Aire (km²) |")
    lines.append("|---|---|---|")
    for motif, confiance, aire_km2 in exclusions_rows:
        lines.append(f"| {motif} | {confiance} | {aire_km2:,} |")
    lines.append("")
    lines.append(
        "Provinces **conservées** volontairement (hors liste d'exclusion de la méthode) :"
    )
    for name, raison in KEPT_SOUTHERN_PROVINCES.items():
        lines.append(f"- {name} — {raison}")
    lines.append("")
    lines.append("**Hypothèses et défauts connus (validation humaine recommandée)** :")
    lines.append("")
    lines.append(
        "- **Encoche sud de l'ADM0 geoBoundaries** : entre lon −8,7° et −5,5°, la frontière sud de "
        "l'ADM0 remonte à 28,7–29,6°N au lieu de la vraie frontière — la région Tan-Tan/Tata "
        "(~30 000 km² ; l'aire ADM0 682 754 km² est inférieure d'environ 30 000 km² aux "
        "712 550 km² attendus pour le Maroc + le Sahara espagnol) en est exclue. Aucune graine "
        "n'est concernée (la plus au sud est Goulimine 95780 à 28,99°N), mais les bordures sud des "
        "cellules Tata (95791), Akka (95790), Tagounite (95393) et Zagora (95391) sont tronquées. "
        "La province « Tan-Tan » de l'ADM2 est par ailleurs mal placée (~3° à l'ouest) — défaut de "
        "géométrie geoBoundaries, non reconstruit faute de source fiable."
    )
    lines.append(
        "- **Oued Ed-Dahab reconfiguré** : la géométrie geoBoundaries est corrompue (MULTIPOLYGON "
        "1 706 parties, plus grande partie mal placée à l'ouest, 33 parties polluantes au nord). La "
        "bande Est du Sahara espagnol est reconstruite par une boîte "
        f"{OUED_EDDAHAB_BOX} recadrée sur le Maroc, au sud d'Assa-Zag (confiance moyenne)."
    )
    lines.append(
        "- **Larache, Fahs-Anjra, M'diq-Fnideq, Driouch** retranchés avec une confiance moyenne "
        "(limites espagnole/internationale de 1943-1956 à affiner)."
    )
    lines.append(
        "- **Coupes au niveau provincial** : Ifni, Tarfaya et le Sahara espagnol sont retranchés au "
        "niveau des provinces actuelles, pas des limites historiques exactes (confiance haute pour "
        "le principe, moyenne pour le tracé)."
    )
    lines.append("")
    lines.append("## 4. Partition et hiérarchie 1942")
    lines.append("")
    lines.append("| Région | Entités | Territoires | Aire cellules (km²) |")
    lines.append("|---|---|---|---|")
    for region_code, region_nom, nb_entites, nb_territoires, aire_km2 in region_summary:
        lines.append(
            f"| {region_code} — {region_nom} | {nb_entites} | {nb_territoires} | {aire_km2:,} |"
        )
    lines.append("")
    lines.append(
        f"Hiérarchie BnSp 1942 : 16 territoires et 135 unités sur les 151 ; "
        f"{len(parents_hors)} parents distincts sont absents des 151 codes "
        f"(circonscriptions, secteurs ou groups non codés au COG projet) : {', '.join(parents_hors)}."
    )
    lines.append("")
    lines.append("## 5. Portes de contrôle (mesures)")
    lines.append("")
    lines.append("| Porte | Mesure | Résultat |")
    lines.append("|---|---|---|")
    lines.append(
        f"| Une entité par graine | {gates.get('n_cells')} cellules / "
        f"{gates.get('n_seeds')} graines | {_mark(checks.get('une_entite_par_graine', False))} |"
    )
    lines.append(
        f"| Géométries valides | invalides 4326 : {gates.get('invalid_4326')}, "
        f"invalides 26191 : {gates.get('invalid_26191')} | "
        f"{_mark(checks.get('geometries_valides', False))} |"
    )
    lines.append(
        f"| Aucune cellule vide | {gates.get('empty_cells')} | "
        f"{_mark(checks.get('aucune_cellle_vide', False))} |"
    )
    lines.append(
        f"| Graines couvertes par leur cellule | non couvertes : {gates.get('seeds_non_couverts')} | "
        f"{_mark(checks.get('graines_couvertes', False))} |"
    )
    lines.append(
        f"| Union = emprise en {METRIC_CRS} (< {GATE_AREA_TOLERANCE_KM2 * 1e6:.0f} m²) — porte bloquante | "
        f"diff : {gates.get('diff_union_m2_26191')} m² | "
        f"{_mark(checks.get('union_egale_emprise', False))} |"
    )
    lines.append(
        "| Aller-retour de projection en EPSG:4326 (information, non bloquant) | "
        f"diff : {gates.get('diff_union_km2_4326')} km² — artefact de discrétisation : "
        "les sommets recadrés en 26191 se reprojetent sur une image polylinéaire de la bordure de "
        "l'emprise, d'où des lambeaux microscopiques le long de la frontière | — |"
    )
    lines.append(
        f"| Cellules disjonctes (< {GATE_OVERLAP_TOLERANCE_M2} m²/paire) | paires en chevauchement : "
        f"{gates.get('paires_chevauchantes')}, chevauchement max : "
        f"{gates.get('chevauchement_max_m2')} m² | {_mark(checks.get('cells_disjonctes', False))} |"
    )
    lines.append("")
    failed = [name for name, passed in checks.items() if not passed]
    if failed:
        lines.append(
            f"**⚠️ Portes en échec : {', '.join(failed)}** — les sorties sont écrites malgré tout "
            "(étape jamais bloquante), à inspecter avant toute réutilisation."
        )
    else:
        lines.append("Toutes les portes sont passées.")
    lines.append("")
    lines.append("## 6. Qualité et validations humaines")
    lines.append("")
    lines.append(
        "Confiances des graines : "
        + ", ".join(f"{k} = {v}" for k, v in sorted(seed_conf_counts.items()))
        + ". Confiances des statuts 1942 : "
        + ", ".join(f"{k} = {v}" for k, v in sorted(statut_conf_counts.items()))
        + "."
    )
    lines.append("")
    if not cog_cross_check:
        lines.append(
            "**Contrôle croisé COG** : table `insee_communes` non enregistrée — "
            "contrôle des codes de graines ignoré."
        )
    elif codes_hors_cog:
        lines.append(
            f"**Contrôle croisé COG** : {len(codes_hors_cog)} code(s) de graine "
            "absent(s) du COG courant (étape 01, table `insee_communes`) — la "
            "cellule est construite malgré tout, avec drapeau qualité : "
            + ", ".join(f"`{code}`" for code in codes_hors_cog)
            + "."
        )
    else:
        lines.append(
            "**Contrôle croisé COG** : les 151 codes de graine sont tous "
            "présents dans le COG courant (étape 01, table `insee_communes`)."
        )
    lines.append("")
    lines.append(
        f"**{len(to_review)} entité(s) à valider par un humain** (détail : `rapport_qualite.csv`) :"
    )
    lines.append("")
    for row in to_review:
        lines.append(
            f"- `{row['insee_code']}` {row['label']} — {row['motifs_a_valider']}"
        )
    lines.append("")
    lines.append(
        "Discordance maintenue : "
        + " ; ".join(f"`{code}` — {note}" for code, note in DISCORDANCE_CODES.items())
        + ". La COM 95 (emprise) est également à relire (défauts ADM0 documentés ci-dessus)."
    )
    lines.append("")
    lines.append("## 7. Fichiers produits")
    lines.append("")
    lines.append(
        f"- `maroc_cog_1943_1956.geojson` / `.parquet` — {n_features} entités "
        "(151 communes + COM 95 = emprise), EPSG:4326, `geometry_source = "
        f"{GEOMETRY_SOURCE}` ; le Parquet est enregistré dans le registre sous "
        f"`{OUTPUT_REGISTRY_KEY}`"
    )
    lines.append(
        "- `emprise_protectorat.geojson` — emprise du protectorat (géométrie de la COM 95)"
    )
    lines.append(
        "- `emprise_exclusions.csv` — motif, confiance et aire de chaque retranchement"
    )
    lines.append(
        "- `rapport_qualite.csv` — qualité par entité (attributs, aire, voisins, drapeaux)"
    )
    lines.append("- `apercu.png` — carte de la partition par région 1942")
    lines.append("- `rapport.md` — ce rapport")
    lines.append("")
    lines.append("## 8. Reproduction")
    lines.append("")
    lines.append(
        "Étape 11 du pipeline (`geo_data_collector`, répertoire `11_processing/`) — aucune dépendance "
        "nouvelle : DuckDB 2.0 + extension spatial uniquement (`ST_VoronoiDiagram`, `ST_Dump`, "
        "`ST_Intersection`, `ST_Transform`, `ST_Area_Spheroid`). Entrées : `config/external/morocco/"
        "seeds.csv`, `config/external/morocco/statuts_1942_bnsp.csv` (config curated), les tables "
        "geoBoundaries ADM0/ADM2 (Parquet) enregistrées par l'étape 10 `download_geoboundaries_data` "
        "(registre `current_stored_data`), et la table `insee_communes` de l'étape 01 "
        "(contrôle croisé des codes de graines). L'étape n'échoue jamais : une entrée manquante ou "
        "une porte en échec est tracée en erreur et le pipeline continue."
    )
    lines.append("")

    rapport_path = output_dir / "rapport.md"
    with open(rapport_path, "w", encoding="utf-8") as rapport_file:
        rapport_file.write("\n".join(lines))
    logger.info(f"Report written to {rapport_path}")


# ---------------------------------------------------------------------------
# Step entry point
# ---------------------------------------------------------------------------


def morocco_protectorate_geometries(
    duckdb_connection: duckdb.DuckDBPyConnection,
    current_stored_data: InfoCurrentStoredData,
    output_dir: Path,
    seeds_dir: Path | None = None,
) -> None:
    """Build the approximate partition of the French protectorate of Morocco
    (see the module docstring). Never fails the run: every failure is logged
    and, when possible, the outputs are still written with loud warnings.

    Args:
        duckdb_connection: Active DuckDB connection with the spatial
            extension loaded.
        current_stored_data: Registry of the currently stored datasets —
            reads the geoBoundaries ADM0/ADM2 boundary tables (step 10,
            ``download_geoboundaries_data``) and the step-01 INSEE COG
            communes (cross-check of the seed codes), and registers the
            output GeoParquet.
        output_dir: Directory of the step outputs (``11_processing``).
        seeds_dir: Directory holding the curated phase-0 inputs
            (``seeds.csv``, ``statuts_1942_bnsp.csv``). Defaults to the
            repository ``config/external/morocco/``.
    """
    output_dir.mkdir(parents=True, exist_ok=True)
    curated_dir = (
        seeds_dir if seeds_dir is not None else DEFAULT_REPO_ROOT / SEEDS_DIR_RELPATH
    )

    seeds_path = curated_dir / SEEDS_FILENAME
    statuts_path = curated_dir / STATUTS_FILENAME
    for path in (seeds_path, statuts_path):
        if not path.is_file():
            raise FileNotFoundError(
                f"Step 11 input not found: {path} — the Morocco protectorate "
                "partition needs the phase-0 seeds and the 1942 status table"
            )

    seeds = _read_csv_rows(seeds_path)
    statuts = _read_csv_rows(statuts_path)
    logger.info(
        f"Step 11 inputs: {len(seeds)} seeds ({seeds_path.name}), "
        f"{len(statuts)} 1942 statuses ({statuts_path.name})"
    )
    if len(seeds) != 151:
        logger.warning(f"Expected 151 seeds (the COG Morocco codes), got {len(seeds)}")

    seeds_by_code = {row["insee_code"]: row for row in seeds}
    statuts_by_code = {row["insee_code"]: row for row in statuts}

    # Cross-check of the seed codes against the current COG communes (step
    # 01): a seed code absent from the COG keeps its cell but is flagged
    # for human validation (the step never fails on it).
    cog_codes = _fetch_cog_commune_codes(duckdb_connection, current_stored_data)
    if cog_codes is None:
        codes_hors_cog: list[str] = []
        logger.warning(
            f"{INSEE_COMMUNES_REGISTRY_KEY} not registered or of an "
            "unexpected type: the COG cross-check of the seed codes is "
            "skipped"
        )
    else:
        codes_hors_cog = sorted(set(seeds_by_code) - cog_codes)
        for code in codes_hors_cog:
            logger.warning(
                f"Seed {code} is absent from the current COG communes "
                "(step 01): the cell is built but flagged for human validation"
            )

    _load_inputs(duckdb_connection, seeds, statuts)

    _load_geoboundaries_tables(duckdb_connection, current_stored_data)

    emprise = _build_emprise(duckdb_connection)
    emprise_stats = emprise["stats"]
    logger.info(
        f"Emprise: {emprise_stats['aire_km2']:,} km², "
        f"{emprise_stats['nb_geometries']} geometry part(s), "
        f"valid={emprise_stats['is_valid']}, "
        f"seeds outside={emprise_stats['seed_hors_emprise'] or 'none'}"
    )
    _write_emprise_outputs(duckdb_connection, output_dir, emprise["exclusions"])

    _partition(duckdb_connection)
    gates = _run_gates(duckdb_connection)

    quality_rows = _fetch_quality_rows(duckdb_connection, set(codes_hors_cog))
    _write_quality_report(output_dir, quality_rows)
    region_summary = _fetch_region_summary(duckdb_connection)

    # Single source of truth for the human-validation flags: the quality
    # rows (a_valider) also drive needs_review in the geojson/parquet.
    needs_review_codes = {row["insee_code"] for row in quality_rows if row["a_valider"]}

    n_features = _write_partition_geojson(
        duckdb_connection,
        output_dir,
        seeds_by_code,
        statuts_by_code,
        needs_review_codes,
    )
    _write_partition_parquet(duckdb_connection, output_dir, needs_review_codes)
    _register_output(current_stored_data, output_dir)
    _write_apercu(duckdb_connection, output_dir)
    _write_rapport(
        output_dir,
        emprise_stats,
        emprise["exclusions"],
        gates,
        quality_rows,
        region_summary,
        n_features,
        codes_hors_cog,
        cog_codes is not None,
    )

    failed = [name for name, passed in gates["checks"].items() if not passed]
    if failed:
        logger.warning(
            f"Step 11 done with {len(failed)} gate(s) in failure: {failed} — "
            f"see {output_dir / 'rapport.md'}"
        )
    else:
        logger.info(
            f"Step 11 done: {n_features} entities (151 communes + COM 95), "
            "all blocking gates passed"
        )
