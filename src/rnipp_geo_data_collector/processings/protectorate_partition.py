"""Shared engine of the protectorate partition steps (library, not a step).

The approximate-contour method of the former French protectorates is the
same whatever the country — only the inputs and the narrative differ. This
module holds the generic machine; each country module (``morocco_protectorate_geometries``,
and the Tunisia step to come) provides a :class:`ProtectoratePartitionSpec`
— the country constants (geoBoundaries ISO3 and levels, metric CRS, period,
COM, output names, curated phase-0 directory) — and the narrative fields
(rapport method/sources/hypotheses, hierarchy note, preview title), then
calls :func:`run_protectorate_partition`.

The method (per protectorate):

1. the **emprise** = the current country boundary (geoBoundaries ADM0) minus
   the documented exclusion zones (optional: shapes of the exclusion level
   looked up by name, and/or bounding boxes rebuilt over corrupted
   geometries), cleaned of the parts carrying no seed when
   ``spec.drop_seedless_parts``;
2. the **partition**: the user-reviewed chef-lieu seeds (phase 0,
   ``seeds.csv``) are reprojected to the metric CRS of the spec, a Voronoi
   diagram (``ST_VoronoiDiagram``) is computed over them, every cell is
   clipped to the emprise and reprojected back to EPSG:4326 — an exact
   partition by construction (no gap, no overlap); when the spec configures
   ring pairs (:class:`RingPairConfig` — the Algeria « communes mixtes
   entourées »), each paired mixed-commune seed leaves the diagram and
   receives the ring around its partner's town core;
3. each cell is enriched with its historical status and parent (phase-0
   status table), cross-checked against the current COG communes of step
   01, and the blocking gates are measured (one entity per seed, valid
   geometries, no empty cell, seeds covered, union = emprise in the
   computation CRS, pairwise disjoint) and written to a quality report.

Outputs (in the step directory): ``<output_basename>.geojson`` and
``.parquet`` (the seed entities + the container entities — the COM =
emprise for Morocco/Tunisia, the four départements for Algeria —
registered in ``current_stored_data`` under ``spec.output_registry_key``),
the emprise GeoJSON (``spec.emprise_filename``),
``emprise_exclusions.csv``, ``rapport_qualite.csv``, ``rapport.md`` and
``apercu.png`` (matplotlib is optional: the preview is skipped when it is
not importable).

The step calling this engine is an add-on deliverable and **never fails the
run**: whatever the outcome (missing input, gate failure), it logs and,
when possible, still writes the outputs with loud warnings in
``rapport.md``. Codes without a seed or without a status keep NULL
attributes instead of failing.
"""

import csv
import json
import logging
from collections.abc import Callable, Iterable
from dataclasses import dataclass, field
from datetime import date
from pathlib import Path
from typing import Any, Literal

import duckdb

from ..acquisition.suppliers.geoboundaries.requests import geoboundaries_registry_key
from ..contours.validation import write_partition_gates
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
# Method constants — shared by every protectorate partition
# ---------------------------------------------------------------------------

DEFAULT_REPO_ROOT = Path(__file__).resolve().parents[3]

EXCHANGE_CRS = "OGC:CRS84"

# Blocking gates (method): the union of the cells must cover the emprise
# within 1e-6 km² (measured in the computation CRS, where the partition is
# exact by construction), and no two cells may overlap within 1 m².
GATE_AREA_TOLERANCE_KM2 = 1e-6
GATE_OVERLAP_TOLERANCE_M2 = 1.0

# Registry key of the step-01 INSEE COG communes (cross-checked against the
# seed codes).
INSEE_COMMUNES_REGISTRY_KEY = "insee_communes"

# Default name of the emprise GeoJSON feature collection (the protectorate
# partitions cover the 1943-1956 period) and of the emprise GeoJSON file.
# The spec can override both (the Algeria partition covers 1943-1962 and
# names its outputs after the country).
EMPRAISE_COLLECTION_NAME = "emprise_protectorat_1943_1956"

EMPRAISE_FILENAME = "emprise_protectorat.geojson"

# GeoParquet schema of the partition outputs (country-independent: the
# attributes are the phase-0 seeds and status table columns).
OUTPUT_COLNAMES = [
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
]


@dataclass(frozen=True)
class BoxExclusion:
    """A documented exclusion zone rebuilt as a bounding box — for the
    geoBoundaries geometries too corrupted to be subtracted as-is (the
    Morocco Oued Ed-Dahab case). ``box`` is (lon_min, lat_min, lon_max,
    lat_max) in EPSG:4326, clipped to the country boundary."""

    box: tuple[float, float, float, float]
    motif: str
    confiance: str


@dataclass(frozen=True, kw_only=True)
class RingPairConfig:
    """« Commune mixte entourée » ring pairs (optional — Algeria only).

    A mixed commune whose seat was annotated at the town centre of a
    full-exercise commune shares its seed point: a plain Voronoi diagram
    would merge the two seeds into a single cell and one of the two
    communes would lose its territory. The user-validated answer is the
    peripheral ring: the full-exercise commune keeps the town core (a
    disk of ``core_radius_m`` around its seed), the mixed commune
    receives the ring (its partner's Voronoi cell minus the disk, up to
    the natural Voronoi boundary) — an exact partition by construction.

    Pairs are detected automatically: every mixed-commune seed
    (``statut_1942 == mixte_statut``) whose nearest non-mixed seed lies
    within ``threshold_m`` is paired with it (a full-exercise seed is
    paired with at most one mixed commune — the closest).
    """

    threshold_m: float
    """Maximum distance (metres, computation CRS) between a mixed-commune
    seed and its full-exercise partner for the ring pairing."""
    core_radius_m: float
    """Radius (metres) of the town core disk kept by the full-exercise
    commune."""
    mixte_statut: str = "Commune mixte"
    """Value of ``statut_1942`` identifying the mixed communes in the
    status table."""


@dataclass(frozen=True, kw_only=True)
class ContainerEntity:
    """Container entity of a partition output: the administrative entity
    containing the seed entities (the protectorate COM for Morocco/
    Tunisia, one of the four historical départements for Algeria).

    ``geometry_kind`` is ``"emprise"`` (the container geometry is the
    emprise — the COM behaviour) or ``"union_cells"`` (the container
    geometry is the union of the cells whose ``parent_code`` equals
    ``insee_code`` — the départements behaviour).
    """

    insee_code: str
    label: str
    notes: str
    geometry_kind: Literal["emprise", "union_cells"] = "emprise"
    region_code: str | None = None
    """Region code of the container row (``union_cells`` containers
    only; the emprise COM row keeps NULL — the Morocco/Tunisia outputs
    are unchanged)."""
    region_nom: str | None = None


@dataclass(frozen=True, kw_only=True)
class ProtectoratePartitionSpec:
    """Country constants and narrative of one protectorate partition step.

    Everything the generic engine of :mod:`protectorate_partition` needs to
    know about one protectorate: its identity (geoBoundaries ISO3 and
    levels, metric CRS, period, COM, output names), its curated phase-0
    inputs, the emprise construction (exclusions), the quality flags and
    the rapport narrative. The engine owns the method; the spec owns the
    country.
    """

    # --- Identity of the step ---
    step_number: int
    """Pipeline step number (logs and rapport: « Step 11 » / « Étape 11 »)."""
    country_en: str
    """English country name (logs and error messages)."""
    emprise_base_label: str
    """French label of the current country in the rapport (« Maroc actuel »)."""
    iso3: str
    """geoBoundaries ISO 3166-1 alpha-3 code of the country."""
    geoboundaries_levels: tuple[str, ...]
    """Administrative levels fetched by step 10 for this country, first
    one the country boundary (ADM0, the emprise base); the optional second
    one is the exclusion level (provinces, shapes subtracted by name)."""
    metric_crs: str
    """Metric CRS of the partition computations (validated on the seed
    extremes: the whole protectorate fits in it)."""
    start_date: date
    end_date: date
    containers: tuple[ContainerEntity, ...]
    """Container entities of the outputs, written after the seed cells
    (the COM = emprise feature for Morocco/Tunisia; the four historical
    départements for Algeria)."""
    geometry_source: str
    """Provenance of every geometry written by the step."""
    output_registry_key: str
    output_basename: str
    """Output file basename (``<basename>.geojson`` / ``<basename>.parquet``)."""
    emprise_feature_name: str
    """Name of the emprise feature in the emprise GeoJSON."""
    emprise_collection_name: str = EMPRAISE_COLLECTION_NAME
    """Name of the emprise GeoJSON FeatureCollection."""
    emprise_filename: str = EMPRAISE_FILENAME
    """Filename of the emprise GeoJSON in the step directory."""
    curated_dir_relp: Path
    """Directory of the curated phase-0 inputs (relative to the repo root)."""
    seeds_filename: str
    statuts_filename: str
    statut_period_label: str = "1942"
    """Period label of the status table in the rapport and log texts
    (Morocco: the BnSp 1942 annex; Tunisia: the 1943-1956 protectorate).
    The status CSV column stays ``statut_1942`` — engine contract, not a
    display label."""
    expected_seed_count: int
    """Number of expected seeds (the COG commune codes of the protectorate);
    a different count is warned, never fatal."""

    # --- Emprise construction ---
    excluded_shapes: dict[str, tuple[str, str]] = field(default_factory=dict)
    """Exact geoBoundaries shape names of the exclusion level to subtract
    from the current country boundary → (exclusion motif, confidence)."""
    box_exclusions: tuple[BoxExclusion, ...] = ()
    """Documented exclusion zones rebuilt as boxes (corrupted geometries)."""
    drop_seedless_parts: bool = True
    """Whether to drop the emprise parts carrying no seed (Morocco: the
    tessellation artifacts of the province-by-province subtraction;
    Tunisia: False — the seedless parts are real islands of the
    protectorate, Kerkennah and Zembretta for instance)."""
    kept_shapes: dict[str, str] = field(default_factory=dict)
    """Shapes deliberately kept (not in the exclusion list) → reason,
    reported in the rapport."""
    ring_pairs: RingPairConfig | None = None
    """« Commune mixte entourée » ring pairs (``None`` — the default —
    disables the mechanism: no Morocco/Tunisia seed pair is colocalised)."""

    # --- Quality report ---
    discordance_codes: dict[str, str] = field(default_factory=dict)
    """COG discordances kept as-is and flagged for human validation
    (code → note)."""
    quality_parent_flag_column: str
    """Column name of the « parent inside the seeds » flag in the quality
    report (the seed count is in the name: « parent_dans_151 »)."""
    region_colors: dict[str, str] = field(default_factory=dict)
    """Fill colors of the preview map, by historical region code."""
    region_territoire_level: str = "territoire"
    """Value of the ``niveau`` attribute counted as a « territoire » in the
    per-region summary of the rapport."""

    # --- Rapport narrative ---
    rapport_title: str
    rapport_intro: str
    rapport_method: tuple[str, ...]
    rapport_sources: tuple[tuple[str, str, str], ...]
    emprise_section_title: str
    hierarchy_section_title: str
    no_exclusion_note: str = (
        "Aucun retranchement documenté : l'emprise est l'ADM0 tel quel."
    )
    """Rapport line when the emprise has no documented exclusion."""
    rapport_hypotheses: tuple[str, ...]
    """Documented hypotheses and known defects (rapport bullets, without
    the leading « - »)."""
    rapport_hierarchy_note: Callable[[list[str]], str]
    """Hierarchy line of the rapport, built from the sorted list of parent
    codes absent from the seed codes."""
    com_followup_note: str
    """Rapport sentence about the COM entity (emprise) review."""
    apercu_title: str

    @property
    def exclusion_level(self) -> str | None:
        """Administrative level of the documented exclusion zones (the
        second geoBoundaries level, when fetched)."""
        return (
            self.geoboundaries_levels[1] if len(self.geoboundaries_levels) > 1 else None
        )

    @property
    def geoboundaries_levels_label(self) -> str:
        """« ADM0/ADM2 »-style label of the fetched levels (rapport)."""
        return "/".join(self.geoboundaries_levels)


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


def _sql_literal(value: str | None) -> str:
    """SQL literal of a developer-controlled constant (``None`` → ``NULL``;
    single quotes escaped — the France d'outre-mer labels carry
    apostrophes)."""
    if value is None:
        return "NULL"
    return "'" + value.replace("'", "''") + "'"


def _parse_seed_coordinates(
    row: dict[str, str],
) -> tuple[float | None, float | None]:
    """Seed lat/lon as floats, or ``(None, None)`` when the seed carries
    no usable coordinates (empty-coordinate tolerance: the seed keeps its
    attributes, no cell is built for it and the gates flag it — the step
    never fails on a missing coordinate)."""
    lat_text = (row.get("lat") or "").strip()
    lon_text = (row.get("lon") or "").strip()
    if not lat_text or not lon_text:
        return None, None
    try:
        return float(lat_text), float(lon_text)
    except ValueError:
        return None, None


# ---------------------------------------------------------------------------
# Pipeline inputs
# ---------------------------------------------------------------------------


def _load_geoboundaries_tables(
    spec: ProtectoratePartitionSpec,
    duckdb_connection: duckdb.DuckDBPyConnection,
    current_stored_data: InfoCurrentStoredData,
) -> None:
    """Load the geoBoundaries boundary tables (registered as GeoParquet by
    step 10 ``download_geoboundaries_data``) as temporary tables:

    - ``pp_adm0`` (``g``): the country boundary geometry — the emprise
      base;
    - ``pp_adm_excl`` (``shape_name``, ``g``): the exclusion-level shapes
      (only when the spec declares excluded shapes) — the documented
      exclusion zones are looked up by name.

    Raises a clear error when the step-10 download did not run or produced
    no registered table (the step never fails: the caller logs and the run
    continues).
    """
    con = duckdb_connection
    levels = [(spec.geoboundaries_levels[0], "pp_adm0", "geometry AS g")]
    if spec.excluded_shapes:
        exclusion_level = spec.exclusion_level
        if exclusion_level is None:
            raise RuntimeError(
                f"Step {spec.step_number} spec declares excluded shapes but "
                "no exclusion level in geoboundaries_levels"
            )
        levels.append((exclusion_level, "pp_adm_excl", "shape_name, geometry AS g"))
    for level, table, select_spec in levels:
        key = geoboundaries_registry_key(iso3=spec.iso3, level=level)
        try:
            metadata = current_stored_data.get_data(key=key)
        except RuntimeError as e:
            raise RuntimeError(
                f"Step {spec.step_number} input not found: the geoBoundaries "
                f"{level} table is not registered — the `geoboundaries` "
                "download (step 10, download_geoboundaries_data) must run "
                "before this step"
            ) from e
        if not isinstance(metadata, GeoParquetFileMetadata):
            raise TypeError(
                f"The metadata for the {key} table is not a GeoParquetFileMetadata "
                "(is the geoBoundaries download registered?)"
            )
        if not metadata.path.is_file():
            raise FileNotFoundError(
                f"Step {spec.step_number} input not found: {metadata.path}"
            )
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
    spec: ProtectoratePartitionSpec,
    current_stored_data: InfoCurrentStoredData,
    output_dir: Path,
) -> None:
    """Register the output GeoParquet in ``current_stored_data`` (the
    convention of every pipeline step)."""
    current_stored_data.add_data(
        key=spec.output_registry_key,
        value=GeoParquetFileMetadata(
            path=output_dir / f"{spec.output_basename}.parquet",
            colnames=OUTPUT_COLNAMES,
        ),
    )


# ---------------------------------------------------------------------------
# Input loading
# ---------------------------------------------------------------------------


def _load_inputs(
    spec: ProtectoratePartitionSpec,
    duckdb_connection: duckdb.DuckDBPyConnection,
    seeds: list[dict[str, str]],
    statuts: list[dict[str, str]],
) -> None:
    """Register the seeds and the historical status table as DuckDB
    temporary tables (``pp_seeds`` with the seed point in EPSG:4326,
    ``pp_statuts``).

    Codes present in one table but not the other are logged (they keep NULL
    attributes in the outputs — the step never fails on a code mismatch).
    """
    duckdb_connection.execute("SET geometry_always_xy = true")

    duckdb_connection.execute(
        """
        CREATE OR REPLACE TEMPORARY TABLE pp_seeds (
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
    seed_rows: list[tuple[str, str, float | None, float | None, str, str]] = []
    for row in seeds:
        lat, lon = _parse_seed_coordinates(row)
        if lat is None or lon is None:
            logger.warning(
                f"Seed {row['insee_code']} has no usable coordinates: "
                "no cell will be built for it (it keeps its attributes)"
            )
        seed_rows.append(
            (
                row["insee_code"],
                row["label"],
                lat,
                lon,
                row["confiance"],
                row["remarque"],
            )
        )
    duckdb_connection.executemany(
        """
        INSERT INTO pp_seeds
        VALUES (?, ?, ?, ?, ?, ?, NULL)
        """,
        seed_rows,
    )
    duckdb_connection.execute(
        """
        UPDATE pp_seeds
        SET g = ST_MakePoint(lon, lat)::GEOMETRY
        WHERE lat IS NOT NULL AND lon IS NOT NULL
        """
    )

    duckdb_connection.execute(
        """
        CREATE OR REPLACE TEMPORARY TABLE pp_statuts (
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
        INSERT INTO pp_statuts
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
            f"Seed {code} has no {spec.statut_period_label} status: "
            "NULL attributes in the outputs"
        )
    for code in sorted(statut_codes - seed_codes):
        logger.warning(
            f"{spec.statut_period_label} status {code} has no seed: "
            "no cell will be built for it"
        )


# ---------------------------------------------------------------------------
# Emprise
# ---------------------------------------------------------------------------


def _build_emprise(
    spec: ProtectoratePartitionSpec,
    duckdb_connection: duckdb.DuckDBPyConnection,
) -> dict[str, Any]:
    """Build ``pp_emprise`` (EPSG:4326): the current country boundary minus
    the documented exclusion zones, cleaned of the parts carrying no seed
    (when ``spec.drop_seedless_parts``).

    Reads ``pp_adm0`` and, when the spec declares excluded shapes,
    ``pp_adm_excl`` (loaded by ``_load_geoboundaries_tables``). Returns the
    emprise statistics (geometry count, validity, bbox, area, seeds
    outside) and the rows of the exclusion table.
    """
    con = duckdb_connection

    if spec.excluded_shapes:
        exclusion_level = spec.exclusion_level
        missing = [
            row[0]
            for row in con.execute(
                f"""
                SELECT wanted.name
                FROM (SELECT unnest([{_sql_string_list(spec.excluded_shapes)}]) AS name)
                     wanted
                WHERE wanted.name NOT IN (SELECT shape_name FROM pp_adm_excl)
                """
            ).fetchall()
        ]
        if missing:
            raise RuntimeError(
                f"Excluded {exclusion_level} shapes not found: {missing}"
            )

        con.execute(
            """
            CREATE OR REPLACE TEMPORARY TABLE pp_exclusions (
                g GEOMETRY, motif VARCHAR, confiance VARCHAR
            )
            """
        )
        for name, (motif, confiance) in spec.excluded_shapes.items():
            con.execute(
                """
                INSERT INTO pp_exclusions
                SELECT g, ?, ? FROM pp_adm_excl WHERE shape_name = ?
                """,
                [motif, confiance, name],
            )

        # Documented zones rebuilt as boxes (corrupted source geometries),
        # clipped to the current country boundary.
        for exclusion in spec.box_exclusions:
            lon_min, lat_min, lon_max, lat_max = exclusion.box
            box_wkt = (
                f"POLYGON(({lon_min} {lat_min}, {lon_max} {lat_min}, "
                f"{lon_max} {lat_max}, {lon_min} {lat_max}, {lon_min} {lat_min}))"
            )
            con.execute(
                """
                INSERT INTO pp_exclusions
                SELECT ST_Intersection(
                           ST_GeomFromText(?), (SELECT g FROM pp_adm0)
                       ),
                       ?, ?
                """,
                [box_wkt, exclusion.motif, exclusion.confiance],
            )

        # Raw emprise = ADM0 − union(exclusions).
        con.execute(
            """
            CREATE OR REPLACE TEMPORARY TABLE pp_emprise_raw AS
            SELECT ST_MakeValid(
                       ST_Difference(
                           (SELECT g FROM pp_adm0),
                           (SELECT ST_Union_Agg(g) FROM pp_exclusions)
                       )
                   ) AS g
            """
        )
    else:
        # No documented exclusion: the emprise is the country boundary.
        con.execute(
            """
            CREATE OR REPLACE TEMPORARY TABLE pp_emprise_raw AS
            SELECT ST_MakeValid(g) AS g
            FROM pp_adm0
            """
        )

    # Cleanup of the raw emprise parts. With ``drop_seedless_parts`` (the
    # exclusion-subtraction case): the province-by-province subtraction
    # leaves tessellation gaps and boundary slivers carrying no seed — only
    # the parts carrying at least one seed are kept (the contiguous
    # protectorate). Without it (no exclusion): every part is kept — the
    # seedless parts are real territories of the protectorate that the COG
    # simply does not carry as communes (Tunisia: Kerkennah, Zembretta).
    seed_filter = (
        """
        WHERE EXISTS (
            SELECT 1 FROM pp_seeds WHERE ST_Covers(parts.p, pp_seeds.g)
        )
        """
        if spec.drop_seedless_parts
        else ""
    )
    con.execute(
        f"""
        CREATE OR REPLACE TEMPORARY TABLE pp_emprise AS
        SELECT ST_MakeValid(ST_Union_Agg(parts.p)) AS g
        FROM (
            SELECT unnest(ST_Dump(g)).geom AS p
            FROM pp_emprise_raw
        ) parts
        {seed_filter}
        """
    )

    stats: dict[str, Any] = {}
    stats["nb_geometries"] = _fetch_one(
        con, "SELECT ST_NumGeometries(g) FROM pp_emprise"
    )[0]
    stats["is_valid"] = _fetch_one(con, "SELECT ST_IsValid(g) FROM pp_emprise")[0]
    stats["bbox"] = _fetch_one(
        con,
        """
        SELECT round(ST_XMin(g), 3), round(ST_YMin(g), 3),
               round(ST_XMax(g), 3), round(ST_YMax(g), 3)
        FROM pp_emprise
        """,
    )
    stats["aire_km2"] = _fetch_one(
        con, "SELECT CAST(round(ST_Area_Spheroid(g) / 1e6) AS BIGINT) FROM pp_emprise"
    )[0]
    stats["aire_adm0_km2"] = _fetch_one(
        con,
        "SELECT CAST(round(ST_Area_Spheroid(g) / 1e6) AS BIGINT) FROM pp_adm0",
    )[0]
    stats["aire_retranchee_km2"] = stats["aire_adm0_km2"] - stats["aire_km2"]
    stats["seed_hors_emprise"] = [
        row[0]
        for row in con.execute(
            """
            SELECT s.insee_code
            FROM pp_seeds s
            WHERE NOT EXISTS (SELECT 1 FROM pp_emprise e WHERE ST_Covers(e.g, s.g))
            """
        ).fetchall()
    ]

    if spec.excluded_shapes or spec.box_exclusions:
        exclusions_rows = con.execute(
            """
            SELECT motif, confiance,
                   CAST(round(ST_Area_Spheroid(g) / 1e6) AS BIGINT) AS aire_km2
            FROM pp_exclusions
            ORDER BY motif
            """
        ).fetchall()
    else:
        exclusions_rows = []

    return {"stats": stats, "exclusions": exclusions_rows}


def _write_emprise_outputs(
    spec: ProtectoratePartitionSpec,
    duckdb_connection: duckdb.DuckDBPyConnection,
    output_dir: Path,
    exclusions_rows: list[tuple[str, str, int]],
) -> None:
    """Write the emprise GeoJSON (``spec.emprise_filename``) and
    ``emprise_exclusions.csv``."""
    geojson = _fetch_one(duckdb_connection, "SELECT ST_AsGeoJSON(g) FROM pp_emprise")[0]
    feature_collection = {
        "type": "FeatureCollection",
        "name": spec.emprise_collection_name,
        "features": [
            {
                "type": "Feature",
                "properties": {
                    "name": spec.emprise_feature_name,
                    "geometry_source": spec.geometry_source,
                },
                "geometry": json.loads(geojson),
            }
        ],
    }
    emprise_path = output_dir / spec.emprise_filename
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


def _build_ring_pairs(
    spec: ProtectoratePartitionSpec,
    duckdb_connection: duckdb.DuckDBPyConnection,
) -> list[tuple[str, str, float]]:
    """Detect the « commune mixte entourée » ring pairs and build
    ``pp_ring_pairs`` (``mixte_code``, ``full_code``, ``dist_m``,
    ``core_radius_m``) in the computation CRS.

    Each mixed-commune seed (``statut_1942 == mixte_statut``) whose
    nearest non-mixed seed lies within ``threshold_m`` is paired with
    it; a full-exercise seed is paired with at most one mixed commune
    (the closest). The pairs are user-validated knowledge expressed as
    a distance rule — for the 1943-1962 Algeria seeds the rule
    reproduces the validated list exactly (every pair below 1.4 km, the
    nearest non-pair at 4.9 km). Returns the pairs sorted by mixed-commune
    code. The table is always created (empty when the mechanism is
    disabled or no pair is found) — the gates read it unconditionally.
    """
    con = duckdb_connection
    con.execute(
        """
        CREATE OR REPLACE TEMPORARY TABLE pp_ring_pairs (
            mixte_code VARCHAR,
            full_code VARCHAR,
            dist_m DOUBLE,
            core_radius_m DOUBLE
        )
        """
    )
    config = spec.ring_pairs
    if config is None:
        return []

    rows = con.execute(
        f"""
        WITH mixtes AS (
            SELECT s.insee_code, s.g_m
            FROM pp_seeds_m s
            JOIN pp_statuts st ON st.insee_code = s.insee_code
            WHERE st.statut_1942 = {_sql_literal(config.mixte_statut)}
              AND s.g_m IS NOT NULL
        ),
        autres AS (
            SELECT insee_code, g_m
            FROM pp_seeds_m
            WHERE g_m IS NOT NULL
              AND insee_code NOT IN (SELECT insee_code FROM mixtes)
        ),
        candidats AS (
            SELECT m.insee_code AS mixte_code,
                   o.insee_code AS full_code,
                   ST_Distance(m.g_m, o.g_m) AS dist_m,
                   row_number() OVER (
                       PARTITION BY m.insee_code
                       ORDER BY ST_Distance(m.g_m, o.g_m), o.insee_code
                   ) AS rn_mixte
            FROM mixtes m
            JOIN autres o
              ON ST_Distance(m.g_m, o.g_m) <= {config.threshold_m}
        )
        SELECT mixte_code, full_code, dist_m
        FROM candidats
        WHERE rn_mixte = 1
        QUALIFY row_number() OVER (
            PARTITION BY full_code ORDER BY dist_m, mixte_code
        ) = 1
        ORDER BY mixte_code
        """
    ).fetchall()

    pairs = [(mixte_code, full_code, dist_m) for mixte_code, full_code, dist_m in rows]
    if pairs:
        duckdb_connection.executemany(
            "INSERT INTO pp_ring_pairs VALUES (?, ?, ?, ?)",
            [
                (mixte_code, full_code, dist_m, config.core_radius_m)
                for mixte_code, full_code, dist_m in pairs
            ],
        )
    n_mixtes = _fetch_one(
        con,
        f"""
        SELECT count(*)
        FROM pp_seeds s
        JOIN pp_statuts st ON st.insee_code = s.insee_code
        WHERE st.statut_1942 = {_sql_literal(config.mixte_statut)}
        """,
    )[0]
    logger.info(
        f"Ring pairs: {len(pairs)} « commune mixte entourée » pair(s) "
        f"(threshold {config.threshold_m:g} m, town core radius "
        f"{config.core_radius_m:g} m); {n_mixtes - len(pairs)} other "
        f"mixed-commune seed(s) keep a normal cell"
    )
    return pairs


def _partition(
    spec: ProtectoratePartitionSpec,
    duckdb_connection: duckdb.DuckDBPyConnection,
) -> tuple[list[tuple[str, str, float]], int]:
    """Voronoi partition of the emprise over the seeds.

    Builds ``pp_cells`` (EPSG:4326) and ``pp_cells_m`` (the metric CRS of
    the spec): one cell per seed, the cell clipped to the emprise. When
    ring pairs are configured (``spec.ring_pairs``), the mixed-commune
    seed of each pair leaves the Voronoi diagram: the full-exercise
    commune keeps the town core (the intersection of its cell with the
    core disk) and the mixed commune receives the ring (its partner's
    cell minus the disk) — the partition stays exact by construction.
    The whole pipeline stays in SQL (no intermediate geometry round-trip
    through Python). Returns the ring pairs and the number of cells
    repaired with ``ST_MakeValid`` after the EPSG:4326 reprojection (a
    round-trip artifact, reported not gated).
    """
    con = duckdb_connection

    con.execute(
        f"""
        CREATE OR REPLACE TEMPORARY TABLE pp_seeds_m AS
        SELECT insee_code, label,
               ST_Transform(g, '{EXCHANGE_CRS}', '{spec.metric_crs}') AS g_m
        FROM pp_seeds
        """
    )
    con.execute(
        f"""
        CREATE OR REPLACE TEMPORARY TABLE pp_emprise_m AS
        SELECT ST_Transform(g, '{EXCHANGE_CRS}', '{spec.metric_crs}') AS g_m
        FROM pp_emprise
        """
    )

    ring_pairs = _build_ring_pairs(spec, con)

    con.execute(
        """
        CREATE OR REPLACE TEMPORARY TABLE pp_cells_voronoi_m AS
        WITH diagram AS (
            SELECT insee_code, g_m
            FROM pp_seeds_m
            WHERE g_m IS NOT NULL
              AND insee_code NOT IN (SELECT mixte_code FROM pp_ring_pairs)
        ),
        dumped AS (
            SELECT unnest(ST_Dump(d)).geom AS cell
            FROM (
                SELECT ST_VoronoiDiagram(ST_Collect(list(g_m::GEOMETRY))) AS d
                FROM diagram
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
            CROSS JOIN diagram s
        )
        SELECT m.insee_code,
               ST_Intersection(n.cell, e.g_m) AS geom_m
        FROM matched m
        JOIN numbered n ON n.cid = m.cid
        CROSS JOIN pp_emprise_m e
        WHERE m.rn = 1
        """
    )

    if ring_pairs:
        # Ring pairs: the full-exercise commune keeps the town core
        # (cell ∩ disk), the mixed commune receives the ring (cell −
        # disk, up to the natural Voronoi boundary). The core/ring split
        # of a cell is exact: the two pieces are disjoint and their union
        # is the cell — the partition stays exact.
        con.execute(
            """
            CREATE OR REPLACE TEMPORARY TABLE pp_cells_m AS
            SELECT c.insee_code,
                   CASE
                       WHEN rp.full_code IS NOT NULL
                       THEN ST_Intersection(
                                c.geom_m, ST_Buffer(f.g_m, rp.core_radius_m)
                            )
                       ELSE c.geom_m
                   END AS geom_m
            FROM pp_cells_voronoi_m c
            LEFT JOIN pp_ring_pairs rp ON rp.full_code = c.insee_code
            LEFT JOIN pp_seeds_m f ON f.insee_code = rp.full_code
            UNION ALL
            SELECT rp.mixte_code,
                   ST_Difference(
                       c.geom_m, ST_Buffer(f.g_m, rp.core_radius_m)
                   ) AS geom_m
            FROM pp_ring_pairs rp
            JOIN pp_cells_voronoi_m c ON c.insee_code = rp.full_code
            JOIN pp_seeds_m f ON f.insee_code = rp.full_code
            """
        )
    else:
        con.execute(
            """
            CREATE OR REPLACE TEMPORARY TABLE pp_cells_m AS
            SELECT insee_code, geom_m
            FROM pp_cells_voronoi_m
            """
        )

    # The EPSG:4326 image of a cell can be invalid even when the metric
    # cell is valid: the reprojection rounding can make a Voronoi edge
    # cross the boundary of a ring-pair town-core disk (an edge grazing
    # the disk at ~core_radius_m from the seed). Such a cell is repaired
    # with ST_MakeValid (the exact geometry stays the metric one — the
    # exchange CRS is an approximation by construction). Cells that are
    # valid keep their geometry untouched (Morocco/Tunisia: no repair).
    con.execute(
        f"""
        CREATE OR REPLACE TEMPORARY TABLE pp_cells AS
        SELECT insee_code,
               CASE
                   WHEN ST_IsValid(geom_4326) THEN geom_4326
                   ELSE ST_MakeValid(geom_4326)
               END AS geom,
               geom_m,
               NOT ST_IsValid(geom_4326) AS repaired_4326
        FROM (
            SELECT insee_code,
                   geom_m,
                   ST_Transform(
                       geom_m, '{spec.metric_crs}', '{EXCHANGE_CRS}'
                   ) AS geom_4326
            FROM pp_cells_m
        )
        """
    )

    n_repaired = _fetch_one(
        con, "SELECT count(*) FROM pp_cells WHERE repaired_4326"
    )[0]
    if n_repaired:
        logger.warning(
            f"{n_repaired} cell(s) repaired with ST_MakeValid after the "
            f"EPSG:4326 reprojection (round-trip artifact — the exact "
            f"geometry is the {spec.metric_crs} one)"
        )

    count = _fetch_one(con, "SELECT count(*) FROM pp_cells")[0]
    logger.info(
        f"Voronoi partition built: {count} cells (metric CRS {spec.metric_crs})"
    )
    return ring_pairs, n_repaired


# ---------------------------------------------------------------------------
# Blocking gates
# ---------------------------------------------------------------------------


def _run_gates(duckdb_connection: duckdb.DuckDBPyConnection) -> dict[str, Any]:
    """Measure the blocking gates of the method and log each one.

    Gates: one entity per seed; valid geometries (both CRS); no empty cell;
    every seed covered by its own cell — except the mixed-commune seeds
    of a ring pair, whose seat lies inside the partner's town core by
    construction (the coverage is then checked against the partner's
    cell), and the seeds outside the emprise, whose cell is clipped to
    the emprise and cannot contain them (reported in §3 of the rapport);
    union of the cells = emprise in the computation CRS of the
    spec (where the partition is exact by construction), within
    ``GATE_AREA_TOLERANCE_KM2``; pairwise disjoint (within
    ``GATE_OVERLAP_TOLERANCE_M2``). The EPSG:4326 union difference is
    also measured and logged — it is a projection round-trip artifact
    (clipped vertices reproject onto a piecewise-linear image of the
    emprise boundary), reported in the report but not gated. A gate
    failure is logged as an error and recorded in the returned dict — it
    never fails the step.
    """
    con = duckdb_connection
    gates: dict[str, Any] = {}

    gates["n_cells"] = _fetch_one(con, "SELECT count(*) FROM pp_cells")[0]
    gates["n_seeds"] = _fetch_one(con, "SELECT count(*) FROM pp_seeds")[0]
    gates["ring_pairs"] = _fetch_one(con, "SELECT count(*) FROM pp_ring_pairs")[0]

    invalid = _fetch_one(
        con,
        """
        SELECT count(*) FILTER (WHERE NOT ST_IsValid(geom)),
               count(*) FILTER (WHERE NOT ST_IsValid(geom_m)),
               count(*) FILTER (WHERE ST_Area_Spheroid(geom) <= 0)
        FROM pp_cells
        """,
    )
    gates["invalid_4326"], gates["invalid_metric"], gates["empty_cells"] = invalid

    # A seed is covered when its own cell contains it — or, for the mixed
    # commune of a ring pair, when the partner's core cell contains it
    # (the two seeds share the same point: the mixed-commune seat is
    # inside the town core by construction, the ring excludes it). Seeds
    # outside the emprise are excluded from the gate: their cell is
    # clipped to the emprise and cannot contain a seed outside it (a
    # boundary-resolution artifact — the seeds are reported in §3 of the
    # rapport, not gated).
    gates["seeds_non_couverts"] = _fetch_one(
        con,
        """
        SELECT count(*)
        FROM pp_seeds_m s
        JOIN pp_seeds s_exchange
          ON s_exchange.insee_code = s.insee_code
        JOIN pp_emprise e
          ON ST_Covers(e.g, s_exchange.g)
        WHERE NOT EXISTS (
            SELECT 1 FROM pp_cells_m c
            WHERE c.insee_code = s.insee_code AND ST_Covers(c.geom_m, s.g_m)
        )
        AND NOT EXISTS (
            SELECT 1
            FROM pp_ring_pairs rp
            JOIN pp_cells_m pc ON pc.insee_code = rp.full_code
            WHERE rp.mixte_code = s.insee_code
              AND ST_Covers(pc.geom_m, s.g_m)
        )
        """,
    )[0]
    gates["ring_seeds_dans_core"] = _fetch_one(
        con,
        """
        SELECT count(*)
        FROM pp_ring_pairs rp
        JOIN pp_seeds_m s ON s.insee_code = rp.mixte_code
        JOIN pp_cells_m c ON c.insee_code = rp.full_code
        WHERE ST_Covers(c.geom_m, s.g_m)
        """,
    )[0]

    # Union = emprise: symmetric difference measured both ways, in both CRS.
    # The EPSG:4326 measurement is a reported diagnostic (the gated one is
    # the metric CRS difference below): the union of 400+ reprojected cells
    # can hit a GEOS topology exception on a degenerate configuration — the
    # step never fails on it, the diagnostic is then reported as unmeasured.
    try:
        gates["diff_union_km2_4326"] = _fetch_one(
            con,
            """
            SELECT round((
                       ST_Area_Spheroid(ST_Difference(
                           (SELECT ST_Union_Agg(geom) FROM pp_cells),
                           (SELECT g FROM pp_emprise)))
                     + ST_Area_Spheroid(ST_Difference(
                           (SELECT g FROM pp_emprise),
                           (SELECT ST_Union_Agg(geom) FROM pp_cells)))
                   ) / 1e6, 9)
            """,
        )[0]
    except duckdb.Error as e:
        logger.warning(
            f"EPSG:4326 union diagnostic failed (topology exception): {e} — "
            "reported as unmeasured (the metric CRS gate below is the "
            "gated one)"
        )
        gates["diff_union_km2_4326"] = None
    gates["diff_union_m2_metric"] = _fetch_one(
        con,
        """
        SELECT round(
                   ST_Area(ST_Difference(
                       (SELECT g_m FROM pp_emprise_m),
                       (SELECT ST_Union_Agg(geom_m) FROM pp_cells_m)))
                 + ST_Area(ST_Difference(
                       (SELECT ST_Union_Agg(geom_m) FROM pp_cells_m),
                       (SELECT g_m FROM pp_emprise_m))),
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
            FROM pp_cells_m a
            JOIN pp_cells_m b ON a.insee_code < b.insee_code
        )
        SELECT count(*) FILTER (WHERE overlap_m2 > 1.0),
               round(max(overlap_m2), 6)
        FROM pairs
        """,
    )
    gates["paires_chevauchantes"], gates["chevauchement_max_m2"] = overlaps

    # Pass/fail of each gate. The union gate is measured in the computation
    # CRS of the spec, where the partition is exact by construction: the
    # EPSG:4326 difference is a projection round-trip artifact (the clipped
    # vertices reproject onto a piecewise-linear image of the emprise
    # boundary — microscopic slivers along the border), reported, not gated.
    checks = {
        "une_entite_par_graine": gates["n_cells"] == gates["n_seeds"],
        "geometries_valides": gates["invalid_4326"] == 0
        and gates["invalid_metric"] == 0,
        "aucune_cellle_vide": gates["empty_cells"] == 0,
        "graines_couvertes": gates["seeds_non_couverts"] == 0,
        "union_egale_emprise": gates["diff_union_m2_metric"]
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
    spec: ProtectoratePartitionSpec,
    duckdb_connection: duckdb.DuckDBPyConnection,
    codes_hors_cog: set[str],
) -> list[dict[str, Any]]:
    """Per-entity quality rows (one dict per seed code) for the quality
    report: attributes, cell area, nearest-neighbour seed distance and the
    human-validation flags."""
    con = duckdb_connection

    con.execute(
        """
        CREATE OR REPLACE TEMPORARY TABLE pp_voisins AS
        SELECT a.insee_code,
               min(ST_Distance(a.g_m, b.g_m)) / 1000.0 AS dist_km
        FROM pp_seeds_m a
        JOIN pp_seeds_m b ON a.insee_code <> b.insee_code
        GROUP BY a.insee_code
        """
    )
    con.execute(
        """
        CREATE OR REPLACE TEMPORARY TABLE pp_aire_emprise AS
        SELECT ST_Area_Spheroid(g) / 1e6 AS aire_km2 FROM pp_emprise
        """
    )

    rows = con.execute(
        f"""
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
                SELECT 1 FROM pp_seeds x WHERE x.insee_code = st.parent_code
            )) AS {spec.quality_parent_flag_column},
            s.confiance AS confiance_graine,
            s.remarque AS remarque_graine,
            st.confiance AS confiance_statut,
            st.preuve AS preuve_statut,
            st.notes AS notes_statut,
            round(ST_Area_Spheroid(c.geom) / 1e6, 3) AS aire_cellule_km2,
            round(100.0 * ST_Area_Spheroid(c.geom) / 1e6
                  / (SELECT aire_km2 FROM pp_aire_emprise), 3) AS part_emprise_pct,
            round(v.dist_km, 2) AS distance_voisine_km
        FROM pp_cells c
        LEFT JOIN pp_seeds s ON s.insee_code = c.insee_code
        LEFT JOIN pp_statuts st ON st.insee_code = c.insee_code
        LEFT JOIN pp_voisins v ON v.insee_code = c.insee_code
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
        spec.quality_parent_flag_column,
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
        if row["insee_code"] in spec.discordance_codes:
            motifs.append(spec.discordance_codes[row["insee_code"]])
        if row["insee_code"] in codes_hors_cog:
            motifs.append("absent du COG courant (étape 01)")
        row["a_valider"] = bool(motifs)
        row["motifs_a_valider"] = " ; ".join(motifs)

    return quality_rows


def _write_quality_report(
    spec: ProtectoratePartitionSpec,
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
        spec.quality_parent_flag_column,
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
                    spec.quality_parent_flag_column: row[
                        spec.quality_parent_flag_column
                    ],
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
    spec: ProtectoratePartitionSpec,
    duckdb_connection: duckdb.DuckDBPyConnection,
) -> list[tuple[Any, ...]]:
    """Per-historical-region summary: entity count, territoire count, cell
    area."""
    return duckdb_connection.execute(
        f"""
        SELECT st.region_code,
               st.region_nom,
               count(*) AS nb_entites,
               count(*) FILTER (WHERE st.niveau = '{spec.region_territoire_level}')
                   AS nb_territoires,
               CAST(round(sum(ST_Area_Spheroid(c.geom)) / 1e6) AS BIGINT)
                   AS aire_km2
        FROM pp_cells c
        JOIN pp_statuts st ON st.insee_code = c.insee_code
        GROUP BY st.region_code, st.region_nom
        ORDER BY st.region_code
        """
    ).fetchall()


# ---------------------------------------------------------------------------
# Outputs
# ---------------------------------------------------------------------------


def _fetch_container_geojson(
    spec: ProtectoratePartitionSpec,
    duckdb_connection: duckdb.DuckDBPyConnection,
    container: ContainerEntity,
) -> str | None:
    """GeoJSON of a container entity geometry (the emprise for the COM
    containers, the union of the member cells — in the computation CRS,
    then reprojected — for the ``union_cells`` containers), or ``None``
    when the source is empty (a ``union_cells`` container without any
    cell — the writer skips the feature with a warning)."""
    if container.geometry_kind == "emprise":
        return _fetch_one(
            duckdb_connection, "SELECT ST_AsGeoJSON(g) FROM pp_emprise"
        )[0]
    return _fetch_one(
        duckdb_connection,
        f"""
        SELECT ST_AsGeoJSON(
                   ST_Transform(
                       (SELECT ST_Union_Agg(c.geom_m)
                        FROM pp_cells_m c
                        JOIN pp_statuts st ON st.insee_code = c.insee_code
                        WHERE st.parent_code = {_sql_literal(container.insee_code)}),
                       '{spec.metric_crs}', '{EXCHANGE_CRS}'
                   )
               )
        """,
    )[0]


def _write_partition_geojson(
    spec: ProtectoratePartitionSpec,
    duckdb_connection: duckdb.DuckDBPyConnection,
    output_dir: Path,
    seeds_by_code: dict[str, dict[str, str]],
    statuts_by_code: dict[str, dict[str, str]],
    needs_review_codes: set[str],
) -> int:
    """Write ``<output_basename>.geojson``: the seed entities + the COM
    (emprise). Returns the feature count."""
    con = duckdb_connection

    features: list[dict[str, Any]] = []
    cell_rows = con.execute(
        """
        SELECT c.insee_code, ST_AsGeoJSON(c.geom)
        FROM pp_cells c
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
                    "start_date": spec.start_date.isoformat(),
                    "end_date": spec.end_date.isoformat(),
                    "region_code": statut.get("region_code"),
                    "region_nom": statut.get("region_nom"),
                    "statut_1942": statut.get("statut_1942"),
                    "niveau": statut.get("niveau"),
                    "parent_code": statut.get("parent_code"),
                    "parent_nom": statut.get("parent_nom"),
                    "geometry_source": spec.geometry_source,
                    "confiance_graine": seed.get("confiance"),
                    "confiance_statut": statut.get("confiance"),
                    "needs_review": insee_code in needs_review_codes,
                },
                "geometry": json.loads(geojson),
            }
        )

    for container in spec.containers:
        container_geojson = _fetch_container_geojson(spec, con, container)
        if container_geojson is None:
            logger.warning(
                f"Container {container.insee_code}: no geometry "
                f"({container.geometry_kind} source is empty) — the feature "
                "is skipped"
            )
            continue
        features.append(
            {
                "type": "Feature",
                "properties": {
                    "insee_code": container.insee_code,
                    "label": container.label,
                    "start_date": spec.start_date.isoformat(),
                    "end_date": spec.end_date.isoformat(),
                    "region_code": container.region_code,
                    "region_nom": container.region_nom,
                    "statut_1942": None,
                    "niveau": None,
                    "parent_code": None,
                    "parent_nom": None,
                    "geometry_source": spec.geometry_source,
                    "confiance_graine": None,
                    "confiance_statut": None,
                    "needs_review": True,
                    "notes": container.notes,
                },
                "geometry": json.loads(container_geojson),
            }
        )

    output_path = output_dir / f"{spec.output_basename}.geojson"
    with open(output_path, "w", encoding="utf-8") as geojson_file:
        json.dump(
            {"type": "FeatureCollection", "features": features},
            geojson_file,
            ensure_ascii=False,
        )
    logger.info(f"Partition written to {output_path} ({len(features)} features)")
    return len(features)


def _write_partition_parquet(
    spec: ProtectoratePartitionSpec,
    duckdb_connection: duckdb.DuckDBPyConnection,
    output_dir: Path,
    needs_review_codes: set[str],
) -> None:
    """Write ``<output_basename>.parquet`` (GeoParquet): the seed entities
    + the container entities (the COM = emprise, the départements), with
    the historical attributes and provenance."""
    con = duckdb_connection
    output_path = output_dir / f"{spec.output_basename}.parquet"
    needs_review_expr = (
        f"c.insee_code IN ({_sql_string_list(needs_review_codes)})"
        if needs_review_codes
        else "FALSE"
    )
    container_selects: list[str] = []
    for container in spec.containers:
        if container.geometry_kind == "emprise":
            geometry_expr = "(SELECT g FROM pp_emprise)"
        else:
            geometry_expr = (
                "(SELECT ST_Transform("
                "(SELECT ST_Union_Agg(c.geom_m) "
                "FROM pp_cells_m c "
                "JOIN pp_statuts st ON st.insee_code = c.insee_code "
                f"WHERE st.parent_code = {_sql_literal(container.insee_code)}), "
                f"'{spec.metric_crs}', '{EXCHANGE_CRS}'))"
            )
        container_selects.append(
            f"""
            SELECT
                {_sql_literal(container.insee_code)},
                {_sql_literal(container.label)},
                DATE '{spec.start_date.isoformat()}',
                DATE '{spec.end_date.isoformat()}',
                {_sql_literal(container.region_code)},
                {_sql_literal(container.region_nom)},
                NULL, NULL, NULL, NULL,
                NULL, NULL, TRUE,
                {_sql_literal(container.notes)},
                {_sql_literal(spec.geometry_source)},
                {geometry_expr}
            """
        )
    containers_sql = "\n            UNION ALL\n".join(container_selects)
    con.execute(
        f"""
        COPY (
            SELECT
                c.insee_code AS insee_code,
                s.label AS label,
                DATE '{spec.start_date.isoformat()}' AS start_date,
                DATE '{spec.end_date.isoformat()}' AS end_date,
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
                '{spec.geometry_source}' AS geometry_source,
                c.geom AS geometry
            FROM pp_cells c
            LEFT JOIN pp_seeds s ON s.insee_code = c.insee_code
            LEFT JOIN pp_statuts st ON st.insee_code = c.insee_code
            UNION ALL
            {containers_sql}
        )
        TO '{output_path.resolve()!s}' (FORMAT PARQUET)
        """
    )
    count = _fetch_one(
        con, f"SELECT count(*) FROM read_parquet('{output_path.resolve()!s}')"
    )[0]
    logger.info(f"Partition written to {output_path} ({count} rows, GeoParquet)")


def _write_apercu(
    spec: ProtectoratePartitionSpec,
    duckdb_connection: duckdb.DuckDBPyConnection,
    output_dir: Path,
) -> None:
    """Write ``apercu.png``: the partition colored by historical region, the
    emprise outline and the seed points. matplotlib is optional — the
    preview is skipped (with a log) when it cannot be imported."""
    try:
        import matplotlib  # pyright: ignore[reportMissingImports]

        matplotlib.use("Agg")
        import matplotlib.pyplot as plt  # pyright: ignore[reportMissingImports]
        from matplotlib.collections import (  # pyright: ignore[reportMissingImports]
            PatchCollection,
        )
        from matplotlib.patches import Polygon as MplPolygon  # pyright: ignore[reportMissingImports]
        from matplotlib.patches import Rectangle  # pyright: ignore[reportMissingImports]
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
        FROM pp_cells c
        LEFT JOIN pp_statuts st ON st.insee_code = c.insee_code
        """
    ).fetchall()
    emprise_geojson = _fetch_one(con, "SELECT ST_AsGeoJSON(g) FROM pp_emprise")[0]
    seed_rows = con.execute(
        "SELECT lon, lat FROM pp_seeds WHERE lon IS NOT NULL AND lat IS NOT NULL"
    ).fetchall()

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
            facecolor=spec.region_colors.get(region, "#999999"),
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
            "SELECT DISTINCT region_code, region_nom FROM pp_statuts"
        ).fetchall()
    }
    handles = [
        Rectangle(
            (0, 0),
            1,
            1,
            facecolor=spec.region_colors.get(region, "#999999"),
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
    axes.set_title(spec.apercu_title)
    axes.set_xlabel("longitude")
    axes.set_ylabel("latitude")

    output_path = output_dir / "apercu.png"
    figure.tight_layout()
    figure.savefig(output_path, dpi=150)
    plt.close(figure)
    logger.info(f"Preview written to {output_path}")


def _write_rapport(
    spec: ProtectoratePartitionSpec,
    output_dir: Path,
    emprise_stats: dict[str, Any],
    exclusions_rows: list[tuple[str, str, int]],
    gates: dict[str, Any],
    quality_rows: list[dict[str, Any]],
    region_summary: list[tuple[Any, ...]],
    n_features: int,
    ring_pairs: list[tuple[str, str, float]],
    n_repaired_4326: int,
    codes_hors_cog: list[str],
    cog_cross_check: bool,
) -> None:
    """Write ``rapport.md``: method, sources, documented hypotheses,
    measured gates and the list of cases needing human validation. The
    method sections are generic; the country narrative comes from the
    spec fields."""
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
            if row["parent_code"] and not row[spec.quality_parent_flag_column]
        }
    )

    n_seeds = gates["n_seeds"]
    lines: list[str] = []
    lines.append(spec.rapport_title)
    lines.append("")
    lines.append(spec.rapport_intro)
    lines.append("")
    lines.append("![Aperçu](apercu.png)")
    lines.append("")
    lines.append("## 1. Méthode")
    lines.append("")
    lines.extend(spec.rapport_method)
    lines.append("")
    lines.append("## 2. Sources et licences")
    lines.append("")
    lines.append("| Source | Usage | Licence |")
    lines.append("|---|---|---|")
    for source, usage, licence in spec.rapport_sources:
        lines.append(f"| {source} | {usage} | {licence} |")
    lines.append("")
    lines.append(f"## 3. {spec.emprise_section_title}")
    lines.append("")
    if exclusions_rows:
        lines.append(
            f"Emprise : **{emprise_stats['aire_km2']:,} km²** (sphéroïde) — "
            f"{spec.emprise_base_label} {emprise_stats['aire_adm0_km2']:,} km² "
            f"moins {emprise_stats['aire_retranchee_km2']:,} km² retranchés. "
            f"Géométrie : {emprise_stats['nb_geometries']} partie(s), "
            f"valide OGC = {emprise_stats['is_valid']}, "
            f"bbox lon/lat {emprise_stats['bbox']}. Graines hors emprise : "
            f"{emprise_stats['seed_hors_emprise'] or 'aucune'}."
        )
    else:
        lines.append(
            f"Emprise : **{emprise_stats['aire_km2']:,} km²** (sphéroïde) — "
            f"{spec.emprise_base_label} (geoBoundaries ADM0) sans aucun "
            f"retranchement documenté. Géométrie : "
            f"{emprise_stats['nb_geometries']} partie(s), "
            f"valide OGC = {emprise_stats['is_valid']}, "
            f"bbox lon/lat {emprise_stats['bbox']}. Graines hors emprise : "
            f"{emprise_stats['seed_hors_emprise'] or 'aucune'}."
        )
    lines.append("")
    if exclusions_rows:
        lines.append("| Motif d'exclusion | Confiance | Aire (km²) |")
        lines.append("|---|---|---|")
        for motif, confiance, aire_km2 in exclusions_rows:
            lines.append(f"| {motif} | {confiance} | {aire_km2:,} |")
    else:
        lines.append(spec.no_exclusion_note)
    lines.append("")
    if spec.kept_shapes:
        lines.append(
            "Provinces **conservées** volontairement (hors liste d'exclusion de la méthode) :"
        )
        for name, raison in spec.kept_shapes.items():
            lines.append(f"- {name} — {raison}")
        lines.append("")
    lines.append("**Hypothèses et défauts connus (validation humaine recommandée)** :")
    lines.append("")
    for hypothesis in spec.rapport_hypotheses:
        lines.append(f"- {hypothesis}")
    lines.append("")
    lines.append(f"## 4. {spec.hierarchy_section_title}")
    lines.append("")
    lines.append("| Région | Entités | Territoires | Aire cellules (km²) |")
    lines.append("|---|---|---|---|")
    for region_code, region_nom, nb_entites, nb_territoires, aire_km2 in region_summary:
        lines.append(
            f"| {region_code} — {region_nom} | {nb_entites} | {nb_territoires} | {aire_km2:,} |"
        )
    lines.append("")
    lines.append(spec.rapport_hierarchy_note(parents_hors))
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
        f"invalides {spec.metric_crs[5:]} : {gates.get('invalid_metric')} | "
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
        f"| Union = emprise en {spec.metric_crs} (< {GATE_AREA_TOLERANCE_KM2 * 1e6:.0f} m²) — porte bloquante | "
        f"diff : {gates.get('diff_union_m2_metric')} m² | "
        f"{_mark(checks.get('union_egale_emprise', False))} |"
    )
    diff_4326 = gates.get("diff_union_km2_4326")
    diff_4326_text = (
        f"{diff_4326} km²" if diff_4326 is not None else "non mesuré"
    )
    lines.append(
        "| Aller-retour de projection en EPSG:4326 (information, non bloquant) | "
        f"diff : {diff_4326_text} — artefact de discrétisation : "
        f"les sommets recadrés en {spec.metric_crs[5:]} se reprojetent sur une image polylinéaire de la bordure de "
        "l'emprise, d'où des lambeaux microscopiques le long de la frontière | — |"
    )
    if n_repaired_4326:
        lines.append(
            f"| Géométries EPSG:4326 réparées (ST_MakeValid) | "
            f"{n_repaired_4326} cellule(s) réparée(s) après reprojection "
            f"(artefact d'arrondi ; la géométrie exacte est la "
            f"{spec.metric_crs[5:]}) | — |"
        )
    lines.append(
        f"| Cellules disjonctes (< {GATE_OVERLAP_TOLERANCE_M2} m²/paire) | paires en chevauchement : "
        f"{gates.get('paires_chevauchantes')}, chevauchement max : "
        f"{gates.get('chevauchement_max_m2')} m² | {_mark(checks.get('cells_disjonctes', False))} |"
    )
    ring_config = spec.ring_pairs
    if ring_config is not None and gates.get("ring_pairs"):
        lines.append(
            f"| Communes mixtes entourées (anneaux, information) | "
            f"{gates['ring_pairs']} paires (seuil d'appariement "
            f"{ring_config.threshold_m / 1000:g} km, cœur urbain "
            f"{ring_config.core_radius_m / 1000:g} km) ; graines mixtes dans "
            f"le cœur du partenaire : {gates.get('ring_seeds_dans_core')} | — |"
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
        + f". Confiances des statuts {spec.statut_period_label} : "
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
            f"**Contrôle croisé COG** : les {n_seeds} codes de graine sont tous "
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
    ring_config = spec.ring_pairs
    if ring_pairs and ring_config is not None:
        labels = {row["insee_code"]: row["label"] for row in quality_rows}
        lines.append(
            f"**Périphéries — communes mixtes entourées** : {len(ring_pairs)} "
            "paires (règle de distance validée par l'utilisateur : seuil "
            f"{ring_config.threshold_m / 1000:g} km). La commune de plein "
            f"exercice conserve le cœur urbain (disque de rayon "
            f"{ring_config.core_radius_m / 1000:g} km) ; la commune mixte "
            "reçoit l'anneau — la cellule voronoï du partenaire moins le "
            "disque, jusqu'à la frontière voronoïenne naturelle. La graine "
            "de la commune mixte (centres annotés au même point) est par "
            "construction dans le disque du partenaire : la porte « graines "
            "couvertes » la vérifie sur la cellule du partenaire."
        )
        lines.append("")
        lines.append(
            "| Commune mixte (anneau) | Commune de plein exercice (disque) "
            "| Distance (m) |"
        )
        lines.append("|---|---|---|")
        for mixte_code, full_code, dist_m in ring_pairs:
            lines.append(
                f"| {mixte_code} — {labels.get(mixte_code, '?')} "
                f"| {full_code} — {labels.get(full_code, '?')} "
                f"| {dist_m:.0f} |"
            )
        lines.append("")
    if spec.discordance_codes:
        lines.append(
            "Discordance maintenue : "
            + " ; ".join(
                f"`{code}` — {note}" for code, note in spec.discordance_codes.items()
            )
            + f". {spec.com_followup_note}"
        )
    else:
        lines.append(f"Aucune discordance COG connue. {spec.com_followup_note}")
    lines.append("")
    lines.append("## 7. Fichiers produits")
    lines.append("")
    emprise_container = next(
        (c for c in spec.containers if c.geometry_kind == "emprise"), None
    )
    if emprise_container is not None:
        container_desc = f"COM {emprise_container.insee_code} = emprise"
    else:
        container_codes = "/".join(c.insee_code for c in spec.containers)
        container_desc = (
            f"{len(spec.containers)} entités conteneur {container_codes} "
            "(union de leurs cellules)"
        )
    lines.append(
        f"- `{spec.output_basename}.geojson` / `.parquet` — {n_features} entités "
        f"({n_seeds} communes + {container_desc}), EPSG:4326, "
        f"`geometry_source = {spec.geometry_source}` ; le Parquet est enregistré "
        f"dans le registre sous `{spec.output_registry_key}`"
    )
    if emprise_container is not None:
        lines.append(
            f"- `{spec.emprise_filename}` — emprise du protectorat "
            f"(géométrie de la COM {emprise_container.insee_code})"
        )
    else:
        lines.append(
            f"- `{spec.emprise_filename}` — emprise : {spec.emprise_base_label} "
            f"(geoBoundaries {spec.geoboundaries_levels[0]} tel quel)"
        )
    lines.append(
        "- `emprise_exclusions.csv` — motif, confiance et aire de chaque retranchement"
    )
    lines.append(
        "- `rapport_qualite.csv` — qualité par entité (attributs, aire, voisins, drapeaux)"
    )
    lines.append(
        f"- `apercu.png` — carte de la partition par région "
        f"{spec.statut_period_label}"
    )
    lines.append("- `rapport.md` — ce rapport")
    lines.append("")
    lines.append("## 8. Reproduction")
    lines.append("")
    spatial_functions = (
        "`ST_VoronoiDiagram`, `ST_Dump`, `ST_Intersection`, `ST_Transform`, "
        "`ST_Area_Spheroid`"
    )
    if ring_pairs:
        spatial_functions += ", `ST_Buffer`, `ST_Difference`, `ST_Union_Agg`"
    lines.append(
        f"Étape {spec.step_number} du pipeline (`geo_data_collector`, répertoire "
        f"`{output_dir.name}/`) — aucune dépendance nouvelle : DuckDB 2.0 + "
        f"extension spatial uniquement ({spatial_functions}). Entrées : "
        f"`{spec.curated_dir_relp}/{spec.seeds_filename}`, "
        f"`{spec.curated_dir_relp}/{spec.statuts_filename}` (config curated), "
        f"les tables geoBoundaries {spec.geoboundaries_levels_label} (Parquet) "
        "enregistrées par l'étape 10 `download_geoboundaries_data` "
        "(registre `current_stored_data`), et la table `insee_communes` de "
        "l'étape 01 (contrôle croisé des codes de graines). L'étape n'échoue "
        "jamais : une entrée manquante ou une porte en échec est tracée en "
        "erreur et le pipeline continue."
    )
    lines.append("")

    rapport_path = output_dir / "rapport.md"
    with open(rapport_path, "w", encoding="utf-8") as rapport_file:
        rapport_file.write("\n".join(lines))
    logger.info(f"Report written to {rapport_path}")


# ---------------------------------------------------------------------------
# Step orchestration
# ---------------------------------------------------------------------------


def run_protectorate_partition(
    spec: ProtectoratePartitionSpec,
    duckdb_connection: duckdb.DuckDBPyConnection,
    current_stored_data: InfoCurrentStoredData,
    output_dir: Path,
    seeds_dir: Path | None = None,
) -> None:
    """Run one protectorate partition step with the given spec (see the
    module docstring). Never fails the run: every failure is logged and,
    when possible, the outputs are still written with loud warnings.

    Args:
        spec: Country constants and narrative of the partition.
        duckdb_connection: Active DuckDB connection with the spatial
            extension loaded.
        current_stored_data: Registry of the currently stored datasets —
            reads the geoBoundaries boundary tables (step 10,
            ``download_geoboundaries_data``) and the step-01 INSEE COG
            communes (cross-check of the seed codes), and registers the
            output GeoParquet.
        output_dir: Directory of the step outputs (``NN_processing``).
        seeds_dir: Directory holding the curated phase-0 inputs
            (``seeds.csv``, the status table). Defaults to the repository
            ``spec.curated_dir_relp``.
    """
    step = f"Step {spec.step_number}"
    output_dir.mkdir(parents=True, exist_ok=True)
    curated_dir = (
        seeds_dir
        if seeds_dir is not None
        else DEFAULT_REPO_ROOT / spec.curated_dir_relp
    )

    seeds_path = curated_dir / spec.seeds_filename
    statuts_path = curated_dir / spec.statuts_filename
    for path in (seeds_path, statuts_path):
        if not path.is_file():
            raise FileNotFoundError(
                f"{step} input not found: {path} — the {spec.country_en} "
                "protectorate partition needs the phase-0 seeds and the "
                f"{spec.statut_period_label} status table"
            )

    seeds = _read_csv_rows(seeds_path)
    statuts = _read_csv_rows(statuts_path)
    logger.info(
        f"{step} inputs: {len(seeds)} seeds ({seeds_path.name}), "
        f"{len(statuts)} {spec.statut_period_label} statuses "
        f"({statuts_path.name})"
    )
    if len(seeds) != spec.expected_seed_count:
        logger.warning(
            f"Expected {spec.expected_seed_count} seeds (the COG {spec.iso3} "
            f"codes), got {len(seeds)}"
        )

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

    _load_inputs(spec, duckdb_connection, seeds, statuts)

    _load_geoboundaries_tables(spec, duckdb_connection, current_stored_data)

    emprise = _build_emprise(spec, duckdb_connection)
    emprise_stats = emprise["stats"]
    logger.info(
        f"Emprise: {emprise_stats['aire_km2']:,} km², "
        f"{emprise_stats['nb_geometries']} geometry part(s), "
        f"valid={emprise_stats['is_valid']}, "
        f"seeds outside={emprise_stats['seed_hors_emprise'] or 'none'}"
    )
    _write_emprise_outputs(spec, duckdb_connection, output_dir, emprise["exclusions"])

    ring_pairs, n_repaired_4326 = _partition(spec, duckdb_connection)
    gates = _run_gates(duckdb_connection)
    write_partition_gates(
        output_dir,
        checks=gates["checks"],
        curated_dir=DEFAULT_REPO_ROOT / spec.curated_dir_relp,
        spec_identity={
            "step": spec.step_number,
            "iso3": spec.iso3,
            "start_date": spec.start_date.isoformat(),
            "end_date": spec.end_date.isoformat(),
            "metric_crs": spec.metric_crs,
            "output_registry_key": spec.output_registry_key,
            "seeds_filename": spec.seeds_filename,
            "statuts_filename": spec.statuts_filename,
        },
    )

    quality_rows = _fetch_quality_rows(spec, duckdb_connection, set(codes_hors_cog))
    _write_quality_report(spec, output_dir, quality_rows)
    region_summary = _fetch_region_summary(spec, duckdb_connection)

    # Single source of truth for the human-validation flags: the quality
    # rows (a_valider) also drive needs_review in the geojson/parquet.
    needs_review_codes = {row["insee_code"] for row in quality_rows if row["a_valider"]}

    n_features = _write_partition_geojson(
        duckdb_connection=duckdb_connection,
        spec=spec,
        output_dir=output_dir,
        seeds_by_code=seeds_by_code,
        statuts_by_code=statuts_by_code,
        needs_review_codes=needs_review_codes,
    )
    _write_partition_parquet(
        spec=spec,
        duckdb_connection=duckdb_connection,
        output_dir=output_dir,
        needs_review_codes=needs_review_codes,
    )
    _register_output(spec, current_stored_data, output_dir)
    _write_apercu(spec, duckdb_connection, output_dir)
    _write_rapport(
        spec,
        output_dir,
        emprise_stats,
        emprise["exclusions"],
        gates,
        quality_rows,
        region_summary,
        n_features,
        ring_pairs,
        n_repaired_4326,
        codes_hors_cog,
        cog_codes is not None,
    )

    failed = [name for name, passed in gates["checks"].items() if not passed]
    if failed:
        logger.warning(
            f"{step} done with {len(failed)} gate(s) in failure: {failed} — "
            f"see {output_dir / 'rapport.md'}"
        )
    else:
        logger.info(
            f"{step} done: {n_features} entities ({len(seeds)} communes + "
            f"{len(spec.containers)} container(s)), all blocking gates passed"
        )
