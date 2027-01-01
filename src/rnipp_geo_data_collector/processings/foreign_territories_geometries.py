"""Step 15 — contours of the foreign countries and territories (the ``pays``
and ``territoires`` registries of the COG, 508 rows, 1943-01-01 → present).

The COG ``pays`` and ``territoires`` registries list the foreign countries
and territories referenced by the INSEE nomenclature (343 ``pays`` rows +
165 ``territoires`` rows, unchanged since step 01). This step builds an
**approximate, documented** contour for each of the 404 rows that carry a
geometry source in the curated spec — the 104 ``none`` rows (no reliable
source found) stay without geometry. The contours are a **standalone
deliverable** (the partition ``pays_et_territoires_etrangers_1943_current``):
unlike the Morocco / Tunisia / Algeria / former-colonies partitions, they are
**not** written directly into the chain tables — the ``pays`` /
``territoires`` registries are identity CSVs without a geometry column. The
partition supplies candidates to step-16 resolution and is materialised only
after validation in step 18.

The method is the one validated through the dedicated IHM (sidecar
``config/external/foreign_territories/foreign_territories_review.json``): an
approximation is **documented, never invented** — every entity carries its
``geometry_source``, its confidence and a ``needs_review`` flag when the
source is rough or user-arbitrated.

The step is **data-driven** from the curated spec
``config/external/foreign_territories/entites.csv`` (one row per registry
row: identity, family, territory, builder and builder parameters, source,
confidence, review flag, approximation notes). Five builders:

- ``geoboundaries_adm0`` (211 rows) — the current geoBoundaries ADM0 boundary
  as-is (the step-10 tables; the border is unchanged for the current
  countries), no computation;
- ``cshapes_span`` (175 rows) — the CShapes 2.1 historical span of the entity
  (frozen asset ``cshapes_spans.geojson``, 125 spans shared by the 175 rows:
  several registry rows reuse the same span);
- ``ohm_relation`` (16 rows) — the OpenHistoricalMap relation geometry
  (frozen asset ``ohm_relations.geojson``, full resolution, the Borneo 1946
  union is pre-computed at freeze time);
- ``osm_relation`` (1 row) — the OpenStreetMap relation geometry (same
  asset, ``geometry_source`` ``osm``: the HK SAR 913110 —
  honesty over unifying: an OSM relation is not an OHM one);
- ``curated`` (1 row) — the OSM contour validated in the chain: the Île des
  Faisans (99162) reuses the geometry of the chain row 981
  (``collectivites_outremer``, source ``osm``).

**Defensive chain cross-check** (soft): when the ``insee_pays`` /
``insee_territoire`` identity registries are registered, a spec row whose
``(insee_code, start_date)`` is absent from the registry of its ``famille``
is skipped (spec-drift guard). A missing or unreadable registry disables the
check (logged) — the step then runs on the spec alone.

**Never-fail per entity**: a missing geoBoundaries table, a missing curated
asset, a span / relation not found, a missing chain geometry or any
unexpected error skips the entity (logged, listed in ``rapport.md`` and in
the coverage CSV); the other entities are still written. When no entity at
all could be built, no output is written and the registry stays intact. A
global failure (unreadable or malformed spec) raises — ``main.py`` logs it
and the run continues; nothing is written and the registry is left intact.

Outputs (in the step directory ``15_processing``):
``pays_et_territoires_etrangers_1943_current.parquet`` (the partition — the
identity, provenance and geometry of the written rows),
``pays_et_territoires_etrangers_1943_current.geojson`` (final visual re-read
with the full provenance), ``foreign_territories_coverage.csv`` (one row per
spec row: status, reason, area) and ``rapport.md`` (method, sources and
licences, per-entity hypotheses, skips). The registry key
``foreign_territories_1943_current`` is added **last**, atomically.
"""

import csv
import json
import logging
from dataclasses import dataclass
from datetime import date
from pathlib import Path
from typing import Any

import duckdb

from ..acquisition.suppliers.geoboundaries.requests import geoboundaries_registry_key
from ..contours.validation import read_validated_entities, write_partition_gates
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
# Step identity
# ---------------------------------------------------------------------------

DEFAULT_REPO_ROOT = Path(__file__).resolve().parents[3]

EXCHANGE_CRS = "OGC:CRS84"

FOREIGN_TERRITORIES_REGISTRY_KEY = "foreign_territories_1943_current"
OUTPUT_BASENAME = "pays_et_territoires_etrangers_1943_current"

CURATED_DIR_RELPATH = Path("config/external/foreign_territories")
ENTITES_FILENAME = "entites.csv"
REVIEW_FILENAME = "foreign_territories_review.json"

# The two frozen curated assets (committed, full resolution).
CSHAPES_SPANS_FILENAME = "cshapes_spans.geojson"
OHM_RELATIONS_FILENAME = "ohm_relations.geojson"

# Identity registries of the defensive cross-check (famille → registry key).
# They are GeoCSVFileMetadata (identity CSVs, no geometry column): the check
# is an existence guard against spec drift, never a final-geometry target.
IDENTITY_REGISTRY_KEYS: dict[str, str] = {
    "pays": "insee_pays",
    "territoires": "insee_territoire",
}

# The chain table the ``curated`` builder reads (the Île des Faisans 99162
# reuses the OSM contour validated on the chain row 981).
CURATED_CHAIN_REGISTRY_KEY = "insee_collectivites_outremer"
CURATED_CHAIN_CODE = "981"

# GeoParquet schema of the partition output (the standalone deliverable:
# identity + full provenance + geometry).
OUTPUT_COLNAMES = [
    StringColumnDataType(name="insee_code"),
    StringColumnDataType(name="label"),
    DateColumnDataType(name="start_date", format="%Y-%m-%d"),
    DateColumnDataType(name="end_date", format="%Y-%m-%d"),
    StringColumnDataType(name="famille"),
    StringColumnDataType(name="territoire"),
    StringColumnDataType(name="builder"),
    StringColumnDataType(name="geometry_source"),
    StringColumnDataType(name="confiance"),
    BooleanColumnDataType(name="needs_review"),
    BooleanColumnDataType(name="validated"),
    StringColumnDataType(name="notes"),
    GeometryColumnDataType(name="geometry"),
]

# The builders (data-driven dispatch from the ``builder`` column of the spec).
BUILDERS: tuple[str, ...] = (
    "geoboundaries_adm0",
    "cshapes_span",
    "ohm_relation",
    "osm_relation",
    "curated",
    "none",
)

# Rapport family order (the ``famille`` column of the spec).
FAMILLE_ORDER: tuple[str, ...] = ("pays", "territoires")

# One-line method description per builder (rapport « Méthode » table).
BUILDER_METHODS: dict[str, str] = {
    "geoboundaries_adm0": (
        "contour ADM0 geoBoundaries tel quel (aucun calcul) — frontière "
        "actuelle du pays (étape 10)"
    ),
    "cshapes_span": (
        "span historique CShapes 2.1 gelé (asset ``cshapes_spans.geojson``, "
        "clé ``cshapes_cle``) — contour de l'entité pour sa période "
        "historique ; plusieurs lignes registry partagent le même span"
    ),
    "ohm_relation": (
        "géométrie de la relation OpenHistoricalMap gelée (asset "
        "``ohm_relations.geojson``, pleine résolution ; l'union Bornéo 1946 "
        "est pré-calculée au gel)"
    ),
    "osm_relation": (
        "géométrie de la relation OpenStreetMap gelée (même asset, "
        "``geometry_source`` ``osm``) — HK RAS 913110 "
        "(honnêteté plutôt qu'unification : une relation OSM n'est pas OHM)"
    ),
    "curated": (
        "contour OSM validé en chaîne — l'Île des Faisans (99162) réutilise "
        "la géométrie de la ligne chaîne 981 (``collectivites_outremer``, "
        "source ``osm``)"
    ),
    "none": (
        "aucune source de contour fiable trouvée — la ligne reste sans "
        "géométrie (104 lignes : groupements coloniaux, créances "
        "antarktiques, etc.)"
    ),
}

# Rapport sources table (source, utilisation, licence).
RAPPORT_SOURCES: tuple[tuple[str, str, str], ...] = (
    (
        (
            "geoBoundaries (étape 10 ``download_geoboundaries_data``) — "
            "ADM0 des 207 pays"
        ),
        "contours actuels (copies et parties, 211 lignes)",
        "ODbL",
    ),
    (
        "CShapes 2.1 (asset gelé ``cshapes_spans.geojson``, 125 spans)",
        "spans historiques (175 lignes)",
        "CC BY-NC-SA 4.0 — citation Schvitz et al. 2022",
    ),
    (
        ("OpenHistoricalMap (asset gelé ``ohm_relations.geojson``, 16 relations)"),
        "contours historiques OHM (Bornéo, Mandchoukouo, NDH, protectorats…)",
        "ODbL © OpenHistoricalMap contributors",
    ),
    (
        (
            "OpenStreetMap (relation 913110 HK RAS ; pays historiques 20275184 "
            "et 20275186 ; traits de côte ; contour chaîne 981 Île des Faisans)"
        ),
        (
            "HK RAS, Bohême et Moravie, rognage aux terres de Saint-Martin et des "
            "Chagos, Île des Faisans"
        ),
        "ODbL © OpenStreetMap contributors",
    ),
    (
        (
            "specs curées ``config/external/foreign_territories/`` + "
            "annotation IHM (sidecar ``foreign_territories_review.json``)"
        ),
        "affectations, arbitrages et approximations des 508 entités",
        "—",
    ),
)


# ---------------------------------------------------------------------------
# The curated spec (entites.csv — the single machine source of the step)
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class ForeignTerritoryEntity:
    """One row of ``entites.csv``: a registry row to fill and how to build it.

    ``parametres`` is the parsed JSON column (builder parameters: the CShapes
    span key, the OHM/OSM relation provenance, the curated chain reference).
    The remaining columns are the identity (INSEE code, label, period), the
    classification (family, territory), the source provenance
    (``geometry_source``, confidence, review flag, approximation notes)
    written to the partition output.
    """

    insee_code: str
    label: str
    start_date: str
    end_date: str
    famille: str
    territoire: str
    builder: str
    iso3: str
    asset: str
    parametres: dict[str, Any]
    geometry_source: str
    confiance: str
    needs_review: bool
    notes: str

    @property
    def cog_key(self) -> str:
        """The ``(code, start_date)`` key — the spec uniqueness and the join
        key of the OHM/OSM asset (``cog_key``) and of the IHM sidecar."""
        return f"{self.insee_code}|{self.start_date}"


def _parse_needs_review(value: str) -> bool:
    return str(value).strip().lower() in ("true", "1", "oui", "yes")


def _read_entities(curated_dir: Path) -> list[ForeignTerritoryEntity]:
    """Read and validate the curated spec (``entites.csv``). A spec error is
    a global failure (raised): the spec is a committed, developer-controlled
    artifact — a malformed one must never pass silently."""
    path = curated_dir / ENTITES_FILENAME
    if not path.is_file():
        raise FileNotFoundError(
            f"Step 15 curated spec not found: {path} (the foreign-territories "
            "curated inputs must be committed)"
        )
    entities: list[ForeignTerritoryEntity] = []
    seen: set[tuple[str, str]] = set()
    with open(path, mode="r", newline="", encoding="utf-8") as spec_file:
        for row in csv.DictReader(spec_file):
            entity = _entity_from_row(row)
            key = (entity.insee_code, entity.start_date)
            if key in seen:
                raise ValueError(f"Duplicate (insee_code, start_date) in {path}: {key}")
            seen.add(key)
            entities.append(entity)
    if not entities:
        raise ValueError(f"The foreign-territories spec {path} is empty")
    return entities


def _entity_from_row(row: dict[str, str]) -> ForeignTerritoryEntity:
    """One validated spec row (missing columns, unknown builder or missing
    builder parameters raise — the spec must stay machine-credible)."""
    insee_code = (row.get("insee_code") or "").strip()
    builder = (row.get("builder") or "").strip()
    if not insee_code or not builder:
        raise ValueError(f"Spec row without insee_code or builder: {row}")
    if builder not in BUILDERS:
        raise ValueError(f"Unknown builder '{builder}' (row {insee_code})")
    start_date = (row.get("start_date") or "").strip()
    end_date = (row.get("end_date") or "").strip()
    try:
        date.fromisoformat(start_date)
        if end_date:
            date.fromisoformat(end_date)
    except ValueError as e:
        raise ValueError(
            f"Row {insee_code}: invalid start_date/end_date "
            f"({start_date!r}/{end_date!r}, expected YYYY-MM-DD)"
        ) from e
    parametres_raw = (row.get("parametres") or "").strip()
    try:
        parametres: dict[str, Any] = (
            json.loads(parametres_raw) if parametres_raw else {}
        )
    except json.JSONDecodeError as e:
        raise ValueError(f"Row {insee_code}: parametres is not valid JSON") from e
    iso3 = (row.get("iso3") or "").strip()
    asset = (row.get("asset") or "").strip()
    # Per-builder parameter checks (the builders read exactly these).
    if builder == "geoboundaries_adm0" and not iso3:
        raise ValueError(f"Row {insee_code} (geoboundaries_adm0): missing iso3")
    if builder == "cshapes_span":
        if not parametres.get("cshapes_cle"):
            raise ValueError(
                f"Row {insee_code} (cshapes_span): parametres.cshapes_cle required"
            )
        if not asset:
            raise ValueError(f"Row {insee_code} (cshapes_span): asset required")
    if builder in ("ohm_relation", "osm_relation") and not asset:
        raise ValueError(f"Row {insee_code} ({builder}): asset required")
    return ForeignTerritoryEntity(
        insee_code=insee_code,
        label=(row.get("label") or "").strip(),
        start_date=start_date,
        end_date=end_date,
        famille=(row.get("famille") or "").strip(),
        territoire=(row.get("territoire") or "").strip(),
        builder=builder,
        iso3=iso3,
        asset=asset,
        parametres=parametres,
        geometry_source=(row.get("geometry_source") or "").strip(),
        confiance=(row.get("confiance") or "").strip(),
        needs_review=_parse_needs_review(row.get("needs_review", "")),
        notes=(row.get("notes") or "").strip(),
    )


# ---------------------------------------------------------------------------
# SQL helpers (local copies of the engine conventions — this module is
# autonomous by design)
# ---------------------------------------------------------------------------


def _sql_literal(value: str | None) -> str:
    """SQL literal of a developer-controlled constant (``None`` → ``NULL``;
    single quotes escaped — the labels carry apostrophes)."""
    if value is None:
        return "NULL"
    return "'" + value.replace("'", "''") + "'"


def _sql_string_list(values: Any) -> str:
    """SQL list of quoted single-quoted strings, sorted for a deterministic
    output (developer-controlled values; quotes escaped)."""
    return ", ".join(_sql_literal(str(value)) for value in sorted(values))


class _EntitySkip(Exception):
    """Reason an entity is skipped (never-fail per entity): logged, recorded
    in the coverage CSV and in ``rapport.md``, the other entities are still
    written."""


def _fetch_one(
    duckdb_connection: duckdb.DuckDBPyConnection,
    query: str,
) -> tuple[Any, ...]:
    """Execute a single-row query and return its row. A missing row means the
    query found nothing over a table this step just built (every query here
    is an aggregate or a one-row selection): a programming error, raised as a
    RuntimeError — the step's never-fail contract is handled by the caller,
    not swallowed here."""
    row = duckdb_connection.execute(query).fetchone()
    if row is None:
        raise RuntimeError(f"No result row for the query: {query.strip()[:120]}")
    return row


# ---------------------------------------------------------------------------
# Build context
# ---------------------------------------------------------------------------


@dataclass
class _BuildContext:
    """Shared temporary tables and readiness flags of the builders."""

    asset_tables: dict[str, str]
    """Curated asset file name → temporary table name (``ft_asset_*``).
    Missing files are absent (the builders skip with a reason)."""

    adm0_ready: bool = False
    """The geoBoundaries ADM0 table ``ft_adm0`` is built (at least one iso3)."""

    curated_geom: str | None = None
    """GeoJSON of the chain row 981 (the ``curated`` builder source); ``None``
    when the chain table or the row is missing (the entity skips)."""

    validated_keys: frozenset[str] = frozenset()
    """``code|start_date`` keys validated by a human in the review IHM."""

    identity_available: bool = False
    """The identity registries (``insee_pays`` / ``insee_territoire``) are
    loaded into ``ft_chain_identity`` — the defensive cross-check runs."""


# ---------------------------------------------------------------------------
# Input loading (all soft — a missing input skips the entities that need it)
# ---------------------------------------------------------------------------


def _load_chain_identity(
    duckdb_connection: duckdb.DuckDBPyConnection,
    current_stored_data: InfoCurrentStoredData,
) -> bool:
    """Register ``ft_chain_identity`` (``famille``, ``insee_code``,
    ``start_date``): the identity rows of the ``insee_pays`` /
    ``insee_territoire`` registries, the target of the defensive
    cross-check. Returns ``True`` when at least one registry is loaded (the
    check runs), ``False`` otherwise (the check is disabled, logged). A
    missing or unreadable registry never fails the step."""
    con = duckdb_connection
    selects: list[str] = []
    for famille, registry_key in IDENTITY_REGISTRY_KEYS.items():
        if registry_key not in current_stored_data.data:
            logger.warning(
                f"Identity registry '{registry_key}' is not registered — the "
                f"cross-check runs without the {famille} rows"
            )
            continue
        metadata = current_stored_data.get_data(key=registry_key)
        if not isinstance(metadata, GeoCSVFileMetadata) or not metadata.path.is_file():
            logger.warning(
                f"Identity registry '{registry_key}' has no usable CSV file — "
                f"the cross-check runs without the {famille} rows"
            )
            continue
        selects.append(
            f"""
            SELECT {_sql_literal(famille)} AS famille, insee_code, start_date
            FROM read_csv('{metadata.path.resolve()!s}', header = true,
                         delim = ',', all_varchar = true)
            """
        )
    if not selects:
        logger.warning(
            "No identity registry registered — the defensive cross-check is "
            "disabled (the step runs on the spec alone)"
        )
        return False
    con.execute(
        "CREATE OR REPLACE TEMPORARY TABLE ft_chain_identity AS "
        + " UNION ALL ".join(selects)
    )
    return True


def _required_adm0_iso3s(entities: list[ForeignTerritoryEntity]) -> set[str]:
    """The ISO3 codes whose ADM0 boundary the ``geoboundaries_adm0`` builder
    needs."""
    return {e.iso3 for e in entities if e.builder == "geoboundaries_adm0"}


def _load_adm0_table(
    duckdb_connection: duckdb.DuckDBPyConnection,
    current_stored_data: InfoCurrentStoredData,
    iso3s: set[str],
) -> None:
    """Register ``ft_adm0`` (``iso3``, ``g``): one unified ADM0 geometry per
    country (the geoBoundaries tables of step 10, registered by their
    registry key). A missing or unreadable country is logged and left out —
    the entities needing it are skipped at build time with a reason."""
    con = duckdb_connection
    selects: list[str] = []
    for iso3 in sorted(iso3s):
        key = geoboundaries_registry_key(iso3=iso3, level="ADM0")
        if key not in current_stored_data.data:
            logger.warning(
                f"geoBoundaries '{key}' is not registered — entities needing "
                f"the {iso3} ADM0 will be skipped"
            )
            continue
        metadata = current_stored_data.get_data(key=key)
        if (
            not isinstance(metadata, GeoParquetFileMetadata)
            or not metadata.path.is_file()
        ):
            logger.warning(
                f"geoBoundaries '{key}' has no usable GeoParquet file — "
                f"entities needing the {iso3} ADM0 will be skipped"
            )
            continue
        selects.append(
            f"""
            SELECT {_sql_literal(iso3)} AS iso3,
                   ST_Union_Agg(geometry) AS g
            FROM read_parquet('{metadata.path.resolve()!s}')
            """
        )
    if selects:
        con.execute(
            "CREATE OR REPLACE TEMPORARY TABLE ft_adm0 AS "
            + " UNION ALL ".join(selects)
        )
    else:
        con.execute(
            "CREATE OR REPLACE TEMPORARY TABLE ft_adm0 (iso3 VARCHAR, g GEOMETRY)"
        )


def _load_asset_tables(
    duckdb_connection: duckdb.DuckDBPyConnection,
    curated_dir: Path,
    filenames: list[str],
) -> dict[str, str]:
    """Register each existing curated asset as a temporary table
    ``ft_asset_<stem>`` (``g``, the geometry forced to EPSG:4326, plus the
    lookup keys). GeoJSON is read with ``read_json_auto`` (it parses the
    ``geometry`` member as a GEOMETRY and flattens the properties — the
    OHM/OSM asset carries array columns ``st_read`` would choke on). A
    missing file is logged and left out of the mapping — the entities
    referencing it are skipped at build time with a reason."""
    con = duckdb_connection
    tables: dict[str, str] = {}
    for filename in filenames:
        path = curated_dir / filename
        if not path.is_file():
            logger.warning(
                f"Curated asset '{filename}' not found in {curated_dir} — "
                "the entities referencing it will be skipped"
            )
            continue
        table = "ft_asset_" + Path(filename).stem.replace("-", "_")
        con.execute(
            f"""
            CREATE OR REPLACE TEMPORARY TABLE {table} AS
            SELECT *, ST_SetCRS(geometry, '{EXCHANGE_CRS}') AS g
            FROM read_json_auto('{path.resolve()!s}',
                                maximum_object_size := 300000000)
            """
        )
        tables[filename] = table
    return tables


def _load_curated_chain_geom(
    duckdb_connection: duckdb.DuckDBPyConnection,
    current_stored_data: InfoCurrentStoredData,
) -> str | None:
    """Load the curated Île des Faisans geometry without a final merge.

    Step 07 remains the first choice.  If that row has no geometry, an exact
    OSM candidate is accepted only when it is valid and unique; multiple
    candidates remain ambiguous and are never collapsed to the first one.
    """

    con = duckdb_connection
    row = None
    if CURATED_CHAIN_REGISTRY_KEY in current_stored_data.data:
        metadata = current_stored_data.get_data(key=CURATED_CHAIN_REGISTRY_KEY)
        if isinstance(metadata, GeoParquetFileMetadata) and metadata.path.is_file():
            row = con.execute(
                f"""
                SELECT ST_AsGeoJSON(geometry)
                FROM read_parquet('{metadata.path.resolve()!s}')
                WHERE insee_code = {_sql_literal(CURATED_CHAIN_CODE)}
                  AND geometry IS NOT NULL
                LIMIT 1
                """
            ).fetchone()
    if row is not None:
        return row[0]

    if "contour_candidates_osm" in current_stored_data.data:
        candidate_metadata = current_stored_data.get_data("contour_candidates_osm")
        if isinstance(candidate_metadata, GeoParquetFileMetadata) and candidate_metadata.path.is_file():
            rows = con.execute(
                f"""
                SELECT ST_AsGeoJSON(geometry)
                FROM read_parquet('{candidate_metadata.path.resolve()!s}')
                WHERE source_entity_key = {_sql_literal(CURATED_CHAIN_CODE)}
                  AND entity_type = 'collectivites_outremer'
                  AND match_method IN ('insee_code_exact', 'curated_element_exact', 'source_id_exact')
                  AND geometry IS NOT NULL
                  AND ST_IsValid(geometry)
                  AND NOT ST_IsEmpty(geometry)
                ORDER BY candidate_id
                """
            ).fetchall()
            if len(rows) == 1:
                return rows[0][0]
            if len(rows) > 1:
                logger.warning(
                    f"Chain row {CURATED_CHAIN_CODE} has multiple exact OSM "
                    "candidates — the curated entity will remain in review"
                )
                return None

    logger.warning(
        f"Chain row {CURATED_CHAIN_CODE} has no unique geometry in step 07 "
        "or exact OSM candidates — the curated entity will be skipped"
    )
    return None


# ---------------------------------------------------------------------------
# Per-entity builders
# ---------------------------------------------------------------------------


def _check_chain_row(
    con: duckdb.DuckDBPyConnection,
    entity: ForeignTerritoryEntity,
    context: _BuildContext,
) -> None:
    """The defensive chain cross-check (soft): when the identity registries
    are loaded, the ``(insee_code, start_date)`` row must exist in the
    registry of the entity's ``famille``. Raises ``_EntitySkip`` otherwise
    (spec drift; never-fail per entity). A disabled check (``False``) lets
    every entity through."""
    if not context.identity_available:
        return
    if entity.famille not in IDENTITY_REGISTRY_KEYS:
        raise _EntitySkip(
            f"famille inconnue '{entity.famille}' (attendu pays / territoires)"
        )
    row = con.execute(
        f"""
        SELECT count(*)
        FROM ft_chain_identity
        WHERE famille = {_sql_literal(entity.famille)}
          AND insee_code = {_sql_literal(entity.insee_code)}
          AND start_date = {_sql_literal(entity.start_date)}
        """
    ).fetchone()
    if row is None or not row[0]:
        raise _EntitySkip(
            f"ligne (code, période) absente de la chaîne "
            f"{IDENTITY_REGISTRY_KEYS[entity.famille]} (spec obsolète ?)"
        )


def _require_asset(context: _BuildContext, entity: ForeignTerritoryEntity) -> str:
    table = context.asset_tables.get(entity.asset)
    if table is None:
        raise _EntitySkip(f"asset '{entity.asset}' absent du dépôt")
    return table


def _parts_within_sql(source_sql: str, entity: ForeignTerritoryEntity) -> str:
    """Keep the parts of a country lying entirely in the listed extents.

    Used when the COG row is only an outlying part of a country (Ceuta and
    Melilla, the Azores and Madeira, eastern Thrace).  ``emprises`` lists
    ``[west, south, east, north]`` boxes and ``aire_min_km2`` optionally drops
    the smaller islets.
    """
    boxes = " OR ".join(
        f"(ST_XMin(p) >= {float(w)} AND ST_YMin(p) >= {float(s)} "
        f"AND ST_XMax(p) <= {float(e)} AND ST_YMax(p) <= {float(n)})"
        for w, s, e, n in entity.parametres["emprises"]
    )
    minimum = float(entity.parametres.get("aire_min_km2", 0))
    return f"""
        SELECT ST_Union_Agg(p) AS g
        FROM (SELECT UNNEST(ST_Dump(g)).geom AS p FROM ({source_sql}))
        WHERE ({boxes}) AND ST_Area_Spheroid(p) >= {minimum} * 1e6
    """


def _build_entity_geometry(
    con: duckdb.DuckDBPyConnection,
    entity: ForeignTerritoryEntity,
    context: _BuildContext,
) -> str:
    """Build the entity geometry, returned as GeoJSON. Raises ``_EntitySkip``
    (with the reason) whenever the entity cannot be built; any other error
    propagates to the per-entity never-fail catch."""
    builder = entity.builder

    if builder == "none":
        raise _EntitySkip("builder `none` — aucune source de contour fiable")

    if builder == "geoboundaries_adm0":
        if not context.adm0_ready:
            raise _EntitySkip("table ADM0 geoBoundaries indisponible")
        if not _fetch_one(
            con,
            f"SELECT count(*) FROM ft_adm0 WHERE iso3 = {_sql_literal(entity.iso3)}",
        )[0]:
            raise _EntitySkip(
                f"géométrie ADM0 {entity.iso3} indisponible (table "
                "geoBoundaries non enregistrée ou fichier manquant)"
            )
        sql = f"SELECT g FROM ft_adm0 WHERE iso3 = {_sql_literal(entity.iso3)}"
        if entity.parametres.get("emprises"):
            sql = _parts_within_sql(sql, entity)

    elif builder == "cshapes_span":
        table = _require_asset(context, entity)
        cle = str(entity.parametres["cshapes_cle"])
        if not _fetch_one(
            con, f"SELECT count(*) FROM {table} WHERE cle = {_sql_literal(cle)}"
        )[0]:
            raise _EntitySkip(f"clé CShapes « {cle} » absente de l'asset")
        # A few CShapes spans self-touch; the repaired copy covers the same area.
        sql = f"""
            SELECT CASE WHEN ST_IsValid(g) THEN g
                   ELSE ST_CollectionExtract(ST_MakeValid(g), 3) END AS g
            FROM {table} WHERE cle = {_sql_literal(cle)}
        """

    elif builder in ("ohm_relation", "osm_relation"):
        table = _require_asset(context, entity)
        if not _fetch_one(
            con,
            f"SELECT count(*) FROM {table} "
            f"WHERE cog_key = {_sql_literal(entity.cog_key)}",
        )[0]:
            raise _EntitySkip(
                f"ligne « {entity.cog_key} » absente de l'asset '{entity.asset}'"
            )
        sql = f"SELECT g FROM {table} WHERE cog_key = {_sql_literal(entity.cog_key)}"

    elif builder == "curated":
        if context.curated_geom is None:
            raise _EntitySkip(
                f"géométrie chaîne {CURATED_CHAIN_CODE} indisponible "
                "(table non enregistrée ou ligne absente)"
            )
        sql = (
            "SELECT ST_SetCRS(ST_GeomFromGeoJSON("
            + _sql_literal(context.curated_geom)
            + f"), '{EXCHANGE_CRS}') AS g"
        )

    else:  # pragma: no cover — BUILDERS validated at spec read time
        raise _EntitySkip(f"builder inconnu : {builder}")

    row = con.execute(f"SELECT ST_AsGeoJSON(g) FROM ({sql})").fetchone()
    if row is None or row[0] is None:
        raise _EntitySkip("géométrie vide (NULL)")
    return row[0]


def _geometry_area_km2(con: duckdb.DuckDBPyConnection, geojson: str) -> float:
    """Spheroid area of a GeoJSON geometry, in km² (EPSG:4326 exchange)."""
    row = con.execute(
        """
        SELECT ST_Area_Spheroid(
                   ST_SetCRS(ST_GeomFromGeoJSON(?), ?)) / 1e6
        """,
        [geojson, EXCHANGE_CRS],
    ).fetchone()
    if row is None:  # pragma: no cover — une agrégat renvoie toujours une ligne
        raise RuntimeError("No result row for the geometry area query")
    return float(row[0])


# ---------------------------------------------------------------------------
# Output writing
# ---------------------------------------------------------------------------


@dataclass
class _EntityResult:
    """One spec row after the build loop: written (geometry + area) or
    skipped (reason)."""

    entity: ForeignTerritoryEntity
    status: str
    reason: str | None = None
    geojson: str | None = None
    aire_km2: float | None = None


def _write_partition_parquet(
    con: duckdb.DuckDBPyConnection,
    output_dir: Path,
    results: list[_EntityResult],
    validated_keys: frozenset[str],
) -> Path:
    """Write ``<OUTPUT_BASENAME>.parquet`` (GeoParquet): the written rows
    (identity + provenance + geometry), ordered by (code, start date)."""
    output_path = output_dir / f"{OUTPUT_BASENAME}.parquet"
    con.execute(
        """
        CREATE OR REPLACE TEMPORARY TABLE ft_out (
            insee_code VARCHAR,
            label VARCHAR,
            start_date DATE,
            end_date DATE,
            famille VARCHAR,
            territoire VARCHAR,
            builder VARCHAR,
            geometry_source VARCHAR,
            confiance VARCHAR,
            needs_review BOOLEAN,
            validated BOOLEAN,
            notes VARCHAR,
            geometry GEOMETRY
        )
        """
    )
    rows = [
        (
            result.entity.insee_code,
            result.entity.label,
            date.fromisoformat(result.entity.start_date),
            date.fromisoformat(result.entity.end_date)
            if result.entity.end_date
            else None,
            result.entity.famille,
            result.entity.territoire,
            result.entity.builder,
            result.entity.geometry_source,
            result.entity.confiance,
            result.entity.needs_review,
            result.entity.cog_key in validated_keys,
            result.entity.notes,
            result.geojson,
        )
        for result in results
        if result.status == "written"
    ]
    con.executemany(
        """
        INSERT INTO ft_out
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?,
                ST_SetCRS(ST_GeomFromGeoJSON(?), ?))
        """,
        [row + (EXCHANGE_CRS,) for row in rows],
    )
    con.execute(
        f"""
        COPY (
            SELECT * FROM ft_out ORDER BY insee_code, start_date
        )
        TO '{output_path.resolve()!s}'
        (FORMAT PARQUET)
        """
    )
    logger.info(f"Partition written to {output_path} ({len(rows)} rows)")
    return output_path


def _write_partition_geojson(
    output_dir: Path,
    results: list[_EntityResult],
) -> Path:
    """Write ``<OUTPUT_BASENAME>.geojson``: the written rows with their full
    spec provenance (final visual re-read)."""
    output_path = output_dir / f"{OUTPUT_BASENAME}.geojson"
    features: list[dict[str, Any]] = []
    for result in sorted(
        (r for r in results if r.status == "written"),
        key=lambda r: (r.entity.insee_code, r.entity.start_date),
    ):
        if (
            result.geojson is None
        ):  # pragma: no cover — « written » porte toujours sa géométrie
            continue
        entity = result.entity
        features.append(
            {
                "type": "Feature",
                "properties": {
                    "insee_code": entity.insee_code,
                    "label": entity.label,
                    "start_date": entity.start_date,
                    "end_date": entity.end_date,
                    "famille": entity.famille,
                    "territoire": entity.territoire,
                    "builder": entity.builder,
                    "geometry_source": entity.geometry_source,
                    "confiance": entity.confiance,
                    "needs_review": entity.needs_review,
                    "aire_km2": round(result.aire_km2, 1)
                    if result.aire_km2 is not None
                    else None,
                    "notes": entity.notes,
                },
                "geometry": json.loads(result.geojson),
            }
        )
    with open(output_path, "w", encoding="utf-8") as geojson_file:
        json.dump(
            {
                "type": "FeatureCollection",
                "name": "Pays et territoires étrangers 1943-présent — contours "
                "approximatifs (étape 15)",
                "features": features,
            },
            geojson_file,
            ensure_ascii=False,
        )
    logger.info(f"Partition GeoJSON written to {output_path}")
    return output_path


def _write_coverage_report(
    output_dir: Path,
    results: list[_EntityResult],
) -> Path:
    """Write ``foreign_territories_coverage.csv``: one row per spec row
    (status, skip reason, area) — the traceability of the never-fail loop."""
    report_path = output_dir / "foreign_territories_coverage.csv"
    rows = [
        {
            "insee_code": result.entity.insee_code,
            "label": result.entity.label,
            "famille": result.entity.famille,
            "territoire": result.entity.territoire,
            "builder": result.entity.builder,
            "geometry_source": result.entity.geometry_source,
            "confiance": result.entity.confiance,
            "needs_review": result.entity.needs_review,
            "statut": result.status,
            "motif": result.reason or "",
            "aire_km2": round(result.aire_km2, 1)
            if result.aire_km2 is not None
            else "",
        }
        for result in sorted(
            results,
            key=lambda r: (r.entity.insee_code, r.entity.start_date),
        )
    ]
    with open(report_path, "w", newline="", encoding="utf-8") as report_file:
        writer = csv.DictWriter(
            report_file,
            fieldnames=[
                "insee_code",
                "label",
                "famille",
                "territoire",
                "builder",
                "geometry_source",
                "confiance",
                "needs_review",
                "statut",
                "motif",
                "aire_km2",
            ],
            lineterminator="\n",
        )
        writer.writeheader()
        writer.writerows(rows)
    logger.info(f"Coverage report written to {report_path}")
    return report_path


def _write_rapport(
    output_dir: Path,
    results: list[_EntityResult],
    context: _BuildContext,
) -> Path:
    """Write ``rapport.md``: method by builder, sources and licences, the
    per-family entity table and the skips."""
    written = [r for r in results if r.status == "written"]
    skipped = [r for r in results if r.status == "skipped"]
    lines: list[str] = [
        ("# Rapport — contours des pays et territoires étrangers (1943-présent)"),
        "",
        (
            "Étape 15 de `geo_data_collector`. Contours **approximatifs mais "
            "documentés** (jamais inventés) des 404 lignes des registres COG "
            "``pays`` et ``territoires`` qui ont une source de contour dans "
            "la spec curée — les 104 lignes ``none`` (aucune source fiable) "
            "restent sans géométrie. Chaque entité porte sa source "
            "(``geometry_source``), sa confiance et son drapeau "
            "``needs_review``. Le livrable est **autonome** : il fournit des "
            "candidates à la résolution de l'étape 16, sans écriture directe "
            "des géométries finales dans les registres COG."
        ),
        "",
        f"Résultat : **{len(written)} / {len(results)} lignes** écrites"
        + ("" if not skipped else f", {len(skipped)} sautée(s) (voir plus bas)."),
        "",
        "## Méthode — builders",
        "",
        "| Builder | Entités | Méthode |",
        "|---|---:|---|",
    ]
    builder_counts: dict[str, int] = {}
    for result in results:
        builder_counts[result.entity.builder] = (
            builder_counts.get(result.entity.builder, 0) + 1
        )
    for builder in BUILDERS:
        if builder in builder_counts:
            lines.append(
                f"| `{builder}` | {builder_counts[builder]} | "
                f"{BUILDER_METHODS[builder]} |"
            )
    lines += [
        "",
        "## Sources et licences",
        "",
        "| Source | Utilisation | Licence |",
        "|---|---|---|",
    ]
    for source, usage, licence in RAPPORT_SOURCES:
        lines.append(f"| {source} | {usage} | {licence} |")
    lines += [
        "",
        "## Entités écrites",
        "",
    ]
    families = [f for f in FAMILLE_ORDER if any(r.entity.famille == f for r in written)]
    families += sorted({r.entity.famille for r in written} - set(FAMILLE_ORDER))
    for famille in families:
        famille_rows = sorted(
            (r for r in written if r.entity.famille == famille),
            key=lambda r: (r.entity.insee_code, r.entity.start_date),
        )
        lines += [
            f"### Famille `{famille}` ({len(famille_rows)})",
            "",
            (
                "| Code | Période | Label | Builder | geometry_source | "
                "Confiance | needs_review | Aire (km²) |"
            ),
            "|---|---|---|---|---|---|---|---:|",
        ]
        for result in famille_rows:
            entity = result.entity
            aire_text = f"{result.aire_km2:,.1f}".replace(",", " ")
            lines.append(
                f"| {entity.insee_code} | {entity.start_date} → "
                f"{entity.end_date} | {entity.label} | `{entity.builder}` | "
                f"`{entity.geometry_source}` | {entity.confiance} | "
                f"{'oui' if entity.needs_review else 'non'} | "
                f"{aire_text} |"
            )
        lines.append("")
    lines += [
        "## Entités sautées (never-fail par entité)",
        "",
    ]
    if not skipped:
        lines += ["Aucune : toutes les lignes sont écrites.", ""]
    else:
        lines += [
            "| Code | Période | Label | Motif |",
            "|---|---|---|---|",
        ]
        for result in sorted(
            skipped, key=lambda r: (r.entity.insee_code, r.entity.start_date)
        ):
            entity = result.entity
            lines.append(
                f"| {entity.insee_code} | {entity.start_date} → "
                f"{entity.end_date} | {entity.label} | {result.reason} |"
            )
        lines.append("")
    lines += [
        "## Annotation IHM",
        "",
        (
            "L'annotation historisée (décisions par ligne et par période) est "
            "portée par le sidecar "
            "``config/external/foreign_territories/foreign_territories_review."
            "json`` (blocs ``entites`` + ``final``). La spec ``entites.csv`` "
            "et les assets gelés (``cshapes_spans.geojson``, "
            "``ohm_relations.geojson``) sont le contrat machine de l'étape ; "
            "le sidecar est la trace d'annotation (réversible par git)."
        ),
        "",
    ]
    report_path = output_dir / "rapport.md"
    with open(report_path, "w", encoding="utf-8") as rapport_file:
        rapport_file.write("\n".join(lines))
    logger.info(f"Rapport written to {report_path}")
    return report_path


# ---------------------------------------------------------------------------
# Step entry point
# ---------------------------------------------------------------------------


def foreign_territories_geometries(
    duckdb_connection: duckdb.DuckDBPyConnection,
    current_stored_data: InfoCurrentStoredData,
    output_dir: Path,
    curated_dir: Path | None = None,
) -> None:
    """Build the approximate contours of the foreign countries and territories
    (see the module docstring). Never fails the run: per-entity failures are
    logged and skipped, a global failure (unreadable spec) raises (the caller
    logs it, nothing is written, the registry stays intact).

    Args:
        duckdb_connection: Active DuckDB connection with the spatial
            extension loaded.
        current_stored_data: Registry of the currently stored datasets —
            reads the geoBoundaries ADM0 tables (step 10) and the chain
            ``collectivites_outremer`` table (step 09, the ``curated``
            builder), optionally the identity registries (the defensive
            cross-check), and adds the output GeoParquet under
            ``foreign_territories_1943_current`` (last, atomically).
        output_dir: Directory of the step outputs (``15_processing``).
        curated_dir: Directory holding the curated foreign-territories inputs
            (``entites.csv`` + the geo assets). Defaults to the repository
            ``config/external/foreign_territories/``.
    """
    logger.info(
        "Building the foreign-territories contours (pays + territoires "
        "registries, 1943-present)"
    )
    curated = (
        curated_dir
        if curated_dir is not None
        else DEFAULT_REPO_ROOT / CURATED_DIR_RELPATH
    )
    duckdb_connection.execute("SET geometry_always_xy = true")

    # The only global failure: an unreadable or malformed spec.
    entities = _read_entities(curated)

    # Soft inputs (a missing one skips the entities that need it).
    context = _BuildContext(
        asset_tables={},
        validated_keys=frozenset(read_validated_entities(curated / REVIEW_FILENAME)),
    )
    context.identity_available = _load_chain_identity(
        duckdb_connection, current_stored_data
    )
    asset_files = sorted(
        {
            e.asset
            for e in entities
            if e.asset in (CSHAPES_SPANS_FILENAME, OHM_RELATIONS_FILENAME)
        }
    )
    context.asset_tables = _load_asset_tables(duckdb_connection, curated, asset_files)
    _load_adm0_table(
        duckdb_connection,
        current_stored_data,
        _required_adm0_iso3s(entities),
    )
    context.adm0_ready = _fetch_one(
        duckdb_connection, "SELECT count(*) > 0 FROM ft_adm0"
    )[0]
    context.curated_geom = _load_curated_chain_geom(
        duckdb_connection, current_stored_data
    )

    # Defensive cross-check + build, per entity (never-fail).
    results: list[_EntityResult] = []
    unexpected_errors: list[str] = []
    for entity in entities:
        try:
            _check_chain_row(duckdb_connection, entity, context)
            geojson = _build_entity_geometry(duckdb_connection, entity, context)
            aire_km2 = _geometry_area_km2(duckdb_connection, geojson)
        except _EntitySkip as e:
            logger.warning(
                f"{entity.insee_code} {entity.start_date} ({entity.label}) : "
                f"ignoré — {e}"
            )
            results.append(_EntityResult(entity, "skipped", reason=str(e)))
            continue
        except Exception as e:  # noqa: BLE001 — never-fail per entity
            logger.error(
                f"{entity.insee_code} {entity.start_date} ({entity.label}) : "
                f"erreur inattendue — ignoré ({e})"
            )
            unexpected_errors.append(f"{entity.insee_code}: {e}")
            results.append(
                _EntityResult(entity, "skipped", reason=f"erreur inattendue : {e}")
            )
            continue
        results.append(
            _EntityResult(entity, "written", geojson=geojson, aire_km2=aire_km2)
        )

    written = [r for r in results if r.status == "written"]
    logger.info(
        f"{len(written)} / {len(results)} lignes écrites "
        f"({len(results) - len(written)} sautées)"
    )

    if not written:
        logger.error(
            "No foreign-territories entity could be built — no output "
            "written, the registry is left intact"
        )
        return

    # Outputs (the partition first; the registry is added last, atomically).
    output_dir.mkdir(parents=True, exist_ok=True)
    partition_path = _write_partition_parquet(
        duckdb_connection, output_dir, results, context.validated_keys
    )
    _write_partition_geojson(output_dir, results)
    _write_coverage_report(output_dir, results)
    write_partition_gates(
        output_dir,
        checks={
            "written_geometries_present": all(
                result.geojson is not None for result in written
            ),
            "written_areas_measured": all(
                result.aire_km2 is not None for result in written
            ),
            "no_unexpected_errors": not unexpected_errors,
            "coverage_complete": len(results) == len(entities),
        },
        curated_dir=DEFAULT_REPO_ROOT / CURATED_DIR_RELPATH,
        spec_identity={"registry": FOREIGN_TERRITORIES_REGISTRY_KEY},
    )
    _write_rapport(output_dir, results, context)

    # Registry: the partition key, added last (a failure above leaves the
    # registry intact).
    current_stored_data.add_data(
        key=FOREIGN_TERRITORIES_REGISTRY_KEY,
        value=GeoParquetFileMetadata(
            path=partition_path,
            colnames=OUTPUT_COLNAMES,
        ),
    )
    logger.info(
        f"Foreign-territories partition registered under "
        f"'{FOREIGN_TERRITORIES_REGISTRY_KEY}'"
    )
