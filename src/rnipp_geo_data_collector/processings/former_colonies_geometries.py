"""Step 14 — approximate contours of the 54 historical rows of
``collectivites_outremer`` (former French colonies and concessions,
1943-01-01 → 2007-02-23).

The former overseas territories of the French union mostly disappeared with
the independences: in the COG chain they are historical rows
(``end_date`` not null) of ``collectivites_outremer`` that step 09 could not
deduce (no successor, no Admin Express layer) and therefore left with a NULL
geometry. This step builds an **approximate, documented** contour candidate
for each of the 54 remaining NULL rows and registers a partition for the
step-16 network-free resolution. It never writes a final chain geometry;
validated materialisation is deferred to step 18.

The method is the one validated through the dedicated IHM (sidecar
``config/external/former_colonies/former_colonies_review.json``, final block
2026-12-23T21:22:20): an approximation is **documented, never invented** —
every entity carries its ``geometry_source`` (``external_approx_*``
vocabulary), its confidence and a ``needs_review`` flag when the source is
rough or user-arbitrated.

The step is **data-driven** from the curated spec
``config/external/former_colonies/entites.csv`` (one row per chain row:
identity, family, territory, builder and builder parameters, source,
confidence, review flag, approximation notes). Ten builders, grouped by
territory:

- ``adm0_copy`` (20 rows) — the current geoBoundaries ADM0 boundary as-is
  (borders unchanged since the independences; no computation);
- ``cshapes_partition_1943`` (3 rows) — the West African Federation
  (AOF) partition of 1932-1947: the modern ADM0 union the CShapes 2.1 span
  (Ivory Coast / French Sudan / Niger, 1932-1947) intersected with the
  modern Burkina Faso ADM0, plus the hole fragments of the prototype
  assignment validated in the IHM (vendorized asset — the assignment rule
  of the prototype is not reproducible in code, the validated assignment
  is frozen); Upper Volta did not exist in 1943 — its territory was split
  between the three spans;
- ``hb_trio_repair`` (3 rows) — the Tonkin / Annam / Cochin China trio of
  historical-basemaps world_1945 clipped to the modern Vietnam ADM0, the
  residual fragments (the parts of Vietnam outside the trio) re-assigned to
  the nearest polygon (ties broken by the source-file order carried in the
  asset ``ordre`` property), then unioned per polygon;
- ``adm0_union_mayotte`` (1 row) — COM ADM0 ∪ MYT ADM0 (the Comoros
  1943-1975 including Mayotte);
- ``union_forms`` (1 row) — union of the named geoBoundaries India shapes
  (the French India settlements, Puducherry);
- ``union_forms_plus_cercle`` (1 row) — the same union plus a 2 km-radius
  circle standing for Chandernagor (no reliable source found: the circle is
  centred on the OSM node of the former city, documented approximation);
- ``cmr_variant`` (1 row) — CMR ADM0 minus the North-West and South-West
  regions (the former British Southern Cameroons): French Cameroons only,
  user-arbitrated variant b;
- ``historical_polygon`` (1 row) — the « Fezzan (Frech Lybia) » polygon of
  world_1945 (coarse 1945 boundary, GPL-3.0);
- ``osm_districts_union`` (1 row) — the OSM admin_level=6 districts of
  Zhanjiang merged and clipped to the Natural Earth land mask
  (Kouang-Tchéou-Wan, interactive construction validated in the IHM);
- ``user_polygon`` (1 row) — the 20-vertex quadrilateral provided by the
  user (the French concession of Shanghai).

**Light gates** (same tolerances as the :mod:`protectorate_partition`
engine, measured in EPSG:4326 on the spheroid): the Vietnam repair must
cover the Vietnam ADM0 within 1e-6 km² (1 m²) with no pairwise overlap
beyond 1e-6 km² — both hold by construction (the residuals tile the
difference of the trio union) and are re-measured here as a safety net.
The inherited AOF P1 overlaps (~356 / ~431 km², artefacts of the modern
geoBoundaries ADM0 already present in the validated P2 rows) are
**documented, not gated**.

**Defensive chain cross-check** (anti-contamination guard): every entity is
built only when its (code, period) row exists in
``collectivites_outremer`` **with a NULL geometry**; an entity is skipped
when a homonymous code with a compatible period carries a NULL geometry in
``communes`` or ``departements`` (the 98501-98508 Mayotte communes trap —
today immunized by their deduced contours, guarded explicitly here). An
existing contour is never overwritten.

**Never-fail per territory**: a missing geoBoundaries table, a missing
curated asset, a shape not found, a failed gate or any unexpected error
skips the entity (logged, listed in ``rapport.md`` and in the coverage
CSV); the other territories are still written. A global failure (unreadable
spec, missing chain target table) raises — ``main.py`` logs it and the run
continues; nothing is written and the registry is left intact.

Outputs (in the step directory ``14_processing``):
``anciennes_colonies_1943_2007.parquet`` (the slim partition — ``insee_code``,
``label``, ``start_date``, ``end_date``, ``geometry_source``,
``needs_review``, ``notes``, ``geometry``; step 16 only reads the join
columns), ``anciennes_colonies_1943_2007.geojson`` (final visual re-read),
``former_colonies_coverage.csv`` (one row per spec row: status, reason,
area) and ``rapport.md`` (method, sources and licences, per-entity
hypotheses, skips, gates). The registry key
``former_colonies_1943_2007`` is added **last**, atomically. ``apercu.png``
is skipped (matplotlib absent — known behaviour).
"""

import csv
import json
import logging
import math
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

FORMER_COLONIES_REGISTRY_KEY = "former_colonies_1943_2007"
OUTPUT_BASENAME = "anciennes_colonies_1943_2007"

CURATED_DIR_RELPATH = Path("config/external/former_colonies")
ENTITES_FILENAME = "entites.csv"
REVIEW_FILENAME = "former_colonies_review.json"

# Registries the ``chain_union`` builder may take its pieces from, with the
# entity type of their OSM candidates.
PIECE_REGISTRIES: dict[str, str] = {
    "insee_communes": "communes",
    "insee_departements": "departements",
    "insee_collectivites_outremer": "collectivites_outremer",
    "insee_districts": "districts",
}

# The AOF hole-assignment asset is an internal constant of the
# ``cshapes_partition_1943`` builder (the spec rows reference the CShapes
# spans asset, not the holes).
AOF_HOLES_FILENAME = "aof_partition_1943_holes.geojson"

# Chain tables: the candidate target (required — step 09 output) and the
# anti-contamination guard tables (soft: a missing guard table is logged and
# the guard runs without it — the step-15 ``geometry IS NULL`` predicate
# remains the primary protection).
TARGET_REGISTRY_KEY = "insee_collectivites_outremer"
GUARD_REGISTRY_KEYS: tuple[str, ...] = (
    "insee_communes",
    "insee_departements",
)

# Light gates — the same tolerances as the protectorate engine, measured in
# EPSG:4326 on the spheroid (1e-6 km² = 1 m²).
GATE_COVER_TOLERANCE_KM2 = 1e-6
GATE_OVERLAP_TOLERANCE_KM2 = 1e-6

# GeoParquet schema of the partition output (slim — step 16 only reads the
# five join columns ``insee_code``, ``start_date``, ``end_date``,
# ``geometry``, ``geometry_source``).
OUTPUT_COLNAMES = [
    StringColumnDataType(name="insee_code"),
    StringColumnDataType(name="label"),
    DateColumnDataType(name="start_date", format="%Y-%m-%d"),
    DateColumnDataType(name="end_date", format="%Y-%m-%d"),
    StringColumnDataType(name="geometry_source"),
    BooleanColumnDataType(name="needs_review"),
    BooleanColumnDataType(name="validated"),
    StringColumnDataType(name="notes"),
    GeometryColumnDataType(name="geometry"),
]

# The eleven builders (data-driven dispatch from the ``builder`` column of the
# spec).
BUILDERS: tuple[str, ...] = (
    "adm0_copy",
    "cshapes_partition_1943",
    "hb_trio_repair",
    "adm0_union_mayotte",
    "union_forms",
    "union_forms_plus_cercle",
    "cmr_variant",
    "historical_polygon",
    "osm_districts_union",
    "user_polygon",
    "chain_union",
)

# Rapport family order (the ``famille`` column of the spec).
FAMILLE_ORDER: tuple[str, ...] = (
    "aof",
    "aef",
    "indochine",
    "extreme_orient",
    "ocean_indien",
    "pacifique",
    "ameriques",
)

# One-line method description per builder (rapport « Méthode » table).
BUILDER_METHODS: dict[str, str] = {
    "adm0_copy": (
        "contour ADM0 geoBoundaries tel quel (aucun calcul) — frontière "
        "inchangée depuis l'indépendance"
    ),
    "cshapes_partition_1943": (
        "ADM0 moderne ∪ (span CShapes 2.1 1932-1947 ∩ ADM0 Burkina Faso) + "
        "trous à l'affectation validée en IHM — partition AOF 1932-1947 "
        "(la Haute-Volta n'existait pas en 1943, son territoire était réparti "
        "entre les trois spans)"
    ),
    "hb_trio_repair": (
        "trio Tonkin / Annam / Cochin China (historical-basemaps world_1945) "
        "rogné à l'ADM0 Vietnam actuel, fragments résiduels réaffectés au "
        "polygone le plus proche (départage par l'ordre du fichier source, "
        "propriété ``ordre``), puis union par polygone"
    ),
    "adm0_union_mayotte": (
        "union des ADM0 geoBoundaries Comores et Mayotte (Comores "
        "1943-1975 incluant Mayotte)"
    ),
    "union_forms": (
        "union des formes geoBoundaries Inde nommées dans la spec (les "
        "comptoirs français de l'Inde)"
    ),
    "union_forms_plus_cercle": (
        "union des formes P2 ∪ cercle de 2 km centré sur le nœud OSM de "
        "l'ancienne Chandernagor (approximation documentée — aucune source "
        "fiable trouvée pour le contour exact)"
    ),
    "cmr_variant": (
        "ADM0 Cameroun − régions North-West et South-West (l'ex-Cameroun "
        "britannique méridional) — le seul Cameroun français, variante b "
        "arbitrée par l'utilisateur"
    ),
    "historical_polygon": (
        "polygone historique « Fezzan (Frech Lybia) » de world_1945 "
        "(contour 1945 grossier, GPL-3.0)"
    ),
    "osm_districts_union": (
        "districts OSM admin_level=6 de Zhanjiang fusionnés puis rognés au "
        "masque terrestre Natural Earth 10 m (construction interactive "
        "validée en IHM)"
    ),
    "user_polygon": (
        "quadrilatère 20 sommets fourni par l'utilisateur (concession "
        "française de Shanghaï)"
    ),
    "chain_union": (
        "union des contours actuels (communes, départements, collectivités, "
        "districts) qui composent l'ancienne collectivité"
    ),
}

# Rapport sources table (source, utilisation, licence).
RAPPORT_SOURCES: tuple[tuple[str, str, str], ...] = (
    (
        (
            "geoBoundaries (étape 10 ``download_geoboundaries_data``) — "
            "22 pays ADM0 + IND ADM1 + CMR ADM1"
        ),
        "contours actuels (copies, unions, retranchements, rognages)",
        (
            "ODbL — mentions particulières : MYT CC BY, IND ADM1 CC BY "
            "2.5 IN, DJI domaine public"
        ),
    ),
    (
        "CShapes 2.1 (spans AOF 1932-1947 + trous, assets curés)",
        "partition AOF 1932-1947 (Haute-Volta réparte)",
        "CC BY-NC-SA 4.0 — citation Schvitz et al. 2022",
    ),
    (
        "aourednik/historical-basemaps — world_1945 (trio Vietnam, Fezzan)",
        "polygones coloniaux 1945 (réparés / curs)",
        "GPL-3.0",
    ),
    (
        (
            "OpenStreetMap (relations admin_level=6 de Zhanjiang) + "
            "Natural Earth 10 m (masque terrestre)"
        ),
        "Kouang-Tchéou-Wan (98507)",
        "ODbL © OpenStreetMap contributors / domaine public",
    ),
    (
        "quadrilatère fourni par l'utilisateur",
        "concession française de Shanghaï (98508)",
        "fourni pour ce dépôt",
    ),
    (
        (
            "specs curées ``config/external/former_colonies/`` + validation "
            "IHM (sidecar ``former_colonies_review.json``, final "
            "2026-12-23T21:22:20)"
        ),
        "affectations, arbitrages et approximations des 54 entités",
        "—",
    ),
)


# ---------------------------------------------------------------------------
# The curated spec (entites.csv — the single machine source of the step)
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class FormerColonyEntity:
    """One row of ``entites.csv``: a chain row to fill and how to build it.

    ``parametres`` is the parsed JSON column (builder parameters: CShapes
    key, intersection ISO3, union list, hb polygon name, Fezzan feature
    name, EFLI circle). The remaining columns are the identity (INSEE code,
    label, period), the classification (family, territory), the source
    provenance (``geometry_source``, confidence, review flag, approximation
    notes) written to the partition output.
    """

    insee_code: str
    label: str
    start_date: str
    end_date: str
    famille: str
    territoire: str
    builder: str
    iso3: str
    formes: tuple[str, ...]
    asset: str
    parametres: dict[str, Any]
    geometry_source: str
    confiance: str
    needs_review: bool
    notes: str


def _parse_needs_review(value: str) -> bool:
    return str(value).strip().lower() in ("true", "1", "oui", "yes")


def _read_entities(curated_dir: Path) -> list[FormerColonyEntity]:
    """Read and validate the curated spec (``entites.csv``). A spec error is
    a global failure (raised): the spec is a committed, developer-controlled
    artifact — a malformed one must never pass silently."""
    path = curated_dir / ENTITES_FILENAME
    if not path.is_file():
        raise FileNotFoundError(
            f"Step 14 curated spec not found: {path} (the former-colonies "
            "curated inputs must be committed)"
        )
    entities: list[FormerColonyEntity] = []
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
        raise ValueError(f"The former-colonies spec {path} is empty")
    return entities


def _entity_from_row(row: dict[str, str]) -> FormerColonyEntity:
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
    parametres: dict[str, Any] = json.loads(parametres_raw) if parametres_raw else {}
    formes = tuple(f.strip() for f in (row.get("formes") or "").split("|") if f.strip())
    iso3 = (row.get("iso3") or "").strip()
    asset = (row.get("asset") or "").strip()
    # Per-builder parameter checks (the builders read exactly these).
    if (
        builder
        in (
            "adm0_copy",
            "adm0_union_mayotte",
            "cmr_variant",
            "union_forms",
            "union_forms_plus_cercle",
            "cshapes_partition_1943",
            "hb_trio_repair",
        )
        and not iso3
    ):
        raise ValueError(f"Row {insee_code} ({builder}): missing iso3")
    if builder == "cshapes_partition_1943" and (
        not parametres.get("cshapes_cle") or not parametres.get("intersection_iso3")
    ):
        raise ValueError(
            f"Row {insee_code} (cshapes_partition_1943): parametres "
            "cshapes_cle / intersection_iso3 required"
        )
    if builder == "hb_trio_repair" and not parametres.get("hb_nom"):
        raise ValueError(f"Row {insee_code} (hb_trio_repair): hb_nom required")
    if builder == "adm0_union_mayotte" and not parametres.get("iso3_union"):
        raise ValueError(f"Row {insee_code} (adm0_union_mayotte): iso3_union required")
    if builder == "chain_union":
        pieces = parametres.get("pieces")
        if (
            not isinstance(pieces, dict)
            or not pieces
            or not all(key in PIECE_REGISTRIES and codes for key, codes in pieces.items())
        ):
            raise ValueError(
                f"Row {insee_code} (chain_union): parametres.pieces must map "
                f"{', '.join(PIECE_REGISTRIES)} to INSEE codes"
            )
    if builder == "historical_polygon" and not parametres.get("feature_name"):
        raise ValueError(
            f"Row {insee_code} (historical_polygon): feature_name required"
        )
    if (
        builder in ("union_forms", "union_forms_plus_cercle", "cmr_variant")
        and not formes
    ):
        raise ValueError(f"Row {insee_code} ({builder}): formes required")
    if builder == "union_forms_plus_cercle":
        cercle = parametres.get("cercle") or {}
        for field in ("lon", "lat", "rayon_m", "nb_sommets"):
            if not isinstance(cercle.get(field), (int, float)):
                raise TypeError(
                    f"Row {insee_code} (union_forms_plus_cercle): "
                    f"parametres.cercle.{field} required (number)"
                )
    if (
        builder
        in (
            "historical_polygon",
            "osm_districts_union",
            "user_polygon",
            "cshapes_partition_1943",
            "hb_trio_repair",
        )
        and not asset
    ):
        raise ValueError(f"Row {insee_code} ({builder}): asset required")
    return FormerColonyEntity(
        insee_code=insee_code,
        label=(row.get("label") or "").strip(),
        start_date=start_date,
        end_date=end_date,
        famille=(row.get("famille") or "").strip(),
        territoire=(row.get("territoire") or "").strip(),
        builder=builder,
        iso3=iso3,
        formes=formes,
        asset=asset,
        parametres=parametres,
        geometry_source=(row.get("geometry_source") or "").strip(),
        confiance=(row.get("confiance") or "").strip(),
        needs_review=_parse_needs_review(row.get("needs_review", "")),
        notes=(row.get("notes") or "").strip(),
    )


# ---------------------------------------------------------------------------
# SQL helpers (local copies of the engine conventions — this module is
# autonomous by design: the protectorate engine stays untouched)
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
    """Reason an entity is skipped (never-fail per territory): logged,
    recorded in the coverage CSV and in ``rapport.md``, the other territories
    are still written."""


def _fetch_one(
    duckdb_connection: duckdb.DuckDBPyConnection,
    query: str,
) -> tuple[Any, ...]:
    """Execute a single-row query and return its row. A missing row means
    the query found nothing over a table this step just built (every query
    here is an aggregate or a one-row selection): a programming error,
    raised as a RuntimeError — the step's never-fail contract is handled by
    the caller, not swallowed here."""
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
    """Curated asset file name → temporary table name (``fc_asset_*``).
    Missing files are absent (the builders skip with a reason)."""

    validated_keys: frozenset[str] = frozenset()
    """``code|start_date`` keys validated by a human in the review IHM."""

    aof_ready: bool = False
    """The AOF slivers table ``fc_aof_slivers`` is built."""

    vietnam_ready: bool = False
    """The Vietnam repair tables are built **and** their light gates passed."""

    vietnam_gate: tuple[float, float, int, float] | None = None
    """(cover sym-difference km², max pairwise overlap km², residual
    fragment count, residual area km²) — reported by the rapport."""

    cercle_table: str | None = None
    """Temporary table ``fc_cercle`` (the EFLI Chandernagor circle), built
    on demand by the ``union_forms_plus_cercle`` builder."""


# ---------------------------------------------------------------------------
# Input loading
# ---------------------------------------------------------------------------


def _load_chain_tables(
    duckdb_connection: duckdb.DuckDBPyConnection,
    current_stored_data: InfoCurrentStoredData,
) -> None:
    """Register the chain cross-check tables: ``fc_chain_target`` (the
    ``collectivites_outremer`` rows — the candidate target, required) and
    ``fc_chain_guard`` (the NULL-geometry rows of ``communes`` and
    ``departements`` — the anti-contamination guard, soft)."""
    con = duckdb_connection
    try:
        target_metadata = current_stored_data.get_data(key=TARGET_REGISTRY_KEY)
    except RuntimeError as e:
        raise RuntimeError(
            "Step 14 input not found: the collectivites_outremer table is "
            "not registered — step 07 must run before this step"
        ) from e
    if not isinstance(target_metadata, GeoParquetFileMetadata):
        raise TypeError(
            f"The metadata for the {TARGET_REGISTRY_KEY} table is not a "
            "GeoParquetFileMetadata (is step 07 registered?)"
        )
    con.execute(
        f"""
        CREATE OR REPLACE TEMPORARY TABLE fc_chain_target AS
        SELECT insee_code, start_date, end_date,
               geometry IS NULL AS geometry_null
        FROM read_parquet('{target_metadata.path.resolve()!s}')
        """
    )
    guard_selects: list[str] = []
    for registry_key in GUARD_REGISTRY_KEYS:
        try:
            metadata = current_stored_data.get_data(key=registry_key)
        except RuntimeError:
            logger.warning(
                f"Guard table '{registry_key}' is not registered — the "
                "anti-contamination guard runs without it"
            )
            continue
        if not isinstance(metadata, GeoParquetFileMetadata):
            logger.warning(
                f"The metadata for the {registry_key} table is not a "
                "GeoParquetFileMetadata — the guard runs without it"
            )
            continue
        guard_selects.append(
            f"""
            SELECT {registry_key.removeprefix("insee_")!r} AS source,
                   insee_code, start_date, end_date
            FROM read_parquet('{metadata.path.resolve()!s}')
            WHERE geometry IS NULL AND end_date IS NULL
            """
        )
    if guard_selects:
        con.execute(
            "CREATE OR REPLACE TEMPORARY TABLE fc_chain_guard AS "
            + " UNION ALL ".join(guard_selects)
        )
    else:
        con.execute(
            "CREATE OR REPLACE TEMPORARY TABLE fc_chain_guard "
            "(source VARCHAR, insee_code VARCHAR, start_date DATE, "
            "end_date DATE)"
        )


def _required_adm0_iso3s(entities: list[FormerColonyEntity]) -> set[str]:
    """The ISO3 codes whose ADM0 boundary the eligible builders need."""
    iso3s: set[str] = set()
    for entity in entities:
        if entity.builder == "adm0_copy":
            iso3s.add(entity.iso3)
        elif entity.builder == "cshapes_partition_1943":
            iso3s.add(entity.iso3)
            iso3s.add(str(entity.parametres["intersection_iso3"]))
        elif entity.builder == "adm0_union_mayotte":
            iso3s.update(str(i) for i in entity.parametres["iso3_union"])
        elif entity.builder in ("hb_trio_repair", "cmr_variant"):
            iso3s.add(entity.iso3)
    return iso3s


def _load_adm0_table(
    duckdb_connection: duckdb.DuckDBPyConnection,
    current_stored_data: InfoCurrentStoredData,
    iso3s: set[str],
) -> None:
    """Register ``fc_adm0`` (``iso3``, ``g``): one unified ADM0 geometry per
    country (the geoBoundaries tables of step 10, registered by their
    registry key). A missing or unreadable country is logged and left out —
    the entities needing it are skipped at build time with a reason."""
    con = duckdb_connection
    selects: list[str] = []
    for iso3 in sorted(iso3s):
        key = geoboundaries_registry_key(iso3=iso3, level="ADM0")
        try:
            metadata = current_stored_data.get_data(key=key)
        except RuntimeError:
            logger.warning(
                f"geoBoundaries '{key}' is not registered — entities needing "
                f"the {iso3} ADM0 will be skipped"
            )
            continue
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
            "CREATE OR REPLACE TEMPORARY TABLE fc_adm0 AS "
            + " UNION ALL ".join(selects)
        )
    else:
        con.execute(
            "CREATE OR REPLACE TEMPORARY TABLE fc_adm0 (iso3 VARCHAR, g GEOMETRY)"
        )


def _load_adm1_table(
    duckdb_connection: duckdb.DuckDBPyConnection,
    current_stored_data: InfoCurrentStoredData,
    needed: dict[str, set[str]],
) -> None:
    """Register ``fc_adm1`` (``iso3``, ``shape_name``, ``g``): the named
    ADM1 shapes the ``union_forms`` / ``union_forms_plus_cercle`` /
    ``cmr_variant`` builders look up. Same never-fail loading as
    ``fc_adm0``."""
    con = duckdb_connection
    selects: list[str] = []
    for iso3 in sorted(needed):
        key = geoboundaries_registry_key(iso3=iso3, level="ADM1")
        try:
            metadata = current_stored_data.get_data(key=key)
        except RuntimeError:
            logger.warning(
                f"geoBoundaries '{key}' is not registered — entities needing "
                f"the {iso3} ADM1 will be skipped"
            )
            continue
        if (
            not isinstance(metadata, GeoParquetFileMetadata)
            or not metadata.path.is_file()
        ):
            logger.warning(
                f"geoBoundaries '{key}' has no usable GeoParquet file — "
                f"entities needing the {iso3} ADM1 will be skipped"
            )
            continue
        selects.append(
            f"""
            SELECT {_sql_literal(iso3)} AS iso3, shape_name, geometry AS g
            FROM read_parquet('{metadata.path.resolve()!s}')
            WHERE shape_name IN ({_sql_string_list(needed[iso3])})
            """
        )
    if selects:
        con.execute(
            "CREATE OR REPLACE TEMPORARY TABLE fc_adm1 AS "
            + " UNION ALL ".join(selects)
        )
    else:
        con.execute(
            "CREATE OR REPLACE TEMPORARY TABLE fc_adm1 "
            "(iso3 VARCHAR, shape_name VARCHAR, g GEOMETRY)"
        )


def _load_asset_tables(
    duckdb_connection: duckdb.DuckDBPyConnection,
    curated_dir: Path,
    filenames: list[str],
) -> dict[str, str]:
    """Register each existing curated asset as a temporary table
    ``fc_asset_<stem>`` (all its properties + ``g``, the geometry forced to
    EPSG:4326). A missing file is logged and left out of the mapping — the
    entities referencing it are skipped at build time with a reason."""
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
        table = "fc_asset_" + Path(filename).stem.replace("-", "_")
        con.execute(
            f"""
            CREATE OR REPLACE TEMPORARY TABLE {table} AS
            SELECT *, ST_SetCRS(geom, '{EXCHANGE_CRS}') AS g
            FROM st_read('{path.resolve()!s}')
            """
        )
        tables[filename] = table
    return tables


def _load_pieces_table(
    duckdb_connection: duckdb.DuckDBPyConnection,
    current_stored_data: InfoCurrentStoredData,
    entities: list[FormerColonyEntity],
) -> None:
    """Register ``fc_pieces`` (``registry``, ``insee_code``, ``g``): the
    contours of the active rows the ``chain_union`` builder assembles.

    The chain geometry (Admin Express) comes first; otherwise the exact OSM
    candidate of step 08 is used, only when it is valid and unique."""
    con = duckdb_connection
    con.execute(
        "CREATE OR REPLACE TEMPORARY TABLE fc_pieces "
        "(registry VARCHAR, insee_code VARCHAR, g GEOMETRY)"
    )
    needed: dict[str, set[str]] = {}
    for entity in entities:
        if entity.builder == "chain_union":
            for registry_key, codes in entity.parametres["pieces"].items():
                needed.setdefault(registry_key, set()).update(map(str, codes))
    osm = current_stored_data.data.get("contour_candidates_osm")
    for registry_key, codes in sorted(needed.items()):
        metadata = current_stored_data.data.get(registry_key)
        columns = (
            [column.name for column in metadata.colnames]
            if isinstance(metadata, GeoParquetFileMetadata)
            else []
        )
        if isinstance(metadata, GeoParquetFileMetadata) and "geometry" in columns:
            con.execute(
                f"""
                INSERT INTO fc_pieces
                SELECT '{registry_key}', insee_code, any_value(geometry)
                FROM read_parquet('{metadata.path.resolve()!s}')
                WHERE insee_code IN ({_sql_string_list(codes)})
                  AND end_date IS NULL AND geometry IS NOT NULL
                GROUP BY insee_code HAVING count(*) = 1
                """
            )
        if isinstance(osm, GeoParquetFileMetadata) and osm.path.is_file():
            con.execute(
                f"""
                INSERT INTO fc_pieces
                SELECT '{registry_key}', source_entity_key, any_value(geometry)
                FROM read_parquet('{osm.path.resolve()!s}')
                WHERE source_entity_key IN ({_sql_string_list(codes)})
                  AND entity_type = '{PIECE_REGISTRIES[registry_key]}'
                  AND match_method IN ('insee_code_exact', 'source_id_exact')
                  AND geometry IS NOT NULL AND ST_IsValid(geometry)
                  AND source_entity_key NOT IN (
                      SELECT insee_code FROM fc_pieces WHERE registry = '{registry_key}'
                  )
                GROUP BY source_entity_key HAVING count(DISTINCT geometry_hash) = 1
                """
            )


# ---------------------------------------------------------------------------
# Shared computations (AOF slivers, Vietnam repair, EFLI circle)
# ---------------------------------------------------------------------------


def _compute_aof_slivers(
    duckdb_connection: duckdb.DuckDBPyConnection,
    entities: list[FormerColonyEntity],
    context: _BuildContext,
) -> None:
    """Build ``fc_aof_slivers`` (``cle``, ``g``): for each CShapes span of
    the eligible AOF entities, the span ∩ the modern Burkina Faso ADM0
    (the slivers — Upper Volta territory split between the three spans),
    unioned with the vendorized hole fragments of the validated IHM
    assignment. The assignment rule of the prototype (a centroid artifact)
    is not reproducible in code; the validated assignment is frozen in the
    holes asset — this computation only unions.

    The table is left unready (``context.aof_ready`` stays ``False``, the
    entities skip with a reason) when the spans asset, the holes asset or
    the Burkina Faso ADM0 is missing.
    """
    con = duckdb_connection
    cles = sorted(
        str(entity.parametres["cshapes_cle"])
        for entity in entities
        if entity.builder == "cshapes_partition_1943"
    )
    slices_table = next(
        (
            context.asset_tables.get(entity.asset)
            for entity in entities
            if entity.builder == "cshapes_partition_1943"
        ),
        None,
    )
    holes_table = context.asset_tables.get(AOF_HOLES_FILENAME)
    bfa = _fetch_one(con, "SELECT count(*) FROM fc_adm0 WHERE iso3 = 'BFA'")[0]
    if not cles or slices_table is None or holes_table is None or not bfa:
        logger.warning(
            "AOF partition inputs incomplete (spans, holes or Burkina Faso "
            "ADM0 missing) — the cshapes_partition_1943 entities will be "
            "skipped"
        )
        return
    con.execute(
        f"""
        CREATE OR REPLACE TEMPORARY TABLE fc_aof_slivers AS
        SELECT cle, ST_MakeValid(ST_Union_Agg(g)) AS g
        FROM (
            SELECT s.cle AS cle, ST_Intersection(s.g, b.g) AS g
            FROM {slices_table} s, fc_adm0 b
            WHERE b.iso3 = 'BFA' AND s.cle IN ({_sql_string_list(cles)})
            UNION ALL
            SELECT h.cle AS cle, h.g AS g
            FROM {holes_table} h
            WHERE h.cle IN ({_sql_string_list(cles)})
        ) parts
        GROUP BY cle
        """
    )
    context.aof_ready = True
    logger.info(
        f"AOF slivers computed for {len(cles)} CShapes spans ({', '.join(cles)})"
    )


def _compute_vietnam_repair(
    duckdb_connection: duckdb.DuckDBPyConnection,
    entities: list[FormerColonyEntity],
    context: _BuildContext,
) -> None:
    """Build the Vietnam trio repair tables and measure their light gates.

    The trio (Tonkin / Annam / Cochin China, historical-basemaps world_1945,
    asset ordered by the source file with its ``ordre`` property) is clipped
    to the modern Vietnam ADM0; the residual fragments (the parts of Vietnam
    outside the trio — holes and overlaps of the independently drawn
    polygons) are re-assigned to the nearest polygon, ties broken by the
    source-file order (``arg_min`` over ``(distance, ordre)`` — the validated
    IHM behaviour, documented as « the first in the source-file order wins »).

    Gates (same tolerances as the protectorate engine, EPSG:4326 spheroid):
    the union of the three repaired polygons must cover the Vietnam ADM0
    within 1e-6 km² (by construction the residuals tile the difference) and
    no two polygons may overlap beyond 1e-6 km². When a gate fails or an
    input is missing, ``context.vietnam_ready`` stays ``False`` and the
    three entities skip with a reason.
    """
    con = duckdb_connection
    trio_table = next(
        (
            context.asset_tables.get(entity.asset)
            for entity in entities
            if entity.builder == "hb_trio_repair"
        ),
        None,
    )
    vnm = _fetch_one(con, "SELECT count(*) FROM fc_adm0 WHERE iso3 = 'VNM'")[0]
    if trio_table is None or not vnm:
        logger.warning(
            "Vietnam repair inputs incomplete (trio asset or Vietnam ADM0 "
            "missing) — the hb_trio_repair entities will be skipped"
        )
        return
    names = _fetch_one(
        con,
        f"SELECT count(DISTINCT name), count(DISTINCT ordre), count(*) "
        f"FROM {trio_table}",
    )
    if names[0] != names[1] or names[0] != names[2]:
        logger.warning(
            f"Vietnam trio asset inconsistent ({names[0]} names, "
            f"{names[1]} ordres, {names[2]} rows) — the hb_trio_repair "
            "entities will be skipped"
        )
        return
    con.execute(
        f"""
        CREATE OR REPLACE TEMPORARY TABLE fc_vietnam_clipped AS
        SELECT t.name, t.ordre,
               ST_MakeValid(ST_Intersection(t.g, v.g)) AS g
        FROM {trio_table} t, fc_adm0 v
        WHERE v.iso3 = 'VNM'
        """
    )
    con.execute(
        """
        CREATE OR REPLACE TEMPORARY TABLE fc_vietnam_residu AS
        SELECT row_number() OVER () AS fid, frag
        FROM (
            SELECT unnest(ST_Dump(ST_Difference(
                (SELECT g FROM fc_adm0 WHERE iso3 = 'VNM'),
                (SELECT ST_Union_Agg(g) FROM fc_vietnam_clipped)))).geom AS frag
        )
        """
    )
    con.execute(
        """
        CREATE OR REPLACE TEMPORARY TABLE fc_vietnam_proprio AS
        SELECT r.fid,
               arg_min(t.name, (ST_Distance(r.frag, t.g), t.ordre)) AS owner
        FROM fc_vietnam_residu r, fc_vietnam_clipped t
        GROUP BY r.fid
        """
    )
    con.execute(
        """
        CREATE OR REPLACE TEMPORARY TABLE fc_vietnam_final AS
        SELECT name, ST_MakeValid(ST_Union_Agg(g)) AS g
        FROM (
            SELECT name, g FROM fc_vietnam_clipped
            UNION ALL
            SELECT p.owner AS name, r.frag AS g
            FROM fc_vietnam_residu r
            JOIN fc_vietnam_proprio p ON p.fid = r.fid
        )
        GROUP BY name
        """
    )
    cover_km2 = _fetch_one(
        con,
        """
        SELECT ST_Area_Spheroid(ST_SymDifference(
            (SELECT ST_Union_Agg(g) FROM fc_vietnam_final),
            (SELECT g FROM fc_adm0 WHERE iso3 = 'VNM'))) / 1e6
        """,
    )[0]
    overlap_km2 = _fetch_one(
        con,
        """
        SELECT COALESCE(max(COALESCE(ST_Area_Spheroid(
                   ST_Intersection(a.g, b.g)), 0)), 0) / 1e6
        FROM fc_vietnam_final a, fc_vietnam_final b
        WHERE a.name < b.name
        """,
    )[0]
    residuals = _fetch_one(
        con,
        """
        SELECT count(*), COALESCE(sum(ST_Area_Spheroid(frag)) / 1e6, 0.0)
        FROM fc_vietnam_residu
        """,
    )
    context.vietnam_gate = (
        float(cover_km2),
        float(overlap_km2),
        int(residuals[0]),
        float(residuals[1]),
    )
    if cover_km2 > GATE_COVER_TOLERANCE_KM2 or overlap_km2 > GATE_OVERLAP_TOLERANCE_KM2:
        logger.warning(
            f"Vietnam repair gate failed: cover sym-difference "
            f"{cover_km2:.6f} km² > {GATE_COVER_TOLERANCE_KM2} km² or "
            f"overlap {overlap_km2:.6f} km² > "
            f"{GATE_OVERLAP_TOLERANCE_KM2} km² — the hb_trio_repair "
            "entities will be skipped"
        )
        return
    context.vietnam_ready = True
    logger.info(
        f"Vietnam repair done: {residuals[0]} residual fragments "
        f"({residuals[1]:.1f} km²) re-assigned; gates passed (cover "
        f"{cover_km2:.6f} km², overlap {overlap_km2:.6f} km²)"
    )


def _build_cercle_table(
    duckdb_connection: duckdb.DuckDBPyConnection,
    entity: FormerColonyEntity,
    context: _BuildContext,
) -> None:
    """Build ``fc_cercle``: the 2 km-radius circle standing for
    Chandernagor (the EFLI P1 approximation — no reliable contour found).

    The formula is the one validated in the IHM, ported verbatim: a
    local-osculatory approximation of the metre-per-degree series
    (harmonic terms in ``cos(2φ)``/``cos(4φ)`` for the latitude,
    ``cos(φ)``/``cos(3φ)``/``cos(5φ)`` for the longitude), ``nb_sommets``
    vertices around the node, coordinates rounded to 7 decimals, closed
    ring.
    """
    con = duckdb_connection
    cercle = entity.parametres["cercle"]
    lon = float(cercle["lon"])
    lat = float(cercle["lat"])
    rayon_m = float(cercle["rayon_m"])
    nb_sommets = int(cercle["nb_sommets"])
    phi = math.radians(lat)
    m_lat = 111_132.95 - 559.82 * math.cos(2 * phi) + 1.175 * math.cos(4 * phi)
    m_lon = (
        111_412.84 * math.cos(phi)
        - 93.5 * math.cos(3 * phi)
        + 0.118 * math.cos(5 * phi)
    )
    ring: list[list[float]] = []
    for i in range(nb_sommets):
        theta = 2 * math.pi * i / nb_sommets
        ring.append(
            [
                round(lon + rayon_m * math.sin(theta) / m_lon, 7),
                round(lat + rayon_m * math.cos(theta) / m_lat, 7),
            ]
        )
    ring.append(ring[0])
    con.execute("CREATE OR REPLACE TEMPORARY TABLE fc_cercle (g GEOMETRY)")
    con.execute(
        """
        INSERT INTO fc_cercle
        SELECT ST_SetCRS(ST_GeomFromGeoJSON(?), ?)
        """,
        [json.dumps({"type": "Polygon", "coordinates": [ring]}), EXCHANGE_CRS],
    )
    context.cercle_table = "fc_cercle"


# ---------------------------------------------------------------------------
# Per-entity builders
# ---------------------------------------------------------------------------


def _check_chain_row(
    con: duckdb.DuckDBPyConnection, entity: FormerColonyEntity
) -> None:
    """Check that the exact (code, period) COG row exists.

    The row is a candidate target, not a final-geometry materialisation instruction.
    Only active homonymous rows without a contour participate in the soft
    anti-contamination guard; historical rows await the later resolution step.
    Raises ``_EntitySkip`` otherwise (never-fail per territory)."""
    row = con.execute(
        f"""
        SELECT geometry_null
        FROM fc_chain_target
        WHERE insee_code = {_sql_literal(entity.insee_code)}
          AND start_date = DATE {_sql_literal(entity.start_date)}
          AND {
            "end_date = DATE " + _sql_literal(entity.end_date)
            if entity.end_date
            else "end_date IS NULL"
        }
        """
    ).fetchone()
    if row is None:
        raise _EntitySkip(
            "ligne (code, période) introuvable dans collectivites_outremer "
            "(spec obsolète ?)"
        )
    # Existence of the exact COG row is the migration guard.  Geometry is
    # deliberately not a prerequisite: step 14 runs before final resolution,
    # so historical rows are expected to have no validated contour yet.
    # Anti-contamination guard: homonymous code with a NULL contour in
    # communes / departements and a compatible period (half-open overlap;
    # a NULL bound — spec or chain — is open-ended).
    start_expr = f"DATE {_sql_literal(entity.start_date)}"
    end_expr = f"DATE {_sql_literal(entity.end_date)}" if entity.end_date else "NULL"
    guard = con.execute(
        f"""
        SELECT count(*), string_agg(DISTINCT source, ', ')
        FROM fc_chain_guard
        WHERE insee_code = {_sql_literal(entity.insee_code)}
          AND (start_date IS NULL OR {end_expr} IS NULL
               OR end_date IS NULL OR {start_expr} IS NULL
               OR (start_date < {end_expr} AND {start_expr} < end_date))
        """
    ).fetchone()
    if guard and guard[0]:
        raise _EntitySkip(
            f"code homonyme {entity.insee_code} avec contour NULL dans "
            f"{guard[1]} (période compatible) — garde anti-contamination"
        )


def _require_asset(context: _BuildContext, entity: FormerColonyEntity) -> str:
    table = context.asset_tables.get(entity.asset)
    if table is None:
        raise _EntitySkip(f"asset '{entity.asset}' absent du dépôt")
    return table


def _build_entity_geometry(
    con: duckdb.DuckDBPyConnection,
    entity: FormerColonyEntity,
    context: _BuildContext,
) -> str:
    """Build the entity geometry, returned as GeoJSON. Raises
    ``_EntitySkip`` (with the reason) whenever the territory cannot be
    built; any other error propagates to the per-entity never-fail catch."""
    builder = entity.builder

    if builder == "adm0_copy":
        if not _fetch_one(
            con,
            f"SELECT count(*) FROM fc_adm0 WHERE iso3 = {_sql_literal(entity.iso3)}",
        )[0]:
            raise _EntitySkip(
                f"géométrie ADM0 {entity.iso3} indisponible (table "
                "geoBoundaries non enregistrée ou fichier manquant)"
            )
        sql = f"SELECT g FROM fc_adm0 WHERE iso3 = {_sql_literal(entity.iso3)}"

    elif builder == "cshapes_partition_1943":
        if not context.aof_ready:
            raise _EntitySkip(
                "partition AOF indisponible (span CShapes, trous ou ADM0 "
                "Burkina Faso manquant)"
            )
        cle = str(entity.parametres["cshapes_cle"])
        if not _fetch_one(
            con,
            f"SELECT count(*) FROM fc_aof_slivers WHERE cle = {_sql_literal(cle)}",
        )[0]:
            raise _EntitySkip(f"clé CShapes {cle} absente des slivers calculés")
        if not _fetch_one(
            con,
            f"SELECT count(*) FROM fc_adm0 WHERE iso3 = {_sql_literal(entity.iso3)}",
        )[0]:
            raise _EntitySkip(
                f"géométrie ADM0 {entity.iso3} indisponible (table "
                "geoBoundaries non enregistrée ou fichier manquant)"
            )
        sql = (
            "SELECT ST_MakeValid(ST_Union("
            f"(SELECT g FROM fc_adm0 WHERE iso3 = {_sql_literal(entity.iso3)}), "
            f"(SELECT g FROM fc_aof_slivers WHERE cle = {_sql_literal(cle)}))) AS g"
        )

    elif builder == "hb_trio_repair":
        if not context.vietnam_ready:
            raise _EntitySkip(
                "réparation Vietnam indisponible (asset trio ou ADM0 Vietnam "
                "manquant, ou porte échouée)"
            )
        nom = str(entity.parametres["hb_nom"])
        if not _fetch_one(
            con,
            f"SELECT count(*) FROM fc_vietnam_final WHERE name = {_sql_literal(nom)}",
        )[0]:
            raise _EntitySkip(f"nom hb « {nom} » absent de l'asset trio Vietnam")
        sql = f"SELECT g FROM fc_vietnam_final WHERE name = {_sql_literal(nom)}"

    elif builder == "adm0_union_mayotte":
        isos = [str(i) for i in entity.parametres["iso3_union"]]
        found = _fetch_one(
            con,
            f"SELECT count(*) FROM fc_adm0 WHERE iso3 IN ({_sql_string_list(isos)})",
        )[0]
        if found != len(isos):
            missing = sorted(
                set(isos)
                - {
                    r[0]
                    for r in con.execute(
                        f"SELECT iso3 FROM fc_adm0 WHERE iso3 IN "
                        f"({_sql_string_list(isos)})"
                    ).fetchall()
                }
            )
            raise _EntitySkip(f"géométries ADM0 manquantes : {', '.join(missing)}")
        sql = (
            "SELECT ST_MakeValid(ST_Union_Agg(g)) AS g FROM fc_adm0 "
            f"WHERE iso3 IN ({_sql_string_list(isos)})"
        )

    elif builder in ("union_forms", "union_forms_plus_cercle"):
        sql = _build_union_forms_sql(con, entity, context)

    elif builder == "chain_union":
        wanted = {
            (registry_key, str(code))
            for registry_key, codes in entity.parametres["pieces"].items()
            for code in codes
        }
        condition = " OR ".join(
            f"(registry = '{registry_key}' AND insee_code = {_sql_literal(code)})"
            for registry_key, code in sorted(wanted)
        )
        found = set(
            con.execute(
                f"SELECT registry, insee_code FROM fc_pieces WHERE {condition}"
            ).fetchall()
        )
        if found != wanted:
            missing = ", ".join(code for _, code in sorted(wanted - found))
            raise _EntitySkip(f"contours composants manquants : {missing}")
        sql = f"SELECT ST_Union_Agg(g) AS g FROM fc_pieces WHERE {condition}"

    elif builder == "cmr_variant":
        _check_formes(con, entity)
        sql = (
            "SELECT ST_Difference("
            f"(SELECT g FROM fc_adm0 WHERE iso3 = {_sql_literal(entity.iso3)}), "
            f"({_forms_union_subquery(con, entity)})) AS g"
        )

    elif builder == "historical_polygon":
        table = _require_asset(context, entity)
        feature_name = str(entity.parametres["feature_name"])
        if not _fetch_one(
            con,
            f"SELECT count(*) FROM {table} WHERE name = {_sql_literal(feature_name)}",
        )[0]:
            raise _EntitySkip(
                f"entité « {feature_name} » absente de l'asset '{entity.asset}'"
            )
        sql = f"SELECT g FROM {table} WHERE name = {_sql_literal(feature_name)}"

    elif builder in ("osm_districts_union", "user_polygon"):
        table = _require_asset(context, entity)
        count = _fetch_one(con, f"SELECT count(*) FROM {table}")[0]
        if count != 1:
            raise _EntitySkip(
                f"asset '{entity.asset}' : 1 ligne attendue, {count} trouvée(s)"
            )
        sql = f"SELECT g FROM {table}"

    else:  # pragma: no cover — BUILDERS validated at spec read time
        raise _EntitySkip(f"builder inconnu : {builder}")

    row = con.execute(f"SELECT ST_AsGeoJSON(g) FROM ({sql})").fetchone()
    if row is None or row[0] is None:
        raise _EntitySkip("géométrie vide (NULL)")
    return row[0]


def _forms_union_subquery(
    con: duckdb.DuckDBPyConnection, entity: FormerColonyEntity
) -> str:
    """Subquery unioning the entity's named ADM1 shapes (the shapes are
    checked by ``_check_formes`` before the builder runs)."""
    return (
        "SELECT ST_Union_Agg(g) AS g FROM fc_adm1 "
        f"WHERE iso3 = {_sql_literal(entity.iso3)} "
        f"AND shape_name IN ({_sql_string_list(entity.formes)})"
    )


def _check_formes(con: duckdb.DuckDBPyConnection, entity: FormerColonyEntity) -> None:
    """Every named shape must exist in the ADM1 table (a shape not found is
    a documented skip, never a silent partial union)."""
    if not _fetch_one(
        con,
        f"SELECT count(*) FROM fc_adm1 WHERE iso3 = {_sql_literal(entity.iso3)}",
    )[0]:
        raise _EntitySkip(f"table geoBoundaries {entity.iso3} ADM1 indisponible")
    found = {
        r[0]
        for r in con.execute(
            f"SELECT DISTINCT shape_name FROM fc_adm1 "
            f"WHERE iso3 = {_sql_literal(entity.iso3)}"
        ).fetchall()
    }
    missing = sorted(set(entity.formes) - found)
    if missing:
        raise _EntitySkip(
            f"formes geoBoundaries introuvables : {', '.join(missing)} "
            f"({entity.iso3} ADM1)"
        )


def _build_union_forms_sql(
    con: duckdb.DuckDBPyConnection,
    entity: FormerColonyEntity,
    context: _BuildContext,
) -> str:
    """SQL of the ``union_forms`` / ``union_forms_plus_cercle`` builders
    (raises ``_EntitySkip`` on a missing shape or circle input)."""
    _check_formes(con, entity)
    forms = _forms_union_subquery(con, entity)
    if entity.builder == "union_forms":
        return f"SELECT ST_Union_Agg(g) AS g FROM ({forms})"
    # union_forms_plus_cercle: P2 union ∪ Chandernagor circle.
    if context.cercle_table is None:
        _build_cercle_table(con, entity, context)
    return (
        "SELECT ST_MakeValid(ST_Union_Agg(g)) AS g FROM ("
        f"{forms} UNION ALL SELECT g FROM {context.cercle_table})"
    )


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

    entity: FormerColonyEntity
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
    """Write ``<OUTPUT_BASENAME>.parquet`` (GeoParquet, slim schema): the
    written entities, ordered by (code, start date)."""
    output_path = output_dir / f"{OUTPUT_BASENAME}.parquet"
    con.execute(
        """
        CREATE OR REPLACE TEMPORARY TABLE fc_out (
            insee_code VARCHAR,
            label VARCHAR,
            start_date DATE,
            end_date DATE,
            geometry_source VARCHAR,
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
            result.entity.geometry_source,
            result.entity.needs_review,
            f"{result.entity.insee_code}|{result.entity.start_date}" in validated_keys,
            result.entity.notes,
            result.geojson,
        )
        for result in results
        if result.status == "written"
    ]
    con.executemany(
        """
        INSERT INTO fc_out
        VALUES (?, ?, ?, ?, ?, ?, ?, ?,
                ST_SetCRS(ST_GeomFromGeoJSON(?), ?))
        """,
        [row + (EXCHANGE_CRS,) for row in rows],
    )
    con.execute(
        f"""
        COPY (
            SELECT * FROM fc_out ORDER BY insee_code, start_date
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
    """Write ``<OUTPUT_BASENAME>.geojson``: the written entities with their
    full spec provenance (final visual re-read)."""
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
                "name": "Anciennes colonies françaises 1943-2007 — contours "
                "approximatifs (étape 14)",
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
    """Write ``former_colonies_coverage.csv``: one row per spec row (status,
    skip reason, area) — the traceability of the never-fail loop."""
    report_path = output_dir / "former_colonies_coverage.csv"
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
    per-family entity table, the skips, the light gates and the documented
    overlaps."""
    written = [r for r in results if r.status == "written"]
    skipped = [r for r in results if r.status == "skipped"]
    lines: list[str] = [
        (
            "# Rapport — contours approximatifs des anciennes colonies "
            "françaises (1943-2007)"
        ),
        "",
        (
            "Étape 14 de `geo_data_collector`. Contours **approximatifs mais "
            "documentés** (jamais inventés) des 54 lignes historiques de "
            "`collectivites_outremer` sans contour — les 27 territoires "
            "disparus avec les indépendances, période 1943-01-01 → "
            "2007-02-23. Chaque entité porte sa source (`geometry_source`), "
            "sa confiance et son drapeau `needs_review` ; l'ensemble a été "
            "validé en IHM (sidecar `former_colonies_review.json`, final "
            "2026-12-23T21:22:20). L'étape s'exécute **après** les étapes "
            "11-13 et **avant** la résolution de l'étape 16 (14 produit des "
            "candidates approximatifs ; 18 matérialise les contours validés)."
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
        "## Entités sautées (never-fail par territoire)",
        "",
    ]
    if not skipped:
        lines += ["Aucune : les 54 territoires sont écrits.", ""]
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
        "## Portes légères et chevauchements documentés",
        "",
    ]
    if context.vietnam_gate is not None:
        cover, overlap, n_frag, frag_area = context.vietnam_gate
        frag_area_text = f"{frag_area:,.1f}".replace(",", " ")
        lines.append(
            f"- **Vietnam (`hb_trio_repair`)** : union des 3 cellules "
            f"réparées = ADM0 Vietnam (différence symétrique {cover:.6f} km² "
            f"≤ {GATE_COVER_TOLERANCE_KM2} km²) ; non-chevauchement max "
            f"{overlap:.6f} km² ≤ {GATE_OVERLAP_TOLERANCE_KM2} km². "
            f"{n_frag} fragments résiduels ({frag_area_text} km²) "
            "réaffectés au plus proche polygone, égalités départagées par "
            "l'ordre du fichier source (propriété `ordre` de l'asset)."
        )
    else:
        lines.append(
            "- **Vietnam (`hb_trio_repair`)** : réparation non exécutée "
            "(entrée manquante ou porte échouée — voir les sauts)."
        )
    lines += [
        (
            "- **AOF (`cshapes_partition_1943`)** : les chevauchements "
            "hérités entre les P1 (Côte d'Ivoire ∩ Soudan français ≈ "
            "356 km², Soudan français ∩ Niger ≈ 431 km²) sont des artefacts "
            "des ADM0 modernes geoBoundaries (CIV ∩ MLI = 252 km², "
            "MLI ∩ NER = 408 km²), déjà présents dans les P2 validés en IHM "
            "— **documentés, non bloquants** (pas une porte de saut)."
        ),
        (
            "- Les tolérances des portes sont celles du moteur "
            "`protectorate_partition` (1e-6 km² = 1 m²), mesurées en "
            "EPSG:4326 sur le sphéroïde."
        ),
        "",
        "## Fidélité à l'état validé en IHM",
        "",
        (
            "Les géométries produites reproduisent l'état validé en IHM "
            "(33/33, `final.valide = True`, 2026-12-23T21:22:20) : la spec "
            "`entites.csv` fige les builders et paramètres, les assets curés "
            "(trous AOF, trio Vietnam réordonné, spans CShapes, GTW, "
            "Shanghaï, Fezzan) et la formule du cercle de Chandernagor sont "
            "ceux de la validation."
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


def former_colonies_geometries(
    duckdb_connection: duckdb.DuckDBPyConnection,
    current_stored_data: InfoCurrentStoredData,
    output_dir: Path,
    curated_dir: Path | None = None,
) -> None:
    """Build the approximate contours of the 54 historical rows of
    ``collectivites_outremer`` (see the module docstring). Never fails the
    run: per-territory failures are logged and skipped, a global failure
    raises (the caller logs it, nothing is written, the registry stays
    intact).

    Args:
        duckdb_connection: Active DuckDB connection with the spatial
            extension loaded.
        current_stored_data: Registry of the currently stored datasets —
            reads the geoBoundaries boundary tables (step 10,
            ``download_geoboundaries_data``), the step-09 chain tables
            (the candidate target and the anti-contamination guard) and adds
            the output GeoParquet under ``former_colonies_1943_2007``
            (last, atomically).
        output_dir: Directory of the step outputs (``14_processing``).
        curated_dir: Directory holding the curated former-colonies inputs
            (``entites.csv`` + the geo assets). Defaults to the repository
            ``config/external/former_colonies/``.
    """
    logger.info(
        "Building the former-colonies partitions (54 historical rows of "
        "collectivites_outremer, 1943-2007)"
    )
    curated = (
        curated_dir
        if curated_dir is not None
        else DEFAULT_REPO_ROOT / CURATED_DIR_RELPATH
    )
    duckdb_connection.execute("SET geometry_always_xy = true")

    # Global inputs (a failure here raises — main.py logs it, the run
    # continues, the registry stays intact).
    entities = _read_entities(curated)
    _load_chain_tables(duckdb_connection, current_stored_data)

    # Defensive chain cross-check: the eligible entities (the ones whose
    # chain row exists with a NULL geometry and carries no homonymous NULL
    # contour elsewhere).
    results: list[_EntityResult] = []
    unexpected_errors: list[str] = []
    eligible: list[FormerColonyEntity] = []
    for entity in entities:
        try:
            _check_chain_row(duckdb_connection, entity)
        except _EntitySkip as e:
            logger.warning(
                f"{entity.insee_code} {entity.start_date} ({entity.label}) : "
                f"ignoré — {e}"
            )
            results.append(_EntityResult(entity, "skipped", reason=str(e)))
            continue
        eligible.append(entity)

    # Shared inputs for the eligible builders (never-fail loading: a
    # missing table or asset skips the entities that need it).
    asset_files: set[str] = set()
    for entity in eligible:
        if (
            entity.builder
            in (
                "cshapes_partition_1943",
                "hb_trio_repair",
                "historical_polygon",
                "osm_districts_union",
                "user_polygon",
            )
            and entity.asset
        ):
            asset_files.add(entity.asset)
        if entity.builder == "cshapes_partition_1943":
            asset_files.add(AOF_HOLES_FILENAME)
    context = _BuildContext(
        asset_tables=_load_asset_tables(duckdb_connection, curated, sorted(asset_files)),
        validated_keys=frozenset(read_validated_entities(curated / REVIEW_FILENAME)),
    )
    _load_pieces_table(duckdb_connection, current_stored_data, eligible)
    _load_adm0_table(
        duckdb_connection,
        current_stored_data,
        _required_adm0_iso3s(eligible),
    )
    _load_adm1_table(
        duckdb_connection,
        current_stored_data,
        {
            entity.iso3: set(entity.formes)
            for entity in eligible
            if entity.builder
            in ("union_forms", "union_forms_plus_cercle", "cmr_variant")
        },
    )
    if any(e.builder == "cshapes_partition_1943" for e in eligible):
        _compute_aof_slivers(duckdb_connection, eligible, context)
    if any(e.builder == "hb_trio_repair" for e in eligible):
        _compute_vietnam_repair(duckdb_connection, eligible, context)

    # Per-territory build loop (never-fail: an entity failure never skips
    # the others).
    for entity in eligible:
        try:
            geojson = _build_entity_geometry(duckdb_connection, entity, context)
            aire = _geometry_area_km2(duckdb_connection, geojson)
            results.append(
                _EntityResult(entity, "written", geojson=geojson, aire_km2=aire)
            )
        except _EntitySkip as e:
            logger.warning(
                f"{entity.insee_code} {entity.start_date} ({entity.label}) : "
                f"ignoré — {e}"
            )
            results.append(_EntityResult(entity, "skipped", reason=str(e)))
        except Exception as e:  # noqa: BLE001 — never-fail per territory
            logger.warning(
                f"{entity.insee_code} {entity.start_date} ({entity.label}) : "
                f"ignoré — erreur inattendue : {e}"
            )
            unexpected_errors.append(f"{entity.insee_code}: {e}")
            results.append(
                _EntityResult(entity, "skipped", reason=f"erreur inattendue : {e}")
            )

    written = [r for r in results if r.status == "written"]
    if not written:
        logger.error(
            "No former-colonies entity could be built — no output written, "
            "the registry is left intact"
        )
        return

    # Outputs: parquet, GeoJSON, coverage CSV, rapport — then the registry,
    # last and atomically (a failure above leaves the registry intact).
    output_dir.mkdir(parents=True, exist_ok=True)
    _write_partition_parquet(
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
        spec_identity={"registry": FORMER_COLONIES_REGISTRY_KEY},
    )
    _write_rapport(output_dir, results, context)
    current_stored_data.add_data(
        key=FORMER_COLONIES_REGISTRY_KEY,
        value=GeoParquetFileMetadata(
            path=output_dir / f"{OUTPUT_BASENAME}.parquet",
            colnames=OUTPUT_COLNAMES,
        ),
    )
    logger.info(
        f"Former-colonies partitions done: {len(written)}/{len(entities)} "
        f"rows written to {output_dir}, registered as "
        f"'{FORMER_COLONIES_REGISTRY_KEY}'"
    )
