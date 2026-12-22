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

The partition machine itself is shared by every protectorate step: this
module provides the Morocco constants and the rapport narrative
(:data:`MOROCCO_PARTITION_SPEC`) to the :mod:`protectorate_partition`
engine — the Tunisia protectorate (step 12) reuses the same engine with its
own spec.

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
domain document, transcription); seeds user-reviewed (Nominatim
ODbL / knowledge, see the ``source`` column of ``seeds.csv``).
"""

from datetime import date
from pathlib import Path

import duckdb

from ..metadata import InfoCurrentStoredData
from .protectorate_partition import (
    BoxExclusion,
    ContainerEntity,
    ProtectoratePartitionSpec,
    run_protectorate_partition,
)

# ---------------------------------------------------------------------------
# Input paths (relative to the repository root)
# ---------------------------------------------------------------------------

# Curated phase-0 inputs (repository configuration, not pipeline data).
SEEDS_DIR_RELPATH = Path("config/external/morocco")

# geoBoundaries inputs: downloaded and converted to GeoParquet by
# ``download_geoboundaries_data`` (step 10, the ``geoboundaries``
# acquisition source) and registered in ``current_stored_data``; this step
# needs the country boundary (ADM0, the emprise base) and the provinces
# (ADM2, the documented exclusion zones).
GEOBOUNDARIES_ISO3 = "MAR"
GEOBOUNDARIES_LEVELS = ("ADM0", "ADM2")

# Registry key of this step's output GeoParquet.
OUTPUT_REGISTRY_KEY = "morocco_protectorate_1943_1956"

# ---------------------------------------------------------------------------
# Constants of the step
# ---------------------------------------------------------------------------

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
# Rapport narrative (the engine writes the structure, this module the text)
# ---------------------------------------------------------------------------

RAPPORT_TITLE = (
    "# Rapport — contours approximatifs du protectorat français du Maroc (1943-1956)"
)

RAPPORT_INTRO = (
    "Étape 11 de `geo_data_collector`. Contours **approximatifs** mais "
    "**partition exacte** (aucune lacune, aucun chevauchement) des 151 "
    "communes COG du protectorat (codes 95101–95791) et de la COM "
    "« Maroc » (95), période 1943-01-01 → 1956-03-02."
)

RAPPORT_METHOD = (
    (
        "1. **Emprise** = Maroc actuel (geoBoundaries ADM0) − zones exclues au "
        "niveau des provinces actuelles (ADM2) : zone espagnole nord + Tanger, "
        "Ifni, Tarfaya, Sahara espagnol. Les parties de la différence sans "
        "aucune graine (artefacts de tessellation des provinces) sont écartées."
    ),
    (
        "2. **Partition** : les 151 graines chef-lieux revues par l'utilisateur "
        f"sont reprojetées en EPSG:{METRIC_CRS[5:]}, un diagramme de Voronoi "
        "(`ST_VoronoiDiagram`) est calculé, chaque cellule est recadrée sur "
        "l'emprise puis reprojetée en EPSG:4326. Partition exacte par "
        "construction. Aucun recalage sur des contours historiques réels "
        "(inexistants en source)."
    ),
    (
        "3. **Enrichissement** : chaque entité porte son statut 1942 et son "
        "parent (annexe BnSp du COG), ses confiances de graine et de statut, et "
        "les indicateurs de qualité (aire, part de l'emprise, distance à la "
        "graine voisine la plus proche)."
    ),
)

RAPPORT_SOURCES = (
    (
        (
            "geoBoundaries MAR ADM0/ADM2 (étape 10 `download_geoboundaries_"
            "data`, tables Parquet `geoboundaries_mar_adm0` / "
            "`geoboundaries_mar_adm2`)"
        ),
        "emprise (Maroc actuel + provinces)",
        "ODbL",
    ),
    (
        (
            "Annexe n°3 du COG « Code du Maroc », BnSp, Lyon 4 mai 1942 (SNS, "
            "ROQUES, n° 1541/T) — transcription visuelle p.05–p16 (200 dpi)"
        ),
        "statuts et parents 1942 (`statuts_1942_bnsp.csv`)",
        "domaine public",
    ),
    (
        ("Graines chef-lieux revues par l'utilisateur (`seeds.csv`, 151/151 « revu »)"),
        "sites des 151 entités",
        "connaissance + Nominatim (ODbL), cf. colonne `source`",
    ),
)

RAPPORT_HYPOTHESES = (
    (
        "**Encoche sud de l'ADM0 geoBoundaries** : entre lon −8,7° et −5,5°, la "
        "frontière sud de l'ADM0 remonte à 28,7–29,6°N au lieu de la vraie "
        "frontière — la région Tan-Tan/Tata (~30 000 km² ; l'aire ADM0 "
        "682 754 km² est inférieure d'environ 30 000 km² aux 712 550 km² "
        "attendus pour le Maroc + le Sahara espagnol) en est exclue. Aucune "
        "graine n'est concernée (la plus au sud est Goulimine 95780 à "
        "28,99°N), mais les bordures sud des cellules Tata (95791), Akka "
        "(95790), Tagounite (95393) et Zagora (95391) sont tronquées. La "
        "province « Tan-Tan » de l'ADM2 est par ailleurs mal placée (~3° à "
        "l'ouest) — défaut de géométrie geoBoundaries, non reconstruit faute de "
        "source fiable."
    ),
    (
        "**Oued Ed-Dahab reconfiguré** : la géométrie geoBoundaries est "
        "corrompue (MULTIPOLYGON 1 706 parties, plus grande partie mal placée à "
        "l'ouest, 33 parties polluantes au nord). La bande Est du Sahara "
        "espagnol est reconstruite par une boîte "
        f"{OUED_EDDAHAB_BOX} recadrée sur le Maroc, au sud d'Assa-Zag "
        "(confiance moyenne)."
    ),
    (
        "**Larache, Fahs-Anjra, M'diq-Fnideq, Driouch** retranchés avec une "
        "confiance moyenne (limites espagnole/internationale de 1943-1956 à "
        "affiner)."
    ),
    (
        "**Coupes au niveau provincial** : Ifni, Tarfaya et le Sahara espagnol "
        "sont retranchés au niveau des provinces actuelles, pas des limites "
        "historiques exactes (confiance haute pour le principe, moyenne pour le "
        "tracé)."
    ),
)

COM_FOLLOWUP_NOTE = (
    "La COM 95 (emprise) est également à relire (défauts ADM0 documentés ci-dessus)."
)


# ---------------------------------------------------------------------------
# Step spec (the engine owns the method, this module owns the country)
# ---------------------------------------------------------------------------


def _morocco_hierarchy_note(parents_hors: list[str]) -> str:
    """Hierarchy line of the rapport: the BnSp 1942 counts and the parents
    absent from the 151 seed codes (circles, sectors or groups not coded in
    the project COG)."""
    return (
        "Hiérarchie BnSp 1942 : 16 territoires et 135 unités sur les 151 ; "
        f"{len(parents_hors)} parents distincts sont absents des 151 codes "
        f"(circonscriptions, secteurs ou groups non codés au COG projet) : "
        f"{', '.join(parents_hors)}."
    )


MOROCCO_PARTITION_SPEC = ProtectoratePartitionSpec(
    # Identity of the step.
    step_number=11,
    country_en="Morocco",
    emprise_base_label="Maroc actuel",
    iso3=GEOBOUNDARIES_ISO3,
    geoboundaries_levels=GEOBOUNDARIES_LEVELS,
    metric_crs=METRIC_CRS,
    start_date=PROTECTORATE_START_DATE,
    end_date=PROTECTORATE_END_DATE,
    containers=(
        ContainerEntity(
            insee_code=COM_MAROC_INSEE_CODE,
            label=COM_MAROC_LABEL,
            notes=COM_MAROC_NOTES,
        ),
    ),
    geometry_source=GEOMETRY_SOURCE,
    output_registry_key=OUTPUT_REGISTRY_KEY,
    output_basename="maroc_cog_1943_1956",
    emprise_feature_name="Emprise du protectorat français du Maroc (1943-1956)",
    curated_dir_relp=SEEDS_DIR_RELPATH,
    seeds_filename="seeds.csv",
    statuts_filename="statuts_1942_bnsp.csv",
    expected_seed_count=151,
    # Emprise construction: ADM2 exclusions + rebuilt Oued Ed-Dahab box;
    # the seedless parts of the difference are tessellation artifacts.
    excluded_shapes=EXCLUDED_PROVINCES,
    box_exclusions=(
        BoxExclusion(
            box=OUED_EDDAHAB_BOX,
            motif="Sahara espagnol (bande Est, Oued Ed-Dahab reconfiguré)",
            confiance="medium",
        ),
    ),
    drop_seedless_parts=True,
    kept_shapes=KEPT_SOUTHERN_PROVINCES,
    # Quality report.
    discordance_codes=DISCORDANCE_CODES,
    quality_parent_flag_column="parent_dans_151",
    region_colors=REGION_COLORS,
    # Rapport narrative.
    rapport_title=RAPPORT_TITLE,
    rapport_intro=RAPPORT_INTRO,
    rapport_method=RAPPORT_METHOD,
    rapport_sources=RAPPORT_SOURCES,
    emprise_section_title="Emprise — retranchements documentés",
    hierarchy_section_title="Partition et hiérarchie 1942",
    rapport_hypotheses=RAPPORT_HYPOTHESES,
    rapport_hierarchy_note=_morocco_hierarchy_note,
    com_followup_note=COM_FOLLOWUP_NOTE,
    apercu_title=(
        " Protectorat français du Maroc (1943-1956) — approximation par\n"
        "partition de Voronoi des 151 chefs-lieux, recadrée sur l'emprise"
    ),
)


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
    (see the module docstring and the :mod:`protectorate_partition` engine).
    Never fails the run: every failure is logged and, when possible, the
    outputs are still written with loud warnings.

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
    run_protectorate_partition(
        spec=MOROCCO_PARTITION_SPEC,
        duckdb_connection=duckdb_connection,
        current_stored_data=current_stored_data,
        output_dir=output_dir,
        seeds_dir=seeds_dir,
    )
