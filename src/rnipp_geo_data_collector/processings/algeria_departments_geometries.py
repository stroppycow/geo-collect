"""Step 13 — approximate contours of the 433 COG entities of the four
French departments of Algeria (1943-01-01 → 1962-07-05) and of the four
département container entities (91 Alger, 92 Oran, 93 Constantine,
94 Territoires du Sud).

Like the Morocco protectorate (step 11) and the Tunisia protectorate
(step 12), the historical contours of the Algerian COG entities are not
deducible from the internal sources (steps 07–09 leave them NULL: the
former departments have no successor in the current COG). This step
builds an **approximate exact partition** of the 1943-1962 Algerian
emprise instead:

1. the **emprise** = the current Algeria (geoBoundaries ADM0) as-is —
   the 1943-1962 French Algeria covers the whole of the current country,
   no documented exclusion zone; the parts carrying no seed are kept
   (``drop_seedless_parts=False``);
2. the **partition**: the 433 user-reviewed chef-lieu seeds (phase 0,
   ``config/external/algeria/seeds.csv``) are reprojected to the metric
   CRS EPSG:32631 (UTM 31N — the bulk of the territory), a Voronoi
   diagram (``ST_VoronoiDiagram``) is computed over them, every cell is
   clipped to the emprise and reprojected back to EPSG:4326 — an exact
   partition by construction (no gap, no overlap);
3. the **ring pairs** (« communes mixtes entourées », user-validated):
   38 mixed communes whose seat was annotated at the town centre of a
   full-exercise commune share its seed point — a plain Voronoi diagram
   would merge 16 of those pairs into a single cell (one commune of
   each pair losing its territory). The paired mixed-commune seeds leave
   the diagram: the full-exercise commune keeps the town core (a 2 km
   disk), the mixed commune receives the ring (its partner's cell minus
   the disk, up to the natural Voronoi boundary) — the partition stays
   exact;
4. each cell is enriched with its 1943-1962 status and parent (the
   département structure, ``config/external/algeria/
   statuts_1943_1962.csv``), cross-checked against the current COG
   communes of step 01, and blocking gates are measured (union =
   emprise, pairwise disjoint, one entity per seed, valid geometries)
   and written to a quality report.

The partition machine itself is shared by every partition step: this
module provides the Algeria constants and the rapport narrative
(:data:`ALGERIA_PARTITION_SPEC`) to the :mod:`protectorate_partition`
engine — the same engine the Morocco (step 11) and Tunisia (step 12)
partitions run. The Algeria variant is the only one with more than one
container entity: the four départements (``union_cells`` containers —
the union of the cells of their communes) replace the single COM =
emprise of the protectorates.

**Pipeline inputs** (this step consumes the chain, not loose files):

- the geoBoundaries ADM0 boundary table (GeoParquet) downloaded and
  converted by ``download_geoboundaries_data`` (step 10, the
  ``geoboundaries`` acquisition source), read from the
  ``current_stored_data`` registry;
- the INSEE COG communes of step 01 (registry key ``insee_communes``,
  re-registered by the merge steps — the latest version of the step-01
  table), used to cross-check the 433 seed codes — a seed code absent
  from the current COG keeps its cell but is flagged for human
  validation.

The step is an add-on deliverable and **never fails the run**: whatever
the outcome (missing input, gate failure), it logs and, when possible,
still writes the outputs with loud warnings in ``rapport.md``. Codes
without a seed or without a status keep NULL attributes instead of
failing.

Outputs (in ``13_processing/``): ``algerie_cog_1943_1962.geojson`` and
``.parquet`` (433 cells + the four départements 91-94, registered in
``current_stored_data`` as ``algeria_departments_1943_1962``),
``emprise_algerie_1943_1962.geojson``, ``emprise_exclusions.csv``,
``rapport_qualite.csv``, ``rapport.md`` and ``apercu.png`` (matplotlib
is optional: the preview is skipped when it is not importable).

Licences: geoBoundaries (ADM0) ODbL; the status table is a transcription
of the COG structure of the four departments (synthetic codes 91xxx-
94xxx, decrees cited in the ``notes`` column); seeds user-reviewed
(Nominatim ODbL / knowledge, see the ``source`` column of
``seeds.csv``).
"""

from datetime import date
from pathlib import Path

import duckdb

from ..metadata import InfoCurrentStoredData
from .protectorate_partition import (
    ContainerEntity,
    ProtectoratePartitionSpec,
    RingPairConfig,
    run_protectorate_partition,
)

# ---------------------------------------------------------------------------
# Input paths (relative to the repository root)
# ---------------------------------------------------------------------------

# Curated phase-0 inputs (repository configuration, not pipeline data).
SEEDS_DIR_RELPATH = Path("config/external/algeria")

# geoBoundaries input: downloaded and converted to GeoParquet by
# ``download_geoboundaries_data`` (step 10, the ``geoboundaries``
# acquisition source) and registered in ``current_stored_data``; this
# step needs the country boundary (ADM0, the emprise base) — no exclusion
# level is fetched for DZA (1943-1962 French Algeria covers the whole of
# the current country).
GEOBOUNDARIES_ISO3 = "DZA"
GEOBOUNDARIES_LEVELS = ("ADM0",)

# Registry key of this step's output GeoParquet.
OUTPUT_REGISTRY_KEY = "algeria_departments_1943_1962"

# ---------------------------------------------------------------------------
# Constants of the step
# ---------------------------------------------------------------------------

# Metric CRS of the partition computations (UTM 31N, central meridian 3°E:
# the bulk of the territory — Algeria spans the UTM zones 30/31/32, the
# distortion grows towards the borders, documented in the rapport).
METRIC_CRS = "EPSG:32631"

DEPARTMENTS_START_DATE = date(1943, 1, 1)
DEPARTMENTS_END_DATE = date(1962, 7, 5)

# Provenance of every geometry written by this step.
GEOMETRY_SOURCE = "external_approx_algeria"

# The four départements are the container entities of the outputs (there is
# no single COM for Algeria — unlike the Morocco COM 95 / Tunisia COM 96):
# each one is the union of the Voronoi cells of its communes
# (``parent_code`` = the département code in the status table). Counts:
# 150 Alger, 145 Oran, 117 Constantine, 21 Territoires du Sud.
CONTAINER_DEPARTEMENTS: tuple[ContainerEntity, ...] = (
    ContainerEntity(
        insee_code="91",
        label="Département d'Alger",
        notes=(
            "conteneur 1943-1962 — union Voronoi de ses 150 cellules ; "
            "voir rapport.md"
        ),
        geometry_kind="union_cells",
        region_code="91",
        region_nom="Alger",
    ),
    ContainerEntity(
        insee_code="92",
        label="Département d'Oran",
        notes=(
            "conteneur 1943-1962 — union Voronoi de ses 145 cellules ; "
            "voir rapport.md"
        ),
        geometry_kind="union_cells",
        region_code="92",
        region_nom="Oran",
    ),
    ContainerEntity(
        insee_code="93",
        label="Département de Constantine",
        notes=(
            "conteneur 1943-1962 — union Voronoi de ses 117 cellules ; "
            "voir rapport.md"
        ),
        geometry_kind="union_cells",
        region_code="93",
        region_nom="Constantine",
    ),
    ContainerEntity(
        insee_code="94",
        label="Département des Territoires du sud de l'Algérie",
        notes=(
            "conteneur 1943-1962 — union Voronoi de ses 21 cellules ; "
            "voir rapport.md"
        ),
        geometry_kind="union_cells",
        region_code="94",
        region_nom="Territoires du sud de l'Algérie",
    ),
)

# « Communes mixtes entourées » ring pairs: a mixed commune whose seat was
# annotated at the town centre of a full-exercise commune (the two seeds
# share the same point for 16 of the 38 pairs) leaves the Voronoi diagram;
# the full-exercise commune keeps the town core (2 km disk), the mixed
# commune receives the ring. The 2 km pairing threshold separates the
# validated pairs (all below 1.4 km) from the nearest non-pair (4.9 km —
# Taher/Strasbourg 93406/93418, normal cells on user decision).
RING_PAIRS = RingPairConfig(
    threshold_m=2000.0,
    core_radius_m=2000.0,
    mixte_statut="Commune mixte",
)

# Fill colors of the preview map, by département code (same palette as the
# partition/quality IHM, which injects the same mapping).
REGION_COLORS: dict[str, str] = {
    "91": "#4477AA",  # Alger
    "92": "#228833",  # Oran
    "93": "#EE6677",  # Constantine
    "94": "#CCBB44",  # Territoires du sud de l'Algérie
}

# ---------------------------------------------------------------------------
# Rapport narrative (the engine writes the structure, this module the text)
# ---------------------------------------------------------------------------

RAPPORT_TITLE = (
    "# Rapport — contours approximatifs des quatre départements français "
    "d'Algérie (1943-1962)"
)

RAPPORT_INTRO = (
    "Étape 13 de `geo_data_collector`. Contours **approximatifs** mais "
    "**partition exacte** (aucune lacune, aucun chevauchement) des 433 "
    "entités COG des départements d'Alger, d'Oran, de Constantine et des "
    "Territoires du Sud (codes 91101–94494), des 4 entités conteneur "
    "département (91-94), période 1943-01-01 → 1962-07-05."
)

RAPPORT_METHOD = (
    (
        "1. **Emprise** = Algérie actuelle (geoBoundaries ADM0) **telle "
        "quelle** — l'Algérie française de 1943-1962 couvre la totalité du "
        "pays actuel, aucun retranchement documenté. Les parties sans "
        "aucune graine sont **conservées**."
    ),
    (
        "2. **Partition** : les 433 graines chef-lieux revues par "
        "l'utilisateur sont reprojetées en EPSG:32631 (UTM 31N), un "
        "diagramme de Voronoi (`ST_VoronoiDiagram`) est calculé, chaque "
        "cellule est recadrée sur l'emprise puis reprojetée en EPSG:4326. "
        "Partition exacte par construction. Aucun recalage sur des "
        "contours historiques réels (inexistants en source)."
    ),
    (
        "3. **Anneaux périphériques** (« communes mixtes entourées », "
        "liste validée par l'utilisateur) : 38 communes mixtes dont le "
        "siège est annoté au centre urbain d'une commune de plein "
        "exercice (16 paires de graines exactement colocalisées — un "
        "Voronoi brut les fondrait en une cellule unique). La commune de "
        "plein exercice garde le cœur urbain (disque de 2 km de rayon), "
        "la commune mixte reçoit l'anneau (cellule du partenaire moins le "
        "disque, jusqu'à la frontière voronoïenne naturelle) — la "
        "partition reste exacte."
    ),
    (
        "4. **Enrichissement** : chaque entité porte son statut 1943-1962 "
        "et son parent (département), ses confiances de graine et de "
        "statut, et les indicateurs de qualité (aire, part de l'emprise, "
        "distance à la graine voisine la plus proche) ; les portes de "
        "contrôle sont mesurées et le rapport qualité écrit."
    ),
)

RAPPORT_SOURCES = (
    (
        (
            "geoBoundaries DZA ADM0 (étape 10 `download_geoboundaries_"
            "data`, table Parquet `geoboundaries_dza_adm0`)"
        ),
        "emprise (Algérie actuelle)",
        "ODbL",
    ),
    (
        (
            "Structure COG 1943-1962 des quatre départements (codes "
            "synthétiques 91xxx-94xxx calculés par l'étape 04 du pipeline ; "
            "statuts déduits des suffixes de libellés COG et des décrets "
            "cités en note — dont le décret du 28 juin 1956 transformant "
            "les communes mixtes en communes de plein exercice)"
        ),
        "statuts et parents 1943-1962 (`statuts_1943_1962.csv`)",
        "transcription COG projet",
    ),
    (
        (
            "Graines chef-lieux revues par l'utilisateur (`seeds.csv`, "
            "433/433 « revu »)"
        ),
        "sites des 433 entités",
        "connaissance + Nominatim (ODbL), cf. colonne `source`",
    ),
)

RAPPORT_HYPOTHESES = (
    (
        "**Emprise = ADM0 tel quel** : l'Algérie française 1943-1962 "
        "couvre l'Algérie actuelle ; aucun retranchement documenté, les "
        "parties sans graine sont conservées (le COG ne les porte pas "
        "comme communes)."
    ),
    (
        "**38 paires d'anneaux** (« communes mixtes entourées », liste "
        "validée par l'utilisateur : 29 paires déclarées + 8 paires "
        "homonymes + Biskra) : seuil d'appariement 2 km — les 38 paires "
        "sont toutes à ≤ 1,4 km, le cas non appairé le plus proche est à "
        "4,9 km (Taher 93406 ↔ Strasbourg 93418 : deux cellules normales, "
        "décision utilisateur). Rayon du cœur urbain 2 km uniforme ; les "
        "52 autres communes mixtes gardent une cellule normale. La graine "
        "de la commune mixte (même point que son partenaire) est dans le "
        "disque du partenaire : la porte « graines couvertes » la vérifie "
        "sur la cellule partenaire."
    ),
    (
        "**Biskra (93211 / 94302)** : même point, deux départements — la "
        "ville de Biskra était une enclave civile du département de "
        "Constantine au sein des Territoires du Sud (loi du 24 décembre "
        "1902 : régime militaire et financier spécifique pour le Sud). La "
        "paire d'anneaux traverse la limite départementale : 94302 "
        "(commune mixte, dép. 94) reçoit l'anneau autour de 93211 "
        "(commune de plein exercice, dép. 93)."
    ),
    (
        "**91322 Vesoul-Bénian** : réannoté en phase 0 — distinct de "
        "91151 Guyotville (tous deux renommés « Aïn Benian » en 1965 "
        "mais communes différentes) ; 91322 est localisé à 15,6 km de "
        "Miliana (groupe COG 913)."
    ),
    (
        "**CRS UTM 31N (EPSG:32631)** : l'Algérie s'étend sur trois zones "
        "UTM (30/31/32) ; la 31N est retenue (méridien central 3°E — le "
        "plus gros du territoire) ; la distorsion croît vers les "
        "frontières — partition approchée, exacte dans le CRS de "
        "calcul."
    ),
    (
        "**Groupe COG 91** : le COG ne compte que 5 groupes pour le "
        "département 91 (911 Alger, 912 Médéa, 913 Miliana, 914 "
        "Orléansville, 915 Tizi-Ouzou) — Blida (91125) et Aumale "
        "(91117) y sont de simples rangs dans 911 (la structure « 2 = "
        "Blida, 7 = Aumale » vient du redécoupage 1955-58). Sans impact "
        "sur la partition (hiérarchie = département)."
    ),
    (
        "**6 territoires sahariens** (94192 Touat, 94193 Gourara, 94194 "
        "La-Saoura, 94492 Tidikelt, 94493 Ajjer, 94494 Hoggar — statut "
        "« Territoire saharien ») : cellules normales sur de vastes "
        "espaces ; la règle RR ≥ 11 du COG ne s'applique pas "
        "strictement au département 94 (le 3e chiffre code les 4 "
        "territoires du Sud)."
    ),
)

NO_EXCLUSION_NOTE = (
    "Aucun retranchement documenté : l'emprise est l'ADM0 algérien tel "
    "quel — l'Algérie française de 1943-1962 couvre la totalité du pays "
    "actuel. Les parties sans graine sont conservées."
)

CONTAINER_FOLLOWUP_NOTE = (
    "Les 4 entités conteneur (91-94, unions Voronoi de leurs cellules) "
    "sont également à relire (hypothèses documentées ci-dessus)."
)


# ---------------------------------------------------------------------------
# Step spec (the engine owns the method, this module owns the country)
# ---------------------------------------------------------------------------


def _algeria_hierarchy_note(parents_hors: list[str]) -> str:
    """Hierarchy line of the rapport: the 1943-1962 structure (433
    entities on the four départements) and the parents absent from the
    seed codes — the départements themselves, container entities by
    construction (their absence from the 433 codes is structural, not a
    gap)."""
    return (
        "Hiérarchie 1943-1962 : les 433 entités se répartissent sur les "
        "4 départements (150 Alger, 145 Oran, 117 Constantine, 21 "
        "Territoires du Sud). Les parents codés — "
        f"{', '.join(parents_hors) if parents_hors else 'aucun'} — sont "
        "les départements eux-mêmes : des entités conteneur (union "
        "Voronoi de leurs cellules, écrites après les cellules dans les "
        "sorties), pas des graines — leur absence des 433 codes est "
        "structurelle."
    )


ALGERIA_PARTITION_SPEC = ProtectoratePartitionSpec(
    # Identity of the step.
    step_number=13,
    country_en="Algeria",
    emprise_base_label="Algérie actuelle",
    iso3=GEOBOUNDARIES_ISO3,
    geoboundaries_levels=GEOBOUNDARIES_LEVELS,
    metric_crs=METRIC_CRS,
    start_date=DEPARTMENTS_START_DATE,
    end_date=DEPARTMENTS_END_DATE,
    containers=CONTAINER_DEPARTEMENTS,
    geometry_source=GEOMETRY_SOURCE,
    output_registry_key=OUTPUT_REGISTRY_KEY,
    output_basename="algerie_cog_1943_1962",
    emprise_feature_name=(
        "Emprise de l'Algérie actuelle (ADM0) — départements français "
        "d'Algérie 1943-1962"
    ),
    emprise_collection_name="emprise_algerie_1943_1962",
    emprise_filename="emprise_algerie_1943_1962.geojson",
    curated_dir_relp=SEEDS_DIR_RELPATH,
    seeds_filename="seeds.csv",
    statuts_filename="statuts_1943_1962.csv",
    statut_period_label="1943-1962",
    expected_seed_count=433,
    # Emprise construction: no documented exclusion — 1943-1962 French
    # Algeria covers the whole of the current country; the seedless parts
    # are kept.
    drop_seedless_parts=False,
    # Ring pairs (« communes mixtes entourées », user-validated).
    ring_pairs=RING_PAIRS,
    # Quality report.
    quality_parent_flag_column="parent_dans_433",
    region_colors=REGION_COLORS,
    # Rapport narrative.
    rapport_title=RAPPORT_TITLE,
    rapport_intro=RAPPORT_INTRO,
    rapport_method=RAPPORT_METHOD,
    rapport_sources=RAPPORT_SOURCES,
    emprise_section_title="Emprise — ADM0 algérien tel quel",
    hierarchy_section_title="Partition et hiérarchie 1943-1962",
    no_exclusion_note=NO_EXCLUSION_NOTE,
    rapport_hypotheses=RAPPORT_HYPOTHESES,
    rapport_hierarchy_note=_algeria_hierarchy_note,
    com_followup_note=CONTAINER_FOLLOWUP_NOTE,
    apercu_title=(
        " Départements français d'Algérie (1943-1962) — approximation par\n"
        "partition de Voronoi des 433 chefs-lieux (+ 38 anneaux de communes\n"
        "mixtes), recadrée sur l'emprise"
    ),
)


# ---------------------------------------------------------------------------
# Step entry point
# ---------------------------------------------------------------------------


def algeria_departments_geometries(
    duckdb_connection: duckdb.DuckDBPyConnection,
    current_stored_data: InfoCurrentStoredData,
    output_dir: Path,
    seeds_dir: Path | None = None,
) -> None:
    """Build the approximate partition of the four French departments of
    Algeria, 1943-1962 (see the module docstring and the
    :mod:`protectorate_partition` engine). Never fails the run: every
    failure is logged and, when possible, the outputs are still written
    with loud warnings.

    Args:
        duckdb_connection: Active DuckDB connection with the spatial
            extension loaded.
        current_stored_data: Registry of the currently stored datasets —
            reads the geoBoundaries ADM0 boundary table (step 10,
            ``download_geoboundaries_data``) and the step-01 INSEE COG
            communes (cross-check of the seed codes), and registers the
            output GeoParquet.
        output_dir: Directory of the step outputs (``13_processing``).
        seeds_dir: Directory holding the curated phase-0 inputs
            (``seeds.csv``, ``statuts_1943_1962.csv``). Defaults to the
            repository ``config/external/algeria/``.
    """
    run_protectorate_partition(
        spec=ALGERIA_PARTITION_SPEC,
        duckdb_connection=duckdb_connection,
        current_stored_data=current_stored_data,
        output_dir=output_dir,
        seeds_dir=seeds_dir,
    )