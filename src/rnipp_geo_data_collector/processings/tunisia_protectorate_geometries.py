"""Step 12 — approximate contours of the 114 COG entities of the French
protectorate of Tunisia (1943-01-01 → 1956-03-20) and of the COM « Tunisie »
(96).

Like the Morocco protectorate (step 11), the historical contours of the
Tunisian COG entities are not deducible from the internal sources (steps
07–09 leave them NULL: the former protectorate has no successor in the
COG). This step builds an **approximate exact partition** of the
protectorate emprise instead:

1. the **emprise** = the current Tunisia (geoBoundaries ADM0) as-is — the
   1943-1956 protectorate covers the whole of the current country, no
   documented exclusion zone to subtract (unlike Morocco: no Spanish zone,
   no Tangier, no Ifni…); the parts carrying no seed are kept (the COG
   does not carry them as communes but they are real protectorate
   territories: Kerkennah, Zembretta, La Galite…);
2. the **partition**: the 114 user-reviewed chef-lieu seeds (phase 0,
   ``config/external/tunisia/seeds.csv``) are reprojected to the metric CRS
   EPSG:32632 (UTM 32N — the whole protectorate fits in it), a Voronoi
   diagram (``ST_VoronoiDiagram``) is computed over them, every cell is
   clipped to the emprise and reprojected back to EPSG:4326 — an exact
   partition by construction (no gap, no overlap);
3. each cell is enriched with its 1943-1956 status and parent (the 19 civil
   contrôles of 1931 extended by the decree dates of the 67 communes
   created during the protectorate, ``config/external/tunisia/
   statuts_1943_1956.csv``), cross-checked against the current COG
   communes of step 01, and blocking gates are measured (union = emprise,
   pairwise disjoint, one entity per seed, valid geometries) and written to
   a quality report.

The partition machine itself is shared by every protectorate step: this
module provides the Tunisia constants and the rapport narrative
(:data:`TUNISIA_PARTITION_SPEC`) to the :mod:`protectorate_partition`
engine — the same engine the Morocco protectorate (step 11) runs.

**Pipeline inputs** (this step consumes the chain, not loose files):

- the geoBoundaries ADM0 boundary table (GeoParquet) downloaded and
  converted by ``download_geoboundaries_data`` (step 10, the
  ``geoboundaries`` acquisition source), read from the
  ``current_stored_data`` registry;
- the INSEE COG communes of step 01 (registry key ``insee_communes``,
  re-registered by the merge steps — the latest version of the step-01
  table), used to cross-check the 114 seed codes — a seed code absent
  from the current COG keeps its cell but is flagged for human
  validation.

The step is an add-on deliverable and **never fails the run**: whatever the
outcome (missing input, gate failure), it logs and, when possible, still
writes the outputs with loud warnings in ``rapport.md``. Codes without a
seed or without a status keep NULL attributes instead of failing.

Outputs (in ``12_processing/``): ``tunisie_cog_1943_1956.geojson`` and
``.parquet`` (114 entities + the COM 96 = emprise, registered in
``current_stored_data`` as ``tunisia_protectorate_1943_1956``),
``emprise_protectorat.geojson``, ``emprise_exclusions.csv``,
``rapport_qualite.csv``, ``rapport.md`` and ``apercu.png`` (matplotlib is
optional: the preview is skipped when it is not importable).

Licences: geoBoundaries (ADM0) ODbL; the historical status table is a
transcription of Fitoussi & Benazet (1931) and Arfaoui Khémais (2011);
seeds user-reviewed (Nominatim ODbL / knowledge, see the ``source``
column of ``seeds.csv``).
"""

from datetime import date
from pathlib import Path

import duckdb

from ..metadata import InfoCurrentStoredData
from .protectorate_partition import (
    ContainerEntity,
    ProtectoratePartitionSpec,
    run_protectorate_partition,
)

# ---------------------------------------------------------------------------
# Input paths (relative to the repository root)
# ---------------------------------------------------------------------------

# Curated phase-0 inputs (repository configuration, not pipeline data).
SEEDS_DIR_RELPATH = Path("config/external/tunisia")

# geoBoundaries input: downloaded and converted to GeoParquet by
# ``download_geoboundaries_data`` (step 10, the ``geoboundaries``
# acquisition source) and registered in ``current_stored_data``; this step
# needs the country boundary (ADM0, the emprise base) — no exclusion level
# is fetched for TUN (the protectorate covers the whole current country).
GEOBOUNDARIES_ISO3 = "TUN"
GEOBOUNDARIES_LEVELS = ("ADM0",)

# Registry key of this step's output GeoParquet.
OUTPUT_REGISTRY_KEY = "tunisia_protectorate_1943_1956"

# ---------------------------------------------------------------------------
# Constants of the step
# ---------------------------------------------------------------------------

# Metric CRS of the partition computations (UTM 32N: the whole protectorate,
# from Djerba to the Algerian frontier, fits in it).
METRIC_CRS = "EPSG:32632"

PROTECTORATE_START_DATE = date(1943, 1, 1)
PROTECTORATE_END_DATE = date(1956, 3, 20)

COM_TUNISIE_INSEE_CODE = "96"
COM_TUNISIE_LABEL = "Tunisie"
COM_TUNISIE_NOTES = (
    "emprise approximative du protectorat (1943-1956) — voir rapport.md"
)

# Provenance of every geometry written by this step.
GEOMETRY_SOURCE = "external_approx_tunisia"

# Fill colors of the preview map, by 1943-1956 region code (the 19 civil
# contrôles of 1931 + the Territoires du Sud). Colors 19/20 reuse the hues
# of 2/4 deliberately — the regions are not adjacent and the legend labels
# every entry.
REGION_COLORS: dict[str, str] = {
    "1": "#4477AA",  # Bizerte
    "2": "#228833",  # Tabarka
    "3": "#EE6677",  # Béja
    "4": "#CCBB44",  # Souk el Arba
    "5": "#AA3377",  # Tunis
    "6": "#66CCEE",  # Grombalia
    "7": "#999933",  # Zaghouan
    "8": "#004488",  # Le Kef
    "9": "#44AA99",  # Medjez el Bab
    "10": "#DDCC77",  # Teboursouk
    "11": "#117733",  # Maktar
    "12": "#CC6677",  # Sousse
    "13": "#88CCEE",  # Kairouan
    "14": "#661100",  # Thala
    "15": "#332288",  # Sfax
    "16": "#BBBBBB",  # Gafsa
    "17": "#882255",  # Gabès
    "18": "#AA4499",  # Djerba
    "19": "#228833",  # Tozeur
    "20": "#CCBB44",  # Territoires du Sud
}

# ---------------------------------------------------------------------------
# Rapport narrative (the engine writes the structure, this module the text)
# ---------------------------------------------------------------------------

RAPPORT_TITLE = (
    "# Rapport — contours approximatifs du protectorat français de Tunisie "
    "(1943-1956)"
)

RAPPORT_INTRO = (
    "Étape 12 de `geo_data_collector`. Contours **approximatifs** mais "
    "**partition exacte** (aucune lacune, aucun chevauchement) des 114 "
    "entités COG du protectorat (codes 96111–96816) et de la COM « Tunisie » "
    "(96), période 1943-01-01 → 1956-03-20."
)

RAPPORT_METHOD = (
    (
        "1. **Emprise** = Tunisie actuelle (geoBoundaries ADM0) **telle "
        "quelle** — le protectorat 1943-1956 couvre la totalité du pays "
        "actuel, aucun retranchement documenté (pas d'enclave espagnole, "
        "tangéroise ou italienne à retrancher, contrairement au Maroc). Les "
        "parties sans aucune graine sont **conservées** : ce sont de vrais "
        "territoires du protectorat que le COG ne porte pas comme communes "
        "(Kerkennah, Zembretta, La Galite…)."
    ),
    (
        "2. **Partition** : les 114 graines chef-lieux revues par "
        f"s'utilisateur sont reprojetées en EPSG:{METRIC_CRS[5:]} (UTM 32N), "
        "un diagramme de Voronoi (`ST_VoronoiDiagram`) est calculé, chaque "
        "cellule est recadrée sur l'emprise puis reprojetée en EPSG:4326. "
        "Partition exacte par construction. Aucun recalage sur des contours "
        "historiques réels (inexistants en source)."
    ),
    (
        "3. **Enrichissement** : chaque entité porte son statut 1943-1956 et "
        "son parent (table des 19 contrôles civils de 1931 étendue par les "
        "dates de décrets des 67 communes créées pendant le protectorate, "
        "plus les Territoires du Sud militaires), ses confiances de graine "
        "et de statut, et les indicateurs de qualité (aire, part de "
        "l'emprise, distance à la graine voisine la plus proche)."
    ),
)

RAPPORT_SOURCES = (
    (
        (
            "geoBoundaries TUN ADM0 (étape 10 `download_geoboundaries_"
            "data`, table Parquet `geoboundaries_tun_adm0`)"
        ),
        "emprise (Tunisie actuelle)",
        "ODbL",
    ),
    (
        (
            "Table des 19 contrôles civils (1931, FITOUSSI & BENAZET, "
            "*L'État tunisien et le protectorat français*, Rousseau, "
            "p. 217 bis), étendue 1943-1956 par les dates de décrets des "
            "67 communes créées pendant le protectorate (ARFAOUI KHÉMAIS, "
            "*Les élections politiques en Tunisie de 1881 à 1956*, "
            "L'Harmattan, 2011) — transcription"
        ),
        "statuts et parents 1943-1956 (`statuts_1943_1956.csv`)",
        "sources historiques transcrites",
    ),
    (
        (
            "Graines chef-lieux revues par l'utilisateur (`seeds.csv`, "
            "114/114 « revu »)"
        ),
        "sites des 114 entités",
        "connaissance + Nominatim (ODbL), cf. colonne `source`",
    ),
)

RAPPORT_HYPOTHESES = (
    (
        "**Emprise = ADM0 tel quel** : le protectorat 1943-1956 couvre la "
        "Tunisie actuelle (155 214 km², 16 parties : continent + Djerba, "
        "La Galite, Kerkennah, Zembretta…). Aucune exclusion documentée ; "
        "les parties sans graine (Kerkennah, Zembretta) sont conservées — "
        "le COG ne les porte pas comme communes mais ce sont de vrais "
        "territoires du protectorat."
    ),
    (
        "**Caïdats militaires du Sud** : 96800 est l'agrégat des 4 caïdats "
        "militaires (33 Nefzaoua, 34 Ouerghemma, 35 Matmata, 36 Tataouine), "
        "sans chef-lieu — point représentatif au centre des 4 caïdats, à "
        "valider. Le caïdat 34 (Ouerghemma) n'a pas de code COG (absorbé "
        "par la partition). Déhibat (96815) est rattaché aux Territoires du "
        "Sud via Médenine (96809) — confiance basse."
    ),
    (
        "**Rattachements de région à confiance basse** (drapeaux dans "
        "`rapport_qualite.csv`) : Djebel-Trozza (96542, bloc 965xx) → "
        "Thala ; Médenine (96801), Ben Gardane (96803), Zarzis (96813) → "
        "Gabès ; Gafour (96333) → Medjez el Bab. Tadjerouine (96319) est "
        "absente de la liste des 67 communes (Khémais 2011) — statut Caïdat "
        "retenu, à vérifier."
    ),
    (
        "**Philippe-Thomas (96537)** : géolocalisé ~1,5 km au nord-ouest de "
        "Métlaoui (96535) — possible duplication d'une même agglomération "
        "sous deux codes COG, à valider."
    ),
    (
        "**Le Kram et La Pêcherie absentes du COG** : présentes dans la "
        "liste des 67 communes créées pendant le protectorate (Le Kram, "
        "décret du 20 décembre 1916 ; La Pêcherie, 6 décembre 1920 — "
        "Khémais 2011) mais absentes du COG actuel (aucun code 96xxx pour "
        "la période 1943-1956) — non retenues dans la partition, anomalie "
        "tracée ici."
    ),
)

NO_EXCLUSION_NOTE = (
    "Aucun retranchement documenté : l'emprise est l'ADM0 tunisien tel "
    "quel — le protectorat (1943-1956) couvre la Tunisie actuelle, aucune "
    "enclave à retrancher. Les parties sans graine sont conservées "
    "(Kerkennah, Zembretta, La Galite…) : de vrais territoires du "
    "protectorat que le COG ne porte pas comme communes."
)

COM_FOLLOWUP_NOTE = (
    "La COM 96 (emprise) est également à relire (hypothèses documentées "
    "ci-dessus)."
)


# ---------------------------------------------------------------------------
# Step spec (the engine owns the method, this module owns the country)
# ---------------------------------------------------------------------------


def _tunisia_hierarchy_note(parents_hors: list[str]) -> str:
    """Hierarchy line of the rapport: the 1943-1956 structure (20 régions)
    and the parents absent from the 114 seed codes. Every coded parent of
    the curated table is a caïdat seat among the seeds; the uncoded
    administrative entities (the 19 contrôles, the military administration
    of the South, the special municipal regime of Tunis) are carried in
    ``parent_nom``."""
    if parents_hors:
        return (
            f"{len(parents_hors)} parent(s) distinct(s) absent(s) des 114 "
            f"codes de graines : {', '.join(parents_hors)}."
        )
    return (
        "Hiérarchie 1943-1956 : les 114 entités se répartissent sur 20 "
        "régions (les 19 contrôles civils de 1931 + les Territoires du "
        "Sud). Les 17 parents codés (sièges de caïdat) sont tous présents "
        "parmi les 114 codes ; les circonscriptions non codées au COG "
        "projet (les 19 contrôles, l'Administration militaire du Sud, le "
        "régime municipal spécial de Tunis) apparaissent en `parent_nom`."
    )


TUNISIA_PARTITION_SPEC = ProtectoratePartitionSpec(
    # Identity of the step.
    step_number=12,
    country_en="Tunisia",
    emprise_base_label="Tunisie actuelle",
    iso3=GEOBOUNDARIES_ISO3,
    geoboundaries_levels=GEOBOUNDARIES_LEVELS,
    metric_crs=METRIC_CRS,
    start_date=PROTECTORATE_START_DATE,
    end_date=PROTECTORATE_END_DATE,
    containers=(
        ContainerEntity(
            insee_code=COM_TUNISIE_INSEE_CODE,
            label=COM_TUNISIE_LABEL,
            notes=COM_TUNISIE_NOTES,
        ),
    ),
    geometry_source=GEOMETRY_SOURCE,
    output_registry_key=OUTPUT_REGISTRY_KEY,
    output_basename="tunisie_cog_1943_1956",
    emprise_feature_name="Emprise du protectorat français de Tunisie (1943-1956)",
    curated_dir_relp=SEEDS_DIR_RELPATH,
    seeds_filename="seeds.csv",
    statuts_filename="statuts_1943_1956.csv",
    statut_period_label="1943-1956",
    expected_seed_count=114,
    # Emprise construction: no documented exclusion — the protectorate
    # covers the whole of the current country; the seedless parts are kept
    # (real islands the COG does not carry as communes).
    drop_seedless_parts=False,
    # Quality report.
    quality_parent_flag_column="parent_dans_114",
    region_colors=REGION_COLORS,
    # Rapport narrative.
    rapport_title=RAPPORT_TITLE,
    rapport_intro=RAPPORT_INTRO,
    rapport_method=RAPPORT_METHOD,
    rapport_sources=RAPPORT_SOURCES,
    emprise_section_title="Emprise — ADM0 tunisien tel quel",
    hierarchy_section_title="Partition et hiérarchie 1943-1956",
    no_exclusion_note=NO_EXCLUSION_NOTE,
    rapport_hypotheses=RAPPORT_HYPOTHESES,
    rapport_hierarchy_note=_tunisia_hierarchy_note,
    com_followup_note=COM_FOLLOWUP_NOTE,
    apercu_title=(
        " Protectorat français de Tunisie (1943-1956) — approximation par\n"
        "partition de Voronoi des 114 chefs-lieux, recadrée sur l'emprise"
    ),
)


# ---------------------------------------------------------------------------
# Step entry point
# ---------------------------------------------------------------------------


def tunisia_protectorate_geometries(
    duckdb_connection: duckdb.DuckDBPyConnection,
    current_stored_data: InfoCurrentStoredData,
    output_dir: Path,
    seeds_dir: Path | None = None,
) -> None:
    """Build the approximate partition of the French protectorate of Tunisia
    (see the module docstring and the :mod:`protectorate_partition` engine).
    Never fails the run: every failure is logged and, when possible, the
    outputs are still written with loud warnings.

    Args:
        duckdb_connection: Active DuckDB connection with the spatial
            extension loaded.
        current_stored_data: Registry of the currently stored datasets —
            reads the geoBoundaries ADM0 boundary table (step 10,
            ``download_geoboundaries_data``) and the step-01 INSEE COG
            communes (cross-check of the seed codes), and registers the
            output GeoParquet.
        output_dir: Directory of the step outputs (``12_processing``).
        seeds_dir: Directory holding the curated phase-0 inputs
            (``seeds.csv``, ``statuts_1943_1956.csv``). Defaults to the
            repository ``config/external/tunisia/``.
    """
    run_protectorate_partition(
        spec=TUNISIA_PARTITION_SPEC,
        duckdb_connection=duckdb_connection,
        current_stored_data=current_stored_data,
        output_dir=output_dir,
        seeds_dir=seeds_dir,
    )