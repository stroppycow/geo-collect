# geo-collect

**geo-collect** (`rnipp-geo-data-collector`) is a command-line tool that
reconstructs the history of French geographic entities — communes, municipal
arrondissements, départements, overseas collectivities, districts, territorial
constituencies, countries
and territories — from the **INSEE COG** (Code officiel géographique) and
**LaPoste Hexasmal**, then enriches it with a location typology, postal codes
and administrative boundaries (**Admin Express COG** from IGN, completed with
**OpenStreetMap** where IGN coverage is missing).

Every run produces an **auditable and reproducible** dataset: one row per
geographic entity and per period (start/end validity dates, hierarchical
links, postal codes, geometries), written to a working directory organised by
step.

## What the software does

### Data sources

| Source | Protocol | Content |
|---|---|---|
| [INSEE COG](https://www.insee.fr/en/information/2560452) | SPARQL (`rdf.insee.fr`) | Legal reference: 8 dated entity types (communes, municipal arrondissements, départements, overseas collectivities, districts, territorial constituencies, countries, territories) |
| [LaPoste Hexasmal](https://data.laposte.fr/data-fair/api/v1/datasets/laposte-hexasmal/raw) | HTTP / CSV | Operational reference: postal codes attached to commune labels |
| [Admin Express COG — IGN](https://data.geopf.fr/telechargement/resource/ADMIN-EXPRESS-COG) | Catalog + GeoParquet | Administrative boundaries millésimé on the same COG (5 layers: communes, départements, municipal arrondissements, territorial collectivities, associated or delegated communes) |
| [OpenStreetMap](https://www.openstreetmap.org/copyright) (Overpass API) | HTTP / JSON | Boundary completion for territories not covered by IGN (French Polynesia, New Caledonia, Wallis and Futuna, TAAF, Clipperton…) — geometries under the [ODbL](https://www.openstreetmap.org/copyright) licence |
| [geoBoundaries](https://www.geoboundaries.org) (gbOpen) | API + GeoJSON | Current administrative boundaries of configured countries (today: Morocco ADM0 + ADM2, Tunisia ADM0, Algeria ADM0, the 21 former-colony countries ADM0, Cameroon ADM0 + ADM1, India ADM0 + ADM1 + ADM2 and the 207-country ADM0 tables of the foreign-territories step), under the [ODbL](https://opendatacommons.org/licenses/odbl/1-0/) licence — the base of the step 11–15 partition deliverables |

### 16-step pipeline

The steps run in order and each one writes to its own numbered sub-directory
(`01_processing` … `16_processing`): all intermediaries stay inspectable and
runs are comparable.

| Step | Name | Role |
|---|---|---|
| 01 | Download INSEE COG | Fetch the 8 CSV files via SPARQL + **17 quality checks** (URI unicity, date consistency, parent existence…) |
| 02 | Download LaPoste | Fetch the Hexasmal file + content checks |
| 03 | Metropolitan France correction | Propagation of the "metropolitan France" flag through the event graph |
| 04 | Communes typology | Classification of communes by location type (rules + fuzzy matching) |
| 05 | Postal codes merge | Matching of Hexasmal labels ↔ INSEE entities (fuzzy matching) on a shared graph |
| 06 | Download Admin Express COG | Fetch the 5 IGN GeoParquet layers (latest edition resolved dynamically from the catalog) + checks |
| 07 | Merge geometries | LEFT JOIN of the Admin Express contours onto the COG tables via the INSEE code |
| 08 | OSM completion | Overpass queries (relations tagged `ref:INSEE`) **only** for active rows whose geometry is still NULL after step 07; a second pass matches the remaining codes by OSM name; entities OSM does not map as boundaries (the Île des Faisans) are paired through a curated element mapping; always writes a coverage report (`geometry_coverage.csv`) |
| 09 | Historical contours | Deduction of the contours of the **historical** rows (`end_date` non-null) from internal data only: the "communes associées ou déléguées" layer of step 06 for the former communes, otherwise the event graph by **transitive closure** within the entity's own table (single reachable contour — exact when it shares the INSEE code, approximate when it is a merge chain — or union of the reachable contours of a split), with a cross-table fallback for the rows whose entity left its table (overseas status changes); always writes a coverage report (`historical_geometry_coverage.csv`) |
| 10 | Download geoBoundaries boundaries | **Shared acquisition step** (add-on): downloads the boundary files of the configured countries (ISO 3166-1 alpha-3 × administrative levels, today Morocco ADM0 + ADM2, Tunisia ADM0, Algeria ADM0, the 21 former-colony countries ADM0, Cameroon ADM0 + ADM1, India ADM0 + ADM1 + ADM2 and the 207-country ADM0 tables of the foreign-territories step) from geoBoundaries (gbOpen, ODbL), checks them and converts them to GeoParquet boundary tables registered in `current_stored_data` — adding a country is configuration only |
| 11 | Approximate the Morocco protectorate contours | **Add-on deliverable**: approximate but exact partition of the French protectorate of Morocco (1943–1956) — Voronoi diagram of the 151 user-reviewed chef-lieu seeds clipped to the protectorate emprise (current Morocco minus the documented exclusion zones), each cell carrying its 1942 status and parent (BnSp annex of the COG), with blocking quality gates and a quality report; never fails the run |
| 12 | Approximate the Tunisia protectorate contours | **Add-on deliverable**: approximate but exact partition of the French protectorate of Tunisia (1943–1956) — Voronoi diagram of the 114 user-reviewed chef-lieu seeds clipped to the protectorate emprise (the current Tunisia as-is, no documented exclusion), each cell carrying its 1943-1956 status and parent over 20 regions, with blocking quality gates and a quality report; runs the shared partition engine; never fails the run |
| 13 | Approximate the Algeria departments contours | **Add-on deliverable**: approximate but exact partition of the four French departments of Algeria (1943–1962) — Voronoi diagram of the 433 user-reviewed chef-lieu seeds clipped to the emprise (the current Algeria as-is), 38 « communes mixtes entourées » ring pairs (the mixed-commune seed leaves the diagram, the partner keeps a 2 km town core), the four départements as container entities (union of their cells), with blocking quality gates and a quality report; runs the shared partition engine; never fails the run |
| 14 | Approximate the former-colonies contours | **Add-on deliverable**: approximate but documented contours for the 33 historical rows of overseas collectivités left without geometry (the former French colonies and concessions — AOF, AEF, Indochine, Extrême-Orient, Océan Indien, Pacifique, 1943–2007), built from a curated spec with ten builders (geoBoundaries ADM0 copies, the CShapes 2.1 AOF 1932–1947 partition, the repaired historical-basemaps Vietnam trio, the Comores ∪ Mayotte union, the French India shapes + the Chandernagor circle, the French-Cameroons retranchement, the Fezzan polygon, the OSM Kouang-Tchéou-Wan districts, the user Shanghai quadrilateral), each row carrying its source, confidence and review flag — the whole set validated in the review IHM; registered as the `former_colonies_1943_2007` partition backfilled by step 16 (the merge is always the last step of the pipeline); never fails the run (per territory) |
| 15 | Approximate the foreign-territories contours | **Add-on deliverable**: approximate but documented contours for the 508 historical rows of the COG `pays` / `territoires` identity registries (foreign countries and territories referenced by the INSEE nomenclature, 1943-01-01 → present) — 406 of them built from the curated spec with five builders (the current geoBoundaries ADM0 copies for 209 rows, the frozen CShapes 2.1 historical spans for 178, the frozen OpenHistoricalMap relations for 16, the frozen OpenStreetMap relations for 2, the chain-curated Île des Faisans contour for 1), the 102 `none` rows staying without geometry; each row carries its source, confidence and review flag — the OHM/OSM assignments arbitrated through the dedicated review IHM; registered as the `foreign_territories_1943_current` partition, a **standalone** deliverable the merge never consumes (the identity registries carry no geometry column); never fails the run (per entity) |
| 16 | Merge the external approximate geometries into the chain | **Add-on deliverable**: backfills the NULL historical geometries of the chain tables (communes, départements, overseas collectivités) from the partition contours of steps 11–14, with a data-driven **period-aware** join that never overwrites an existing contour and never confuses a former entity with a later one reusing its INSEE code (Casablanca vs Bray-et-Lû, the Alger département vs the Essonne); writes the enriched tables to `16_processing`, repoints the three registry keys there last and atomically, and writes a backfill coverage report (`external_geometry_coverage.csv`); never fails the run |

Quality checks **fail loudly**: known COG anomalies are not hard-coded but
declared in an exceptions YAML file (`--exceptions-handler-config-file`),
which keeps them auditable.

## Installation

Requirements: **Python ≥ 3.12** (or Docker).

### With Poetry (recommended for development)

```bash
git clone https://github.com/stroppycow/geo-collect.git
cd geo-collect
poetry install
```

### With pip (usage only)

```bash
git clone https://github.com/stroppycow/geo-collect.git
cd geo-collect
pip install -e .
```

### With Docker

```bash
docker build -t geo-collect .
# or pull the image published by the CI:
docker pull ghcr.io/stroppycow/geo-collect:latest
```

The image bundles the DuckDB extensions (icu, json, spatial) pre-installed and
runs as an unprivileged user (`collector`, uid 1000).

## Quick start

From the project root:

```bash
poetry run geo_data_collector collect \
    --acquisition-config-file "./config/config-acquisition.yaml" \
    --exceptions-handler-config-file "./config/config-exceptions-handler.yaml" \
    --working-directory "./output" \
    --overwrite-working-directory
```

The terminal shows the progress of the 13 pipeline steps (default log level:
`INFO`). The first download (COG + Hexasmal + Admin Express) takes a few
minutes depending on the network.

## Results

The working directory (default `./output`, removed and recreated when
`--overwrite-working-directory` is passed) is organised by step:

```text
output/
├── 01_processing/     # INSEE COG: raw/, cleaned/, remove/, add_or_replace/
├── 02_processing/     # LaPoste Hexasmal
├── 03_processing/     # Corrected départements (metropolitan France)
├── 04_processing/     # Typed communes (location_typology column)
├── 05_processing/     # communes.csv + arrondissements_municipaux.csv,
│                      #   enriched with: postal_codes, postal_codes_count,
│                      #   cluster_id, cluster_size
├── 06_processing/     # Admin Express COG: raw/, cleaned/ (GeoParquet)
├── 07_processing/     # GeoParquet with geometry + geometry_source columns
│                      #   (IGN contours, source per row)
├── 08_processing/     # GeoParquet files completed by OpenStreetMap
│                      #   (geometry + geometry_source + osm_id columns)
│   ├── communes.parquet
│   ├── departements.parquet
│   ├── collectivites_outremer.parquet
│   ├── districts.parquet
│   ├── circonscriptions.parquet
│   ├── arrondissements_municipaux.parquet
│   └── geometry_coverage.csv  # contour source of every active entity:
│                              # adminexpress / osm / none
├── 09_processing/     # Final GeoParquet files: historical contours deduced
│   ├── communes.parquet
│   ├── departements.parquet
│   ├── collectivites_outremer.parquet
│   ├── districts.parquet
│   ├── circonscriptions.parquet
│   ├── arrondissements_municipaux.parquet
│   └── historical_geometry_coverage.csv  # contour source of every
│                                         # historical entity
├── 10_processing/     # geoBoundaries download (shared, add-on)
│   ├── raw/           # geoBoundaries-<ISO3>-<level>.geojson — 29 files:
│   │                  #   MAR ADM0/ADM2, TUN ADM0, DZA ADM0, the 21 former-
│   │                  #   colony countries ADM0, CMR ADM0/ADM1, IND ADM0/ADM1/ADM2
│   └── cleaned/       # one GeoParquet boundary table per raw file (29)
├── 11_processing/     # Morocco protectorate partition (add-on)
│   ├── maroc_cog_1943_1956.parquet      # 152 entities (151 communes + COM 95)
│   ├── maroc_cog_1943_1956.geojson
│   ├── emprise_protectorat.geojson
│   ├── emprise_exclusions.csv
│   ├── rapport.md + rapport_qualite.csv # quality gates and report
│   └── apercu.png                       # preview (matplotlib optional)
├── 12_processing/     # Tunisia protectorate partition (add-on)
│   ├── tunisie_cog_1943_1956.parquet    # 115 entities (114 communes + COM 96)
│   ├── tunisie_cog_1943_1956.geojson
│   ├── emprise_protectorat.geojson
│   ├── emprise_exclusions.csv           # 0 row — no documented exclusion
│   ├── rapport.md + rapport_qualite.csv # quality gates and report
│   └── apercu.png                       # preview (matplotlib optional)
├── 13_processing/     # Algeria departments partition (add-on)
│   ├── algerie_cog_1943_1962.parquet    # 437 entities (433 communes + 4 départements)
│   ├── algerie_cog_1943_1962.geojson
│   ├── emprise_algerie_1943_1962.geojson
│   ├── emprise_exclusions.csv           # 0 row — no documented exclusion
│   ├── rapport.md + rapport_qualite.csv # quality gates and report
│   └── apercu.png                       # preview (matplotlib optional)
├── 14_processing/     # Former-colonies partition (add-on): the approximate
│                      # contours of the 33 NULL-geometry historical rows of
│                      # overseas collectivités (former colonies and concessions)
│   ├── anciennes_colonies_1943_2007.parquet # 33 rows (slim GeoParquet: join columns
│   │                                        # + geometry_source, needs_review, notes)
│   ├── anciennes_colonies_1943_2007.geojson
│   ├── former_colonies_coverage.csv # one row per spec row: status, reason, area
│   └── rapport.md                   # methods, sources and licences, gates,
│                                    # documented overlaps
├── 15_processing/     # Foreign-territories partition (add-on, standalone):
│                      # the approximate contours of the 508 pays/territoires
│                      # rows (foreign countries and territories of the COG)
│   ├── pays_et_territoires_etrangers_1943_current.parquet # 406 rows (slim
│   │   │                                          # GeoParquet: identity +
│   │   │                                          # provenance + geometry)
│   ├── pays_et_territoires_etrangers_1943_current.geojson
│   ├── foreign_territories_coverage.csv # one row per spec row: status, reason, area
│   └── rapport.md                   # methods, sources and licences, skips
└── 16_processing/     # Enriched chain tables (add-on): the 09 tables with
                       # the partition contours backfilled (external_approx_* sources)
    ├── communes.parquet              # 720 historical rows filled from the partitions
    ├── departements.parquet          # 4 rows filled (Alger, Oran, Constantine, Territoires du sud)
    ├── collectivites_outremer.parquet # 35 rows filled (COM 95 Maroc, COM 96 Tunisie
    │                                  #   + the 33 former-colony rows from step 14)
    └── external_geometry_coverage.csv # one row per backfilled chain row (759)
```

The 6 GeoParquet files in `09_processing/` are the **final deliverables** of
the COG chain — except for the three tables that step 16 backfills when the
external partitions run (communes, départements, overseas collectivités),
whose final deliverables move to `16_processing/` (see below). Every currently
valid row (`end_date IS NULL`) carries its geometry (WGS84),
whether it comes from IGN or OpenStreetMap, recorded in the `geometry_source`
column (`adminexpress`, `osm`, NULL when there is no contour — the two
columns are NULL together); rows filled by step 08 also carry the OSM element
reference they come from (`osm_id`, e.g. `relation/123456` or
`way/177945817`; NULL elsewhere — the id is read from the same Overpass
responses, never fetched additionally). The **historical** rows
(`end_date IS NOT NULL`) carry the contour deduced by step 09 from internal
data only — the "communes associées ou déléguées" layer of step 06 for the
former communes (`adminexpress_associee_ou_deleguee`), otherwise the event
graph: the contour of their single successor (`deduced`) or the union of the
successors of a split (`deduced_union`); rows no deduction could reach keep a
NULL geometry. The `historical_geometry_coverage.csv` report tracks that
coverage: one row per historical entity with the source of its contour. The
`geometry_coverage.csv` report of step 08 tracks the active entities the
same way (`adminexpress`, `osm` or `none` — entities still without a
contour). Steps 10 to 16 are **add-on deliverables** outside the COG chain
(geoBoundaries download + the Morocco, Tunisia and Algeria partitions +
the former-colonies and foreign-territories partitions + the backfill of
the chain tables): they
never fail the run, and an error there leaves the 09 deliverables untouched.
Step 14 approximates the 33 NULL-geometry historical rows of overseas
collectivités the former colonies and concessions leave behind (AOF, AEF,
Indochine, Extrême-Orient, Océan Indien, Pacifique) from curated external
sources — an approximation is **documented, never invented** (source,
confidence and review flag per row, the whole set validated in the review
IHM) — and registers the result as the `former_colonies_1943_2007`
partition. Step 15 extends the same methodology to the 508 `pays` /
`territoires` identity rows (the foreign countries and territories the COG
references): 406 approximate contours built from the curated spec (current
geoBoundaries ADM0 copies, frozen CShapes 2.1 spans, frozen OHM/OSM
relations, the chain-curated Île des Faisans contour), the OHM/OSM
assignments arbitrated through a dedicated review IHM — a **standalone**
partition the merge never consumes, because the identity registries carry
no geometry column. Step 16 — the merge, always the last step of the
pipeline — fills the NULL
historical geometries of the three chain tables the partitions cover with
the approximate partition contours (`external_approx_morocco` /
`_tunisia` / `_algeria` / the per-territory former-colony sources) — a
period-aware join that never overwrites an existing contour and never
confuses a former entity with a later one reusing its INSEE code — and
repoints the three registry keys at the enriched `16_processing/` tables,
which become the final deliverables of those three tables when the
partitions run.

Open for instance `01_processing/cleaned/communes.csv`: each row is a dated
entity (URI, label, start/end dates, links to the parent).

## CLI options

The CLI is a Typer group with three commands: `geo_data_collector collect ...`
(the acquisition pipeline, options below), `geo_data_collector cache ...` and
`geo_data_collector restore ...` (see
[Cache the raw data](#cache-the-raw-data-cache-command)).

Full reference: [docs/reference/cli.md](docs/reference/cli.md).

### `collect` options

| Option | Default | Description |
|---|---|---|
| `--acquisition-config-file PATH` | code defaults | Source configuration (endpoints, retries, timeouts) |
| `--exceptions-handler-config-file PATH` | — | Declared anomalies (ignored or corrected) |
| `--working-directory PATH` | `./output` | Output and working directory |
| `--overwrite-working-directory` | `false` | Allow replacing an existing directory |
| `--offline` | `false` | No remote source: everything is read locally (see below) |
| `--offline-data-directory PATH` | — | Directory of pre-downloaded raw files |
| `--offline-sources LIST` | — | Subset of sources read locally (mutually exclusive with `--offline`) |
| `--overpass-cache-first` | `false` | Overpass-only mixed mode: provided responses first, network fills the gaps (see below) |
| `--geoboundaries-cache-first` | `false` | geoBoundaries-only mixed mode: provided files first, network fills the gaps (see below) |
| `--threads N` | `1` | DuckDB threads |
| `--duckdb-memory-limit` | `10GB` | DuckDB memory limit |
| `--duckdb-max-temp-directory-size` | `50GB` | Maximum DuckDB temporary space |
| `--duckdb-extension-directory PATH` | — | DuckDB extensions directory |
| `--loglevel` | `INFO` | `DEBUG`, `INFO`, `WARNING`, `ERROR` |
| `--log-stdout / --no-log-stdout` | `true` | Emit logs to standard output |
| `--log-file PATH` | — | Also write logs to a file |

## Offline mode

Offline mode runs the pipeline **without network access** (or with partial
access): the acquisition sources read raw files already available locally
instead of downloading them. The **usual quality checks still run** on these
files — offline mode relaxes no verification.

### Principle

Offline mode works **per source**. Five sources are concerned:

| Source | Step concerned | Files read from |
|---|---|---|
| `insee` | 01 — INSEE COG | `<directory>/insee/` (8 CSV files) |
| `laposte` | 02 — LaPoste Hexasmal | `<directory>/laposte/laposte_hexasmal.csv` |
| `adminexpress` | 06 — Admin Express COG | `<directory>/adminexpress/` (5 GeoParquet files) |
| `overpass` | 08 — OSM completion | `<directory>/overpass/` (JSON responses) |
| `geoboundaries` | 10 — geoBoundaries download | `<directory>/geoboundaries/` (the GeoJSON files of the configured countries — today 200+ releases) |

Two activation modes, **mutually exclusive**:

- `--offline`: **all** sources are read locally (no network at all);
- `--offline-sources insee,laposte,...`: only the listed sources are read
  locally, the others are downloaded as usual.

`--offline-data-directory` is **required** in both cases (and rejected outside
offline mode).

A cache-first mode refines the strict guarantee for one source at a time:
`--overpass-cache-first` (step 08) and `--geoboundaries-cache-first`
(step 10) each read the files present in the offline directory (then in the
step cache) and **download the missing ones from the network** — useful when
you have a partial snapshot and want the rest filled automatically. Each
requires `--offline-data-directory`, and cannot be combined with its own
source listed explicitly in `--offline-sources`; with `--offline`, the other
sources stay strictly offline.

### Expected layout

`--offline-data-directory` accepts **two layouts** (the canonical one takes
precedence when both are present).

**1. Canonical layout** — sub-directories named after the **source** (not
the step), so the layout does not depend on the pipeline numbering:

```text
raw-data/
├── insee/                              # 8 CSV files
│   ├── arrondissements_municipaux.csv
│   ├── circonscriptions.csv
│   ├── collectivites_outremer.csv
│   ├── communes.csv
│   ├── departements.csv
│   ├── districts.csv
│   ├── pays.csv
│   └── territoires.csv
├── laposte/
│   └── laposte_hexasmal.csv
├── adminexpress/                       # 5 GeoParquet files
│   ├── arrondissement_municipal.parquet
│   ├── collectivite_territoriale.parquet
│   ├── commune.parquet
│   ├── commune_associee_ou_deleguee.parquet
│   └── departement.parquet
├── overpass/                           # Overpass responses (optional)
│   ├── overpass_ref_insee_977.json     # one file per 3-digit INSEE prefix
│   ├── overpass_ref_insee_984.json     # (977 Saint-Martin, 984 TAAF, 987 POL…)
│   ├── overpass_ref_name_insee_communes.json  # name fallback pass (per entity)
│   └── overpass_element_way_177945817.json    # curated element match (981)
└── geoboundaries/                      # geoBoundaries releases (optional)
    ├── geoBoundaries-MAR-ADM0.geojson
    ├── geoBoundaries-MAR-ADM2.geojson
    └── geoBoundaries-TUN-ADM0.geojson
```

**2. Pipeline layout** — the working-directory shape produced by `collect`:
`01_processing/raw/` feeds `insee`, `02_processing/raw/` feeds `laposte`,
`06_processing/raw/` feeds `adminexpress`, `08_processing/raw/` feeds
`overpass`, `10_processing/raw/` feeds `geoboundaries`. A previous run can
therefore be replayed offline **directly** by
pointing at its working directory; the recommended way is to export its raw
data first with the [`cache`
command](#cache-the-raw-data-cache-command) (example 6).

### Example 1 — 100 % offline run (no network)

```bash
geo_data_collector collect \
    --acquisition-config-file ./config/config-acquisition.yaml \
    --exceptions-handler-config-file ./config/config-exceptions-handler.yaml \
    --working-directory ./output-offline \
    --overwrite-working-directory \
    --offline \
    --offline-data-directory ./raw-data
```

No network request is issued: neither the INSEE SPARQL endpoint, nor LaPoste,
nor the IGN catalog, nor Overpass. Useful to replay the pipeline in an
isolated environment (offline workstation, compute cluster), or for a
reproducible re-run from a frozen snapshot of the sources.

### Example 2 — a single source offline

Common case: a large file already available locally, for instance the IGN
Admin Express archive (~450 MB in GeoParquet format) already downloaded:

```bash
geo_data_collector collect \
    --acquisition-config-file ./config/config-acquisition.yaml \
    --exceptions-handler-config-file ./config/config-exceptions-handler.yaml \
    --working-directory ./output \
    --overwrite-working-directory \
    --offline-sources adminexpress \
    --offline-data-directory ./raw-data
```

Here INSEE and LaPoste are downloaded as usual; only the Admin Express
download is skipped.

### Example 3 — COG sources offline, Overpass online

Documented case to iterate on step 08 without re-downloading the whole COG:

```bash
geo_data_collector collect \
    --acquisition-config-file ./config/config-acquisition.yaml \
    --exceptions-handler-config-file ./config/config-exceptions-handler.yaml \
    --working-directory ./output \
    --overwrite-working-directory \
    --offline-sources insee,laposte,adminexpress \
    --offline-data-directory ./data
```

### Example 4 — Overpass offline only

The public Overpass API is often saturated; if you already have the responses
(those of a previous run are cached in `./output/08_processing/raw/`):

```bash
geo_data_collector collect \
    --acquisition-config-file ./config/config-acquisition.yaml \
    --exceptions-handler-config-file ./config/config-exceptions-handler.yaml \
    --working-directory ./output \
    --overwrite-working-directory \
    --offline-sources overpass \
    --offline-data-directory ./raw-data
```

Overpass specifics: in offline mode, responses are looked up in
`<offline-data-directory>/overpass/`, **then** in the step cache
`<working-directory>/08_processing/raw/`. Three families of responses are
cached: `overpass_ref_insee_<prefix>.json` (the `ref:INSEE` pass),
`overpass_ref_name_<entity>.json` (the name fallback pass) and
`overpass_element_<type>_<id>.json` (the curated element matches configured
in `element_overrides`). `--offline-data-directory` remains required and
must exist (an empty directory works if you only rely on the step cache).
Unlike the other sources, a missing response does not block the run: a
warning is emitted and the concerned entities keep a `NULL` geometry (they
stay NULL until Overpass returns them; they are listed in
`08_processing/geometry_coverage.csv`). With `--overpass-cache-first`
(example 5), the same lookup applies but the missing responses are queried
online instead of being skipped.

### Example 5 — cache-first Overpass (partial snapshot + network)

You have **some** Overpass responses (e.g. copied from a colleague, or a
partial download) and want the missing ones fetched automatically, while the
other sources stay offline:

```bash
geo_data_collector collect \
    --acquisition-config-file ./config/config-acquisition.yaml \
    --exceptions-handler-config-file ./config/config-exceptions-handler.yaml \
    --working-directory ./output \
    --overwrite-working-directory \
    --offline \
    --overpass-cache-first \
    --offline-data-directory ./raw-data
```

Lookup order for every Overpass response: `raw-data/overpass/` → step cache
`./output/08_processing/raw/` → **network** (the fresh response is cached
back into the step cache). With `--offline`, only Overpass is relaxed; if you
prefer the other sources to be downloaded too, drop `--offline` and keep
`--overpass-cache-first`. Fresh responses fetched this way can be copied back
into `raw-data/overpass/` to grow the snapshot (example 6).

### Example 6 — replay a previous run (raw-data cache)

`cache` exports the raw files of the last computation in the canonical
layout above — the replay is then a two-liner:

```bash
# Export the raw data of the last computation (locally or to S3):
geo_data_collector cache --working-directory ./output --destination ./cache-run-2026

# Replay it offline:
geo_data_collector collect --offline \
    --offline-data-directory ./cache-run-2026 \
    --working-directory ./output-rerun
```

For an S3 cache, materialise it locally first with `restore`:

```bash
geo_data_collector restore --from s3://my-bucket/raw-data/latest \
    --to ./cache-run-2026
```

See [Cache the raw data](#cache-the-raw-data-cache-command).

Alternatively, point `--offline-data-directory` straight at a previous
working directory (its pipeline layout is accepted), or build a hand-made
snapshot by copying (or symlinking) the `raw/` folders under their source
name:

```bash
mkdir -p raw-data/insee raw-data/laposte raw-data/adminexpress raw-data/overpass raw-data/geoboundaries

# Step 01 — INSEE COG (8 CSV files)
cp output/01_processing/raw/*.csv raw-data/insee/

# Step 02 — LaPoste Hexasmal
cp output/02_processing/raw/*.csv raw-data/laposte/

# Step 06 — Admin Express COG (5 GeoParquet files)
cp output/06_processing/raw/*.parquet raw-data/adminexpress/

# Step 08 — Overpass responses cached by the pipeline
cp output/08_processing/raw/*.json raw-data/overpass/ 2>/dev/null || true

# Step 10 — geoBoundaries boundary files
cp output/10_processing/raw/*.geojson raw-data/geoboundaries/
```

The resulting `raw-data/` directory can be versioned, archived or copied to
another machine: it constitutes a complete **offline snapshot** of the
sources.

### Example 7 — offline in Docker

Mount the raw files directory together with the configurations and the output:

```bash
docker run --rm \
    -v "$(pwd)/config:/data/config" \
    -v "$(pwd)/raw-data:/data/raw-data" \
    -v "$(pwd)/output-offline:/data/output" \
    ghcr.io/stroppycow/geo-collect:latest \
    --acquisition-config-file /data/config/config-acquisition.yaml \
    --exceptions-handler-config-file /data/config/config-exceptions-handler.yaml \
    --working-directory /data/output \
    --overwrite-working-directory \
    --offline \
    --offline-data-directory /data/raw-data
```

Since the Docker image has the DuckDB extensions pre-installed, the offline
run works without any network access, including on the first launch.

### Rules and error messages

| Situation | Behaviour |
|---|---|
| `--offline` + `--offline-sources` together | Error: mutually exclusive options |
| Offline mode without `--offline-data-directory` | Explicit error at startup |
| `--offline-data-directory` without offline mode (and without `--overpass-cache-first` or `--geoboundaries-cache-first`) | Explicit error at startup |
| `--overpass-cache-first` without `--offline-data-directory` | Explicit error at startup |
| `--geoboundaries-cache-first` without `--offline-data-directory` | Explicit error at startup |
| `--overpass-cache-first` + `overpass` in `--offline-sources` | Error: the source cannot be strictly offline and cache-first at the same time |
| `--geoboundaries-cache-first` + `geoboundaries` in `--offline-sources` | Error: the source cannot be strictly offline and cache-first at the same time |
| Offline directory does not exist | Explicit error at startup |
| Missing raw file (`insee`, `laposte`, `adminexpress`) | **Run fails** with the name of the expected file and directory — no fallback download is attempted |
| Missing Overpass response (strict offline) | Warning, `NULL` geometry kept (no failure) |
| Missing Overpass response (`--overpass-cache-first`) | Fetched online; on network failure: error logged, `NULL` geometry kept (no failure) |
| Missing geoBoundaries file (`--geoboundaries-cache-first`) | Downloaded from the API; on network failure the step 10 error is logged (add-on, never-fail) and the run completes |

### Note: DuckDB extensions on a fresh machine

Outside Docker, DuckDB loads the `icu`, `json` and `spatial` extensions. On
the first launch, DuckDB may have to download them. For a 100 % offline run
on a machine that has never run the pipeline:

- run the pipeline once with network access (the extensions are then cached), or
- provide an extensions directory via
  `--duckdb-extension-directory /path/to/extensions`.

## Cache the raw data (`cache` command)

`geo_data_collector cache` exports the **raw data** downloaded by the last
computation — the `raw/` directory of each acquisition source (steps 01
INSEE, 02 LaPoste, 06 Admin Express, 08 Overpass, 10 geoBoundaries) — to a
**local folder** or an **S3 bucket/prefix**, in the canonical offline layout
(`<dest>/insee/`, `<dest>/laposte/`, `<dest>/adminexpress/`,
`<dest>/overpass/`, `<dest>/geoboundaries/`). Intermediate
computation artefacts are **not** stored: the cache is small and feeds the
[offline mode](#offline-mode) directly:

```bash
# Local destination (prompts before replacing existing content):
geo_data_collector cache --working-directory ./output --destination ./cache-run-2026

# S3 destination with explicit settings (--force skips the confirmation):
geo_data_collector cache \
    --destination s3://my-bucket/raw-data/latest \
    --s3-endpoint-url https://s3.example.fr \
    --s3-region fr-par1 \
    --s3-access-key-id "$AWS_ACCESS_KEY_ID" \
    --s3-secret-access-key "$AWS_SECRET_ACCESS_KEY" \
    --force
```

- **Replacement confirmation**: when the destination already holds content,
  the run asks for confirmation (file count and size are shown) before
  deleting everything and replacing it with the raw data; `n` aborts,
  `--force` skips the prompt. Without a terminal, `--force` is required.
- **S3 settings**: `--s3-endpoint-url`, `--s3-region`,
  `--s3-access-key-id`, `--s3-secret-access-key`, `--s3-session-token`. When
  nothing is given, the standard `AWS_*` environment variables
  (`AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`, `AWS_SESSION_TOKEN`,
  `AWS_REGION`/`AWS_DEFAULT_REGION`, `AWS_ENDPOINT_URL`) are used, then the
  shared credentials/config files, then the IAM role (boto3 default chain).
- **Safety**: a local destination that is (or contains) the working directory
  is refused; `s3://bucket` without a prefix targets the whole bucket and
  warns about it.
- **Partial runs**: sources whose raw directory is missing or empty are
  skipped (logged); a working directory without any raw data fails with an
  explicit error.

The cache feeds the offline mode as-is:

```bash
geo_data_collector collect --offline \
    --offline-data-directory ./cache-run-2026 \
    --working-directory ./output-rerun
```

An **S3 cache** is materialised locally first with the `restore` command
(« cache = push, restore = pull »), which shares the same options and
confirmation semantics as `cache`:

```bash
geo_data_collector restore --from s3://my-bucket/raw-data/latest \
    --to ./cache-run-2026
```

Full reference: [docs/reference/cli.md](docs/reference/cli.md#cache-command).

## Configuration

Two YAML files drive the behaviour:

- **`config/config-acquisition.yaml`** — endpoints, retries and timeouts per
  source (`insee`, `laposte`, `adminexpress`, `overpass`, `geoboundaries`);
  see [docs/how-to/configure-acquisition.md](docs/how-to/configure-acquisition.md).
- **`config/config-exceptions-handler.yaml`** — known anomalies to ignore or
  correct, per entity type; see
  [docs/how-to/handle-exceptions.md](docs/how-to/handle-exceptions.md).

Parameter resolution precedence (last wins): code defaults → YAML file →
environment variables with the `GEOCOLLECT_` prefix and the `__` separator
(e.g. `GEOCOLLECT_INSEE__MAX_RETRIES=3`).

## Full documentation

The documentation ([MkDocs Material](https://stroppycow.github.io/geo-collect/)
site) follows the Diátaxis framework:

- [Tutorial "first run"](docs/tutorials/first-run.md)
- [How-to guides](docs/how-to/): configure acquisition, handle exceptions,
  tune performance, run in Docker
- [Process methodology](docs/explanation/methodology.md) and
  [technical architecture](docs/explanation/architecture.md)
- [Step cards](docs/explanation/steps/) (01 to 09)
- [CLI reference](docs/reference/cli.md) (full option details, including
  offline mode)

Build the documentation locally:

```bash
poetry install --with docs
poetry run mkdocs serve
```

## Development

```bash
poetry install --with dev,docs
poetry run ruff check .      # lint
poetry run pyright           # static type analysis
```

Code structure:

```text
src/rnipp_geo_data_collector/
├── cli.py            # Typer interface
├── main.py           # Pipeline orchestration
├── acquisition/      # Suppliers (insee, laposte, adminexpress, overpass, geoboundaries)
│   └── suppliers/    #   Requests + quality checks per source
├── processings/      # The 14 pipeline steps
├── graph/            # Event graph (igraph)
├── metadata.py       # Registry of the data produced by each step
└── utils/            # DuckDB, logging, offline mode
```

## License

MIT
