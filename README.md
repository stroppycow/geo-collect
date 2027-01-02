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
| [OpenStreetMap](https://www.openstreetmap.org/copyright) (Overpass API) | HTTP / JSON | Candidate boundaries for active territories not covered by IGN, cached with request/target manifests — geometries under the [ODbL](https://www.openstreetmap.org/copyright) licence |
| [OpenHistoricalMap](https://www.openhistoricalmap.org/) (Overpass-compatible API) | HTTP / JSON | Historical candidate relations by stable IDs and bounded COG-derived searches, with source periods and cached responses |
| [geoBoundaries](https://www.geoboundaries.org) (gbOpen) | API + GeoJSON | Current administrative boundaries of configured countries (today: Morocco ADM0 + ADM2, Tunisia ADM0, Algeria ADM0, the 21 former-colony countries ADM0, Cameroon ADM0 + ADM1, India ADM0 + ADM1 + ADM2 and the 207-country ADM0 tables of the foreign-territories step), under the [ODbL](https://opendatacommons.org/licenses/odbl/1-0/) licence — the base of the step 11–15 partition deliverables |

### 18-step contour pipeline

The implemented contour chain separates acquisition, candidate resolution,
historical proposals, human review and validated materialisation. Every step
writes an inspectable numbered sub-directory (`01_processing` … `18_processing`).

| Step | Name | Role |
|---|---|---|
| 01–07 | Existing COG and Admin Express chain | COG enrichment and step-07 geometry snapshots; these are inputs, not final validated contours |
| 08 | OSM candidates | Raw Overpass responses, request/target manifests and normalized candidates, including place nodes for the French-commune Voronoi fallback; no final geometry merge |
| 09 | Historical candidates | OHM for foreign/non-commune history; Admin Express exact/difference and OSM-seeded Voronoi candidates for French communes, cached; validated Voronoi cells are auto-acceptable |
| 10 | Shared geoBoundaries acquisition | Hashed raw releases, manifests and boundary GeoParquet tables |
| 11–14 | Historical approximate partitions | Morocco, Tunisia, Algeria and former-colonies candidate partitions with quality reports |
| 15 | Pays/territoires candidates | CShapes, geoBoundaries, OHM/OSM and curated candidate normalization |
| 16 | Network-free resolution | `contour_candidates`, assignments, provenance and initial review/quality/delta reports |
| 17 | Global graph and historical proposals | Complete successor frontiers and review-only proposal candidates; no automatic historical deduction |
| — | Human review | Versioned, atomic JSON decisions bound to entity, COG row, candidate and rules hashes |
| 18 | Validated materialisation | Eight per-type GeoParquet deliverables, coverage/quality/delta reports and a reproducible manifest |

See [the contour implementation guide](docs/contours.md) for the candidate
schema, decision sidecar, acceptance rules, offline replay and verification
commands. Ambiguous or unresolved rows remain visible in `review_queue.csv`
and never receive an implicit final geometry.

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

The terminal shows the progress of the 18 pipeline steps (default log level:
`INFO`). The first download (COG + Hexasmal + Admin Express) takes a few
minutes depending on the network.

## Results

The final contour deliverables are in `18_processing`:

```text
18_processing/
├── communes.parquet                 # all COG rows + validated geometry/provenance
├── departements.parquet
├── collectivites_outremer.parquet
├── districts.parquet
├── circonscriptions.parquet
├── arrondissements_municipaux.parquet
├── pays.parquet
├── territoires.parquet
├── contour_assignments.parquet      # technical decisions, kept separate
├── contour_provenance.parquet       # source/snapshot/hash/method bindings
├── review_queue.csv                 # unresolved rows and reasons
├── annual_delta.csv                 # new/modified rows and decision reuse
├── geometry_coverage.csv
├── historical_geometry_coverage.csv
├── quality_report.csv               # BLOQUANT / REVUE / INFO
└── manifest.json                    # inputs, snapshots, configs, rules, cache, decisions
```

Every final file preserves the COG rows and type-specific variables and adds
`geometry`, `geometry_source`, `geometry_method`, `provenance_id`,
`approximation`, `source_period`, `review_status` and `review_reason`. A
non-null geometry is valid, CRS84, hashed and fully provenance-bound. A null
geometry remains visible with a review status and reason; it is never filled
by a fuzzy match, a graph product or an arbitrary first candidate.

Steps 16, 17 and 18 are network-free. Step 18 can be replayed offline with
the same raw cache and, when needed, the decision sidecar; unchanged decisions
from `--previous-manifest-file` are reused automatically. See
[docs/contours.md](docs/contours.md) for the complete contracts and annual
replay commands.

## CLI options

The CLI is a Typer group with four commands: `geo_data_collector collect ...`
(the acquisition pipeline, options below), `geo_data_collector cache ...`,
`geo_data_collector restore ...` (see
[Cache the raw data](#cache-the-raw-data-cache-command)) and
`geo_data_collector annotate ...` (the local contour-review application).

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
| `--qlever-cache-first` | `false` | OSM cache-first mixed mode (steps 08/09): Overpass cache first, then cached QLever responses, then the network (see below) |
| `--ohm-cache-first` | `false` | OHM-only mixed mode: provided hashed responses first, network fills the gaps (see below) |
| `--geoboundaries-cache-first` | `false` | geoBoundaries-only mixed mode: provided files first, network fills the gaps (see below) |
| `--threads N` | `1` | DuckDB threads |
| `--duckdb-memory-limit` | `10GB` | DuckDB memory limit |
| `--duckdb-max-temp-directory-size` | `50GB` | Maximum DuckDB temporary space |
| `--duckdb-extension-directory PATH` | — | DuckDB extensions directory |
| `--loglevel` | `INFO` | `DEBUG`, `INFO`, `WARNING`, `ERROR` |
| `--log-stdout / --no-log-stdout` | `true` | Emit logs to standard output |
| `--log-file PATH` | — | Also write logs to a file |

### `annotate` — local contour review

After a completed contour run, launch the map application with:

```bash
poetry run geo_data_collector annotate \
    --working-directory /tmp/cog-output \
    --review-file /tmp/cog-output/18_processing/contour_review.json \
    --reviewer "your-name"
```

The default URL is <http://127.0.0.1:5004/>. The application reads the review
queue, candidate Parquet tables, historical proposals and COG metadata; it
does not modify candidate tables, final GeoParquet files, `entites.csv` or any
other source artifact. A case is one COG entity: the application presents one
case at a time with all of its arbitrable proposals, historical proposals
without an exact binding shown as case context. Cases without arbitrable
proposals are excluded from the default queue and counted separately. It uses
a qualified connected-component graph by default and an optional all-edge view
whose ambiguous edges are explicitly non-probative. Complete, non-simplified
GeoJSON is loaded only for the selected proposal and a selected graph node;
component metadata responses are bounded. Its only write is the selected
versioned JSON sidecar, updated atomically; “accept and reject the others”
writes the acceptance and the rejections of the other undecided proposals in
one atomic update, and a second acceptance inside one case is blocked.
Decisions use the same entity/COG-row/candidate/rules
binding as `collect --contour-review-file`; legacy `entites` sidecars are
rejected rather than silently misread. Candidates without an exact binding,
invalid geometries and incomplete provenance remain visible but cannot be
accepted. A period override is allowed only as an explicit human decision,
with a note recommended; a rejection without a note is flagged in the UI.

Use `--prepare-only` to validate and measure data preparation without starting
the server. `--host`, `--port`, `--rules-version` and the usual logging options
are also available. See [docs/contours.md](docs/contours.md#human-annotation-application)
for the data contract and replay workflow.

## Offline mode

Offline mode runs the pipeline **without network access** (or with partial
access): the acquisition sources read raw files already available locally
instead of downloading them. The **usual quality checks still run** on these
files — offline mode relaxes no verification.

### Principle

Offline mode works **per source**. Six sources are concerned:

| Source | Step concerned | Files read from |
|---|---|---|
| `insee` | 01 — INSEE COG | `<directory>/insee/` (8 CSV files) |
| `laposte` | 02 — LaPoste Hexasmal | `<directory>/laposte/laposte_hexasmal.csv` |
| `adminexpress` | 06 — Admin Express COG | `<directory>/adminexpress/` (5 GeoParquet files) |
| `overpass` | 08 — OSM candidates and French-commune place seeds | `<directory>/overpass/` (hashed JSON responses and manifests) |
| `openhistoricalmap` | 09 — OHM candidates | `<directory>/openhistoricalmap/` (JSON responses and manifests) |
| `geoboundaries` | 10 — geoBoundaries download | `<directory>/geoboundaries/` (the GeoJSON files of the configured countries — today 200+ releases) |
| `cadastre` | 09 — former-commune contours | `<directory>/cadastre/` (one Etalab section file per commune; always read cache-first, a missing file only falls back to Voronoi) |
| `wikidata` | 09 — seats of former communes | `<directory>/wikidata/wikidata-communes.csv` (one response for all communes, always read cache-first; without it the seats unknown to OSM stay unlocated) |

Two activation modes, **mutually exclusive**:

- `--offline`: **all** sources are read locally (no network at all);
- `--offline-sources insee,laposte,...`: only the listed sources are read
  locally, the others are downloaded as usual.

`--offline-data-directory` is **required** in both cases (and rejected outside
offline mode).

A cache-first mode refines the strict guarantee for one source at a time:
`--overpass-cache-first` (step 08), `--ohm-cache-first` (step 09) and
`--geoboundaries-cache-first` (step 10) each read the files present in the
offline directory (then in the step cache) and **download the missing ones
from the network** — useful when
you have a partial snapshot and want the rest filled automatically. Each
requires `--offline-data-directory`, and cannot be combined with its own
source listed explicitly in `--offline-sources`; with `--offline`, the other
sources stay strictly offline. `--qlever-cache-first` is a variant of
`--overpass-cache-first` for the OSM acquisitions (steps 08 and 09): each
request first consults the Overpass caches (provided offline cache, then step
cache), then the cached QLever responses the `cache` command exports under
`<dir>/qlever/` (older caches keep them under `<dir>/overpass/`), and follows
the usual acquisition pipeline (Overpass online, QLever fallback) when
missing. A QLever cache hit never degrades the run.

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
├── overpass/                           # hashed Overpass responses (optional)
│   ├── <request-hash>.json
│   ├── <request-hash>.manifest.json
│   └── ...                             # includes French-commune place_seed requests
├── qlever/                             # cached QLever fallback responses (optional)
│   ├── <request-hash>.json
│   ├── <request-hash>.manifest.json
│   └── ...                             # read by --qlever-cache-first (older caches keep them under overpass/)
├── openhistoricalmap/                  # OHM responses and manifests (optional)
│   └── <request-hash>.json
│   └── <request-hash>.manifest.json
├── geoboundaries/                      # geoBoundaries releases (optional)
│   ├── geoBoundaries-MAR-ADM0.geojson
│   ├── geoBoundaries-MAR-ADM2.geojson
│   └── geoBoundaries-TUN-ADM0.geojson
├── cadastre/                           # Etalab cadastre sections (optional)
│   ├── cadastre-<release>-<insee>-sections.json.gz
│   └── cadastre-<release>-<insee>-sections.manifest.json
├── wikidata/                           # coordinates by INSEE code (optional)
│   ├── wikidata-communes.csv
│   └── wikidata-communes.manifest.json
└── derived/                            # run-derived caches (optional)
    └── contours/
        └── geometry_checks/            # versioned geometry-check metadata
            ├── manifest.json
            └── geometry_checks.parquet
```

French-commune `place_seed` responses also use `08_processing/raw/` in the
pipeline layout. A `raw-data` directory is reusable only when the request,
target and COG hashes match a valid manifest; otherwise strict offline mode
records an acquisition error instead of inventing a contour.

The optional `derived/` directory holds **run-derived caches** — today the
geometry-checks metadata the contour steps (09b, 16, 17, 18) reuse to avoid
recomputing `ST_IsValid`/`ST_IsEmpty` on every pass. It is written by the
`cache` command from the working directory's `_derived_cache/`, read back by
`collect` through `--offline-data-directory`, and versioned: a cache written
by another DuckDB/spatial build is ignored and recomputed. A missing or
corrupt `derived/` directory is never an error — the checks are simply
recomputed.

**2. Pipeline layout** — the working-directory shape produced by `collect`:
`01_processing/raw/` feeds `insee`, `02_processing/raw/` feeds `laposte`,
`06_processing/raw/` feeds `adminexpress`, `08_processing/raw/` feeds
`overpass`, `09_processing/raw/` feeds `openhistoricalmap`, and
`10_processing/raw/` feeds `geoboundaries`. A previous run can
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
nor the IGN catalog, nor Overpass/OHM, nor a DuckDB extension installation.
Useful to replay the pipeline in an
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

Overpass and OHM responses are indexed by the hash of the canonical query,
the complete target set and the COG version. Empty responses are cached too.
The old prefix/entity filenames are accepted only as an explicit offline
migration input; new responses use `<request-hash>.json` plus a manifest.
A missing strict-offline response is recorded in the acquisition manifest
and leaves the affected candidates in `review_queue.csv`; it never creates a
valid contour. With a cache-first flag, missing responses are queried online
instead. The same rules apply to OHM in `09_processing/raw/`.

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

To let the OSM acquisitions also consult cached QLever responses (for
instance a snapshot replayed from a run that used the QLever fallback), add
`--qlever-cache-first` instead:

```bash
geo_data_collector collect \
    --acquisition-config-file ./config/config-acquisition.yaml \
    --working-directory ./output \
    --overwrite-working-directory \
    --offline \
    --qlever-cache-first \
    --offline-data-directory ./raw-data
```

The lookup order becomes: Overpass cache (provided, then step cache) →
**cached QLever responses** (`raw-data/qlever/` — older caches keep them in
`raw-data/overpass/` — then step cache) →
Overpass cache negative entries → legacy migration → Overpass online →
QLever fallback on endpoint failure. The run still requires
`qlever.enabled: true` in the acquisition config, and a cached QLever
response served this way does not mark the run as degraded — it is a chosen
read source, not a fallback.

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
mkdir -p raw-data/insee raw-data/laposte raw-data/adminexpress raw-data/overpass raw-data/openhistoricalmap raw-data/geoboundaries

# Step 01 — INSEE COG (8 CSV files)
cp output/01_processing/raw/*.csv raw-data/insee/

# Step 02 — LaPoste Hexasmal
cp output/02_processing/raw/*.csv raw-data/laposte/

# Step 06 — Admin Express COG (5 GeoParquet files)
cp output/06_processing/raw/*.parquet raw-data/adminexpress/

# Steps 08–09 — Overpass/OHM responses and manifests cached by the pipeline
cp output/08_processing/raw/*.json raw-data/overpass/ 2>/dev/null || true
cp output/09_processing/raw/*.json raw-data/openhistoricalmap/ 2>/dev/null || true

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
| `--offline-data-directory` without offline mode (and without a cache-first flag) | Explicit error at startup |
| `--overpass-cache-first` without `--offline-data-directory` | Explicit error at startup |
| `--qlever-cache-first` without `--offline-data-directory` | Explicit error at startup |
| `--geoboundaries-cache-first` or `--ohm-cache-first` without `--offline-data-directory` | Explicit error at startup |
| `--overpass-cache-first` + `overpass` in `--offline-sources` | Error: the source cannot be strictly offline and cache-first at the same time |
| `--qlever-cache-first` + `overpass` in `--offline-sources` | Error: the source cannot be strictly offline and cache-first at the same time |
| `--qlever-cache-first` with `qlever.enabled: false` | Explicit error at startup |
| `--geoboundaries-cache-first` + `geoboundaries` in `--offline-sources` | Error: the source cannot be strictly offline and cache-first at the same time |
| `--ohm-cache-first` + `openhistoricalmap` in `--offline-sources` | Error: the source cannot be strictly offline and cache-first at the same time |
| Offline directory does not exist | Explicit error at startup |
| Missing raw file (`insee`, `laposte`, `adminexpress`) | **Run fails** with the name of the expected file and directory — no fallback download is attempted |
| Missing Overpass/OHM response (strict offline) | Acquisition error manifest + candidate in `review_queue.csv`; no final geometry |
| Missing Overpass/OHM response (cache-first) | Fetched online; on network failure: error logged and candidate remains in review |
| Missing geoBoundaries file (`--geoboundaries-cache-first`) | Downloaded from the API; on network failure the step 10 error is logged (add-on, never-fail) and the run completes |

### Note: DuckDB extensions on a fresh machine

Outside Docker, DuckDB loads the `icu`, `json` and `spatial` extensions. On
the first launch with network access, DuckDB may have to download them. A
strict-offline run never installs them: provide a preloaded extension directory
via `--duckdb-extension-directory /path/to/extensions`. For a 100 % offline run
on a machine that has never run the pipeline:

- run the pipeline once with network access (the extensions are then cached), or
- provide an extensions directory via
  `--duckdb-extension-directory /path/to/extensions`.

## Cache the raw data (`cache` command)

`geo_data_collector cache` exports the **raw data** downloaded by the last
computation — the `raw/` directory of each acquisition source (steps 01
INSEE, 02 LaPoste, 06 Admin Express, 08 Overpass, 09 OHM, 10 geoBoundaries,
including response manifests) — to a
**local folder** or an **S3 bucket/prefix**, in the canonical offline layout
(`<dest>/insee/`, `<dest>/laposte/`, `<dest>/adminexpress/`,
`<dest>/overpass/`, `<dest>/qlever/`, `<dest>/openhistoricalmap/`,
`<dest>/geoboundaries/`). The QLever fallback responses of step 08 are
exported under `<dest>/qlever/`, apart from the Overpass ones. The
run-derived caches of the working directory's `_derived_cache/` (the
versioned geometry-checks metadata — not acquisition responses, not
intermediate computation artefacts) are exported under `<dest>/derived/`, so
replacing a cache never drops them. The cache feeds the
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
- **Failed acquisitions**: error response manifests (and their paired raw
  file) are **not** exported — a cache never propagates a failure. Offline
  replay reports a plain cache miss for those requests (same outcome as
  before); cache-first or online mode simply retries them.
- **Derived caches**: `_derived_cache/` is exported under `<dest>/derived/`
  when present (a working directory without one simply exports nothing
  extra). A later `collect --offline-data-directory <dest>` reads it back;
  a stale or corrupt derived cache is ignored and recomputed.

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
├── acquisition/      # Suppliers (insee, laposte, adminexpress, overpass, openhistoricalmap, geoboundaries, cadastre, wikidata)
│   └── suppliers/    #   Requests + quality checks per source
├── processings/      # The 14 pipeline steps
├── graph/            # Event graph (igraph)
├── metadata.py       # Registry of the data produced by each step
└── utils/            # DuckDB, logging, offline mode
```

## License

MIT
