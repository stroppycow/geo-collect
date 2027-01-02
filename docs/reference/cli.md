# CLI reference

The entry point is `geo_data_collector` (declared in `pyproject.toml` →
`rnipp_geo_data_collector.cli:app`), built with
[Typer](https://typer.tiangolo.com/).

## Commands

The CLI is a Typer group with four commands:

```text
geo_data_collector collect [OPTIONS]   # run the acquisition and contour pipeline
geo_data_collector cache [OPTIONS]     # export the raw data of the last computation (local folder or S3)
geo_data_collector restore [OPTIONS]   # restore a raw-data cache into a local directory
geo_data_collector annotate [OPTIONS]  # launch the local contour-review map application
```

## `collect` options

| Option | Default | Description |
|---|---|---|
| `--acquisition-config-file PATH` | `None` | Acquisition configuration file (YAML/JSON). If absent: code defaults. |
| `--exceptions-handler-config-file PATH` | `None` | Exceptions file (ignored/corrected). |
| `--working-directory PATH` | `./output` | Output and temporary working directory. |
| `--overwrite-working-directory / --no-overwrite-working-directory` | `False` | Allow deleting the directory if it already exists. |
| `--offline / --no-offline` | `False` | Do not download anything: all acquisition sources (insee, laposte, adminexpress, overpass, openhistoricalmap, geoboundaries, cadastre, wikidata) read the raw files provided in `--offline-data-directory`. |
| `--offline-data-directory PATH` | `None` | Directory of pre-downloaded raw files, in either layout: one sub-directory per source (`<dir>/insee/`, `<dir>/laposte/`, `<dir>/adminexpress/`, `<dir>/overpass/`, `<dir>/qlever/`, `<dir>/openhistoricalmap/`, `<dir>/geoboundaries/` — the format exported by `cache`; `qlever/` holds the cached QLever fallback responses) or a working directory (`<dir>/01_processing/raw/`, …). Required with `--offline` or `--offline-sources`; rejected without them. |
| `--offline-sources TEXT` | `None` | Comma-separated subset of sources to read offline from `--offline-data-directory` (`insee`, `laposte`, `adminexpress`, `overpass`, `openhistoricalmap`, `geoboundaries`, `cadastre`, `wikidata`), e.g. `adminexpress` or `insee,laposte`. The other sources are downloaded as usual (partial offline mode). Mutually exclusive with `--offline`. |
| `--overpass-cache-first / --no-overpass-cache-first` | `False` | Overpass-only mixed mode: the step 08 boundary and French-commune place-seed responses are read from `<--offline-data-directory>/overpass/` when present (then from the step cache) and queried online when missing. Requires `--offline-data-directory`. With `--offline`, the other sources stay strictly offline. Cannot be combined with `overpass` listed in `--offline-sources`. |
| `--qlever-cache-first / --no-qlever-cache-first` | `False` | QLever-cache-first mixed mode for the OSM acquisitions (steps 08 and 09): each request consults the Overpass caches first (supplied offline cache, then step cache), then the cached QLever responses (`<--offline-data-directory>/qlever/` — `cache` exports them there; older caches keep them under `overpass/` — then the step cache), and follows the usual acquisition pipeline (Overpass online, QLever fallback on endpoint failure) when missing. A cache hit never degrades the run. Requires `--offline-data-directory` and `qlever.enabled: true` in the acquisition config. With `--offline`, the other sources stay strictly offline. Cannot be combined with `overpass` listed in `--offline-sources`. |
| `--overpass-retry-failed / --no-overpass-retry-failed` | `False` | Re-query Overpass requests whose error manifest is still recent. By default a failed Overpass acquisition is negatively cached: its error manifest is reused instead of re-queried for `overpass.error_retry_after_seconds` (default 24 h), so repeated runs do not repeat the same failing requests. This flag forces a fresh attempt regardless of that delay. |
| `--ohm-cache-first / --no-ohm-cache-first` | `False` | OHM-only mixed mode: hashed OHM responses and manifests are read from `<--offline-data-directory>/openhistoricalmap/` when present (then from the step cache) and queried online when missing. Requires `--offline-data-directory`. With `--offline`, the other sources stay strictly offline. Cannot be combined with `openhistoricalmap` listed in `--offline-sources`. |
| `--geoboundaries-cache-first / --no-geoboundaries-cache-first` | `False` | geoBoundaries-only mixed mode: the step 10 raw files are read from `<--offline-data-directory>/geoboundaries/` when present (then from the step cache) and downloaded when missing. Requires `--offline-data-directory`. With `--offline`, the other sources stay strictly offline. Cannot be combined with `geoboundaries` listed in `--offline-sources`. |
| `--threads INT` | `1` | DuckDB threads. |
| `--duckdb-extension-directory PATH` | `None` | DuckDB extensions directory. |
| `--duckdb-memory-limit TEXT` | `10GB` | DuckDB memory limit. |
| `--duckdb-max-temp-directory-size TEXT` | `50GB` | Max size of the DuckDB temporary directory. |
| `--loglevel TEXT` | `INFO` | Logging level (`DEBUG`, `INFO`, `WARNING`, `ERROR`). |
| `--log-stdout / --no-log-stdout` | `True` | Emit logs to standard output. |
| `--log-file PATH` | `None` | Also write logs to this file. |

## `annotate` options

```bash
geo_data_collector annotate \
  --working-directory /tmp/cog-output \
  --review-file /tmp/cog-output/18_processing/contour_review.json \
  --reviewer "your-name"
```

| Option | Default | Description |
|---|---|---|
| `--working-directory PATH` | `./output` | Completed contour working directory. |
| `--review-file PATH` | `<working-directory>/18_processing/contour_review.json` | Versioned decision sidecar written atomically. |
| `--host TEXT` | `127.0.0.1` | Local HTTP listen address. |
| `--port INT` | `5004` | Local HTTP port. |
| `--rules-version TEXT` | `cog-contours-2026-01` | Contour rules version bound to each decision. |
| `--reviewer TEXT` | OS user | Reviewer name stored in decisions. |
| `--prepare-only` | `False` | Prepare and print counts without starting the server. |
| `--loglevel`, `--log-stdout`, `--log-file` | usual defaults | Logging controls. |

The application reads the review queue, candidate tables, historical proposals
and COG metadata. Preparation is metadata-only; the one-case UI loads complete,
non-simplified geometries only for the current case and selected graph nodes.
It provides category navigation with live arbitration volumes, multi-node and
multi-candidate map comparison, and a zoomable/collapsible event graph. Its
qualified graph view is the default, while the optional all-edge view marks
ambiguous/cross-type edges as non-probative. Component and entity responses are
bounded; see [the contour guide](../contours.md#human-annotation-application)
for the routes and limits. The application writes only the selected sidecar,
using the hashed decision contract, and does not modify source artifacts or
final GeoParquet files.

## Orchestration

```mermaid
flowchart TD
    CLI[cli.py<br/>geo_data_collector] --> C[collect<br/>cmd_collect_geo_data]
    CLI --> K[cache<br/>cmd_cache]
    CLI --> R[restore<br/>cmd_restore]
    CLI --> A[annotate<br/>cmd_annotate]
    A --> D[18_processing/contour_review.json]
    C --> M[main.py<br/>collect_geo_data]
    M --> S1[01 · download_cog_data]
    M --> S2[02 · download_laposte_data]
    M --> S3[03 · correct_metropolitan_france_dummy]
    M --> S4[04 · typologize_communes]
    M --> S5[05 · merge_postal_codes]
    M --> S6[06 · download_adminexpress_data]
    M --> S7[07 · merge_adminexpress_geometry]
    M --> S8[08 · merge_osm_geometry]
    K --> CA[cache/<br/>cache_raw_data]
    CA --> LOC[local destination]
    CA --> S3B[S3 destination]
    R --> RA[cache/<br/>restore_cache]
    RA --> LOC
    RA --> S3B
```

## Offline mode

Offline mode is **per source**. Each acquisition source reads its raw files
from `--offline-data-directory` instead of downloading them; the usual
content checks then run on them. Steps 03–05 never download anything and
are unaffected.

| Source | Step | Files read from |
|---|---|---|
| `insee` | 01 — INSEE COG | `<dir>/insee/` (8 CSV) |
| `laposte` | 02 — LaPoste Hexasmal | `<dir>/laposte/laposte_hexasmal.csv` |
| `adminexpress` | 06 — Admin Express COG | `<dir>/adminexpress/` (5 GeoParquet) |
| `overpass` | 08 — OSM completion and French-commune place seeds | `<dir>/overpass/` (hashed JSON responses and `.manifest.json` files) |
| `qlever` (cache-first only) | 08 — OSM fallback | `<dir>/qlever/` (hashed JSON responses and `.manifest.json` files; older caches keep them under `<dir>/overpass/`) |
| `openhistoricalmap` | 09 — OHM candidates | `<dir>/openhistoricalmap/` (hashed JSON responses and `.manifest.json` files) |
| `geoboundaries` | 10 — geoBoundaries download | `<dir>/geoboundaries/` (4 GeoJSON: MAR ADM0 + ADM2, TUN ADM0, DZA ADM0) |
| `cadastre` | 09 — former-commune contours | `<dir>/cadastre/` (Etalab section files, always read cache-first) |
| `wikidata` | 09 — seats of former communes | `<dir>/wikidata/wikidata-communes.csv` (one response, always read cache-first) |

Two layouts are accepted for `--offline-data-directory`, and the canonical
one takes precedence when both are present:

**1. Canonical layout** — one sub-directory per source, named after the
sources (not after the processing order):

```text
<offline-data-directory>/
├── insee/         # communes.csv, departements.csv, ... (8 CSV)
├── laposte/       # laposte_hexasmal.csv
├── adminexpress/  # commune.parquet, departement.parquet, ... (5 files)
├── overpass/      # <request-hash>.json + <request-hash>.manifest.json
│                  # (including French-commune place_seed requests)
├── qlever/        # cached QLever fallback responses, read by --qlever-cache-first
│                  # (older caches keep them under overpass/)
├── openhistoricalmap/
│                  # <request-hash>.json + <request-hash>.manifest.json
├── geoboundaries/ # geoBoundaries-<ISO3>-<LEVEL>.geojson (MAR ADM0 + ADM2, TUN ADM0, DZA ADM0)
└── derived/       # run-derived caches (optional): contours/geometry_checks/
                   # (manifest.json + geometry_checks.parquet), read back by the
                   # contour steps; versioned, ignored and recomputed when stale
```

**2. Pipeline layout** — the working directory shape produced by `collect`:
a previous run can therefore be fed back offline **directly** by pointing at
its working directory (the recommended way is to export its raw data first
with the [`cache` command](#cache-command), which produces layout 1):

```text
<offline-data-directory>/
├── 01_processing/raw/   # read for the insee source
├── 02_processing/raw/   # read for the laposte source
├── 06_processing/raw/   # read for the adminexpress source
├── 08_processing/raw/   # read for the overpass source and place_seed requests
├── 09_processing/raw/   # read for the openhistoricalmap source
└── 10_processing/raw/   # read for the geoboundaries source
```

In both layouts the raw files are resolved by their source-specific names or
request hashes inside the resolved per-source directory. OSM/OHM cache hits
also require a current manifest and matching request, target and COG hashes;
the run logs which layout it picked when the pipeline one is used. Postal
enrichment canonicalises graph vertex order so repeated runs with the same
logical COG inputs produce stable file hashes. If an older run produced a
different enriched COG snapshot, use `--overpass-cache-first` once to refresh
its Overpass manifests instead of bypassing the hash check. Cache-first writes
new responses to the current run's step cache, not back to the supplied offline
directory; use that refreshed working directory as the next offline data
directory, or export its raw files to a new cache destination.

### Fully offline

`--offline` reads **all** sources from the directory:

```bash
geo_data_collector collect \
    --acquisition-config-file ./config/config-acquisition.yaml \
    --exceptions-handler-config-file ./config/config-exceptions-handler.yaml \
    --working-directory ./output-offline --overwrite-working-directory \
    --offline --offline-data-directory ./output
```

`./output` is itself a working directory: its pipeline layout is accepted
directly (see [layout 2](#offline-mode)), so a previous run can be replayed
offline as-is.

### Partially offline (per source)

`--offline-sources` selects a comma-separated subset of sources; the others
are downloaded as usual:

```bash
# IGN contours provided locally, INSEE and LaPoste downloaded:
geo_data_collector collect ... --offline-sources adminexpress \
    --offline-data-directory ./output

# INSEE and LaPoste provided locally, IGN downloaded:
geo_data_collector collect ... --offline-sources insee,laposte \
    --offline-data-directory ./output
```

`--offline` and `--offline-sources` are mutually exclusive.

A missing raw file for an offline source stops the run with an explicit
message naming the file and the directory; the download is never attempted
as a fallback for that source. The `overpass` source is the exception: a
missing cached Overpass response only logs an error manifest — the concerned
boundary entities keep a NULL geometry (listed in
`08_processing/geometry_coverage.csv`), and a missing French-commune
`place_seed` response leaves that Voronoi case unresolved. OHM behaves the
same way for its missing hashed responses.

### Cache-first (mixed mode)

`--overpass-cache-first`, `--ohm-cache-first` and
`--geoboundaries-cache-first` each relax the offline guarantee for a single
source: every file is looked up in the offline directory of that source
(`<dir>/overpass/`, `<dir>/openhistoricalmap/` or `<dir>/geoboundaries/`, or
`<dir>/08_processing/raw/`, `<dir>/09_processing/raw/` / `<dir>/10_processing/raw/`
for a previous working directory), **then** in the step cache
(`<working-directory>/08_processing/raw/`, `.../09_processing/raw/` or
`.../10_processing/raw/`), and finally **downloaded** when missing (the fresh
file is cached back into the step cache):

```bash
# Partial snapshot, gaps filled online, other sources offline:
geo_data_collector collect ... --offline --overpass-cache-first \
    --offline-data-directory ./raw-data
geo_data_collector collect ... --offline --ohm-cache-first \
    --offline-data-directory ./raw-data
geo_data_collector collect ... --offline --geoboundaries-cache-first \
    --offline-data-directory ./raw-data
```

Each requires `--offline-data-directory`, and cannot be combined with its own
source listed in `--offline-sources` (a source cannot be strictly offline and
cache-first at the same time). With `--offline`, the other sources stay
strictly offline; without `--offline`, only that source is cache-first and
everything else is downloaded as usual. A failed download only logs an error:
for Overpass the concerned entities keep a NULL geometry (or a French-commune
Voronoi case remains unresolved), for OHM the affected historical candidates
remain unresolved, and for geoBoundaries the step 10 add-on error is logged
and the run completes.

`--qlever-cache-first` is a variant of `--overpass-cache-first` for the OSM
acquisitions (steps 08 and 09). Each request first consults the Overpass
caches (supplied offline cache, then step cache), then the cached QLever
responses — which `cache` exports under `<dir>/qlever/` (older caches keep
them under `<dir>/overpass/`), and which live in the step cache
`<working-directory>/08_processing/raw/` under their QLever endpoint
identity — and finally follows the usual acquisition pipeline (Overpass
online, QLever fallback on endpoint failure):

```bash
# Prefer the cached QLever responses, fill the gaps online:
geo_data_collector collect ... --offline --qlever-cache-first \
    --offline-data-directory ./raw-data
```

It requires `--offline-data-directory` and `qlever.enabled: true` in the
acquisition config, cannot be combined with `overpass` listed in
`--offline-sources`, and — unlike the endpoint failure fallback — a cached
QLever response served this way does **not** mark the run as degraded: it is
a chosen read source, not a fallback.

Failed Overpass acquisitions are negatively cached: the error manifest of a
failed request is reused instead of re-querying it for
`overpass.error_retry_after_seconds` (default 24 h, configurable in the
acquisition file; 0 disables the mechanism), so repeated runs do not repeat
the same failing Overpass queries. `--overpass-retry-failed` forces a fresh
attempt of those recently failed requests regardless of the delay. Only
request-level failures (e.g. HTTP 400) are negatively cached: an
endpoint-level failure (Overpass unavailable) switches to the QLever
fallback (`qlever` configuration section) when one is available, and stops
the batch otherwise — untried requests get no manifest and are retried on
the next run. The recorded error never becomes a geometry — the affected
cases stay unresolved — and strict offline mode is unaffected (it never
queries the network, QLever fallback included).

## `cache` command

`geo_data_collector cache` exports the **raw data** downloaded by the last
computation — the `raw/` directory of each acquisition source (steps 01
INSEE, 02 LaPoste, 06 Admin Express, 08 Overpass, 09 OHM, 10 geoBoundaries) — to a
**local folder** or an **S3 bucket/prefix**, in the canonical offline layout
(`<dest>/insee/`, `<dest>/laposte/`, `<dest>/adminexpress/`,
`<dest>/overpass/`, `<dest>/qlever/`, `<dest>/openhistoricalmap/`,
`<dest>/geoboundaries/`). The QLever fallback responses cached in
`08_processing/raw/` are exported under `<dest>/qlever/`, apart from the
Overpass ones. The run-derived caches of the working directory's
`_derived_cache/` (the versioned geometry-checks metadata the contour steps
reuse — not acquisition responses, not intermediate computation artefacts)
are exported under `<dest>/derived/` when present, so replacing a cache
never drops them; a later `collect` run reads them back through
`--offline-data-directory` and ignores (recomputes) one written by another
DuckDB/spatial build or one that fails its manifest hash. The cache feeds
the [offline mode](#offline-mode) directly. The backend is chosen by the
`--destination` scheme: a plain path is local, `s3://bucket/prefix` targets
S3 (or any S3-compatible store via `--s3-endpoint-url`). Sources whose raw
directory is missing or empty are skipped (logged); a working directory
without any raw data fails with an explicit error.

Failed acquisitions are **not** exported: a response manifest carrying a
non-empty `error` field — and its paired raw response file, when present —
is left behind, so a cache never propagates a failure. Replaying such a
cache is unaffected: in strict offline mode a missing request is reported as
a plain cache miss (the same outcome the error manifest produced), and in
cache-first or online mode the request is simply retried instead of honoring
the negatively-cached error of the exporting machine. A source whose raw
directory holds only failed acquisitions is skipped like an empty one.

### Options

| Option | Default | Description |
|---|---|---|
| `--working-directory PATH` | `./output` | Working directory to export the raw data from (the last computation). |
| `--destination TEXT` | — (**required**) | Local directory path, or `s3://bucket/prefix` URI. |
| `--force` | `False` | Do not prompt: delete the existing destination content and replace it without confirmation. |
| `--s3-endpoint-url URL` | `AWS_ENDPOINT_URL` / profile | S3-compatible server endpoint URL. |
| `--s3-region TEXT` | `AWS_REGION`/`AWS_DEFAULT_REGION` / profile | S3 region. |
| `--s3-access-key-id TEXT` | `AWS_ACCESS_KEY_ID` / credential chain | S3 access key ID (must be given with `--s3-secret-access-key`). |
| `--s3-secret-access-key TEXT` | `AWS_SECRET_ACCESS_KEY` / credential chain | S3 secret access key. |
| `--s3-session-token TEXT` | `AWS_SESSION_TOKEN` / credential chain | S3 session token. |
| `--loglevel TEXT` | `INFO` | Logging level (`DEBUG`, `INFO`, `WARNING`, `ERROR`). |
| `--log-stdout / --no-log-stdout` | `True` | Emit logs to standard output. |
| `--log-file PATH` | `None` | Also write logs to this file. |

When no S3 option is given, boto3's default chain applies: the standard
`AWS_*` environment variables, then the shared credentials/config files, then
the IAM role.

### Replacement confirmation

When the destination already holds content (non-empty local directory, or at
least one object under the S3 prefix), the run stops on a confirmation
prompt showing the file count and total size:

```text
The destination s3://bucket/prefix contains 42 file(s) (1.2 GiB). Delete all
of it and replace it with the raw data of ./output? [y/N]:
```

- `y` deletes the whole destination content and exports the raw data into
  it; `n` aborts (`Aborted!`, exit code 1) leaving the destination untouched.
- `--force` skips the prompt (the removal is still logged).
- Without a terminal (CI, pipes) and without `--force`, the run fails with an
  explicit error instead of prompting.
- A local destination equal to the working directory, an ancestor of it, or
  inside it is refused: clearing it would delete the source.
- `s3://bucket` without a prefix targets the **whole bucket**: an extra
  warning is logged and included in the prompt.

### Examples

```bash
# Cache the raw data to a local folder (prompts before replacing content):
geo_data_collector cache --working-directory ./output --destination ./cache-run-2026

# Same, non-interactively:
geo_data_collector cache --destination ./cache-run-2026 --force

# Cache to S3 with explicit settings:
geo_data_collector cache \
    --destination s3://my-bucket/raw-data/latest \
    --s3-endpoint-url https://s3.example.fr \
    --s3-region fr-par1 \
    --s3-access-key-id "$AWS_ACCESS_KEY_ID" \
    --s3-secret-access-key "$AWS_SECRET_ACCESS_KEY" \
    --force

# Cache to S3 using only the standard AWS_* environment variables:
AWS_ACCESS_KEY_ID=... AWS_SECRET_ACCESS_KEY=... AWS_DEFAULT_REGION=us-east-1 \
AWS_ENDPOINT_URL=https://s3.example.fr \
geo_data_collector cache --destination s3://my-bucket/raw-data/latest
```

The cache feeds the offline mode as-is — it is written in the
[canonical layout](#offline-mode):

```bash
geo_data_collector collect --offline \
    --offline-data-directory ./cache-run-2026 \
    --working-directory ./output-rerun
```

An S3 cache is materialised locally with [`restore`](#restore-command)
first.

## `restore` command

`geo_data_collector restore` is the reverse of `cache` (« cache = push,
restore = pull »): it materialises a raw-data cache — a **local folder**
or an **S3 bucket/prefix** — into a local directory, so it can be fed back
to `collect` through `--offline-data-directory`. The source backend is
chosen by the `--from` scheme, exactly like `--destination` for `cache`; the
same `--force` / confirmation semantics apply to the target.

### Options

| Option | Default | Description |
|---|---|---|
| `--from TEXT` | — (**required**) | Cache to restore: local directory path, or `s3://bucket/prefix` URI. |
| `--to PATH` | — (**required**) | Local directory to restore the cache into. |
| `--force` | `False` | Do not prompt: delete the existing target content and restore without confirmation. |
| `--s3-endpoint-url URL` | `AWS_ENDPOINT_URL` / profile | S3-compatible server endpoint URL. |
| `--s3-region TEXT` | `AWS_REGION`/`AWS_DEFAULT_REGION` / profile | S3 region. |
| `--s3-access-key-id TEXT` | `AWS_ACCESS_KEY_ID` / credential chain | S3 access key ID (must be given with `--s3-secret-access-key`). |
| `--s3-secret-access-key TEXT` | `AWS_SECRET_ACCESS_KEY` / credential chain | S3 secret access key. |
| `--s3-session-token TEXT` | `AWS_SESSION_TOKEN` / credential chain | S3 session token. |
| `--loglevel TEXT` | `INFO` | Logging level (`DEBUG`, `INFO`, `WARNING`, `ERROR`). |
| `--log-stdout / --no-log-stdout` | `True` | Emit logs to standard output. |
| `--log-file PATH` | `None` | Also write logs to this file. |

The S3 settings behave exactly like the `cache` ones (CLI options first,
then the boto3 default chain: `AWS_*` environment variables, shared
credentials/config files, IAM role). When the target already holds content,
the same confirmation prompt as `cache` runs (file count and total size,
`--force` to skip, explicit error without a terminal); a target equal to the
source, an ancestor of it, or inside it is refused. An empty or nonexistent
source fails with an explicit error.

### Examples

```bash
# A local cache feeds the offline mode directly — restore is only needed
# for S3 sources:
geo_data_collector collect --offline \
    --offline-data-directory ./cache-run-2026 \
    --working-directory ./output-rerun

# Restore an S3 cache (explicit settings), then replay it offline:
geo_data_collector restore \
    --from s3://my-bucket/raw-data/latest \
    --to ./cache-run-2026 \
    --s3-endpoint-url https://s3.example.fr \
    --s3-region fr-par1 \
    --s3-access-key-id "$AWS_ACCESS_KEY_ID" \
    --s3-secret-access-key "$AWS_SECRET_ACCESS_KEY"
geo_data_collector collect --offline \
    --offline-data-directory ./cache-run-2026 \
    --working-directory ./output-rerun

# Restore an S3 cache using only the standard AWS_* environment variables:
AWS_ACCESS_KEY_ID=... AWS_SECRET_ACCESS_KEY=... AWS_DEFAULT_REGION=us-east-1 \
AWS_ENDPOINT_URL=https://s3.example.fr \
geo_data_collector restore --from s3://my-bucket/raw-data/latest \
    --to ./cache-run-2026 --force
```

## Generated code documentation

::: rnipp_geo_data_collector.cli
    options:
      members:
        - cmd_collect_geo_data
        - cmd_cache
        - cmd_restore

::: rnipp_geo_data_collector.main
    options:
      members:
        - collect_geo_data

::: rnipp_geo_data_collector.cache
    options:
      members:
        - cache_raw_data
        - restore_cache
        - parse_destination
