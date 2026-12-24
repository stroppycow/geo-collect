# Step 10 — Download geoBoundaries boundaries

!!! abstract "Summary"
    The **shared acquisition step**: downloads the administrative boundary
    files of the configured countries from **geoBoundaries** (gbOpen, ODbL),
    checks them (parseable FeatureCollection, non-empty features, OGC-valid
    geometries), converts each file to a **GeoParquet boundary table** and
    registers it in `current_stored_data` (`geoboundaries_<iso3>_<level>`
    keys). Adding a country or an administrative level is **configuration
    only** — no code change. Today it provides the Morocco ADM0/ADM2 tables
    consumed by step 11 (Morocco protectorate partition), the Tunisia
    ADM0 table consumed by step 12 (Tunisia protectorate partition),
    the Algeria ADM0 table consumed by step 13 (Algeria departments
    partition), the 21 former-colony countries ADM0 tables + CMR ADM1 +
    IND ADM1/ADM2 consumed by step 14 (former-colonies partition) and the
    207-country ADM0 tables consumed by step 15 (foreign-territories
    partition) — the last two groups added by configuration alone, as
    promised. An add-on
    infrastructure step: it **never fails the run** (to be revisited when the
    first non-add-on consumer appears).

## 1. Methodological level

### Goal

Provide current national and administrative boundaries for any country, in
the pipeline-native format (GeoParquet), decoupled from any downstream
consumer. The COG chain (steps 01–09) covers metropolitan France and the
DROM; former protectorates and other foreign territories have no COG
successor, and their current boundaries come from external sources — the
step 11 Morocco partition is the first consumer, the step 12 Tunisia
partition the second, the step 13 Algeria partition the third, the
step 14 former-colonies partition the fourth and the step 15
foreign-territories partition the fifth (207 ADM0 tables — all added by
configuration alone), further countries will be added the same
way.

### Why geoBoundaries

- the **gbOpen** releases publish one GeoJSON file per country (ISO 3166-1
  alpha-3 code) and per administrative level (ADM0 country, ADM1 region,
  ADM2 province…), under the **ODbL** licence;
- the API (`<api_url>/<iso3>/<level>/`) resolves the **current release** at
  run time — download URL, licence, snapshot id (`boundaryID`) and build
  date are read from the API response, nothing is hardcoded;
- strict arrival checks: parseable FeatureCollection, non-empty features,
  every geometry OGC-valid (`ST_IsValid`).

### Parameters and influence on the result

| Parameter | Influence on the result |
|---|---|
| `geoboundaries.countries` | The downloaded boundaries: one entry per country (`iso3`) with its administrative `levels` |
| `geoboundaries.api_url` | The geoBoundaries API of the current releases; change it to point at a mirror |
| `geoboundaries.backoff_factor`, `max_retries`, `connect_timeout`, `read_timeout` | Network robustness only |

### Position in the process

```mermaid
flowchart LR
    E09[09 · Historical contours] --> E10["10 · geoBoundaries download<br/>(this step)"] --> E11[11 · Morocco partition] --> E12[12 · Tunisia partition] --> E13[13 · Algeria partition] --> E14[14 · Former-colonies partition] --> E16[16 · External approx merge]
    E10 --> E15["15 · Foreign-territories partition<br/>(standalone — never merged)"]
```

Steps 10 to 16 are **add-on deliverables** outside the COG chain: they
never fail the run (`main.py` catches every error, logs it, and the
pipeline still completes). Step 16 merges whichever backfillable
partitions are registered back into the chain tables (see its
[card](16-external-approx-merge.md)); the step 15 foreign-territories
partition is standalone — the `pays` / `territoires` identity registries
carry no geometry column, so the merge never consumes it (see its
[card](15-foreign-territories.md)).

## 2. Functional level

### Implementation

- Entry function: [`download_geoboundaries_data`](../../reference/processings.md)
  (`src/rnipp_geo_data_collector/processings/download_geoboundaries_data.py`)
- Request: `RequestGeoBoundaries` + `OutputPathsRequestGeoBoundaries`,
  naming helpers `geoboundaries_filename` / `geoboundaries_registry_key`
  (`acquisition/suppliers/geoboundaries/requests.py`)
- Configuration models: `GeoBoundariesSupplierConfig` +
  `GeoBoundariesCountryConfig` (`acquisition/suppliers/geoboundaries/config.py`)
- Conversion: pure DuckDB spatial — `ST_Read` (GeoJSON → table) +
  `COPY … (FORMAT PARQUET)`; no new dependency
- Registry metadata: `GeoParquetFileMetadata` (`metadata.py`)

### Business rules

| Rule | Wording | Source |
|---|---|---|
| Current release | The download URL is resolved from the API at run time; the licence, `boundaryID` and build date are logged and kept on the request for provenance | `RequestGeoBoundaries._api_metadata` |
| Naming | Raw file `geoBoundaries-<ISO3>-<LEVEL>.geojson` (`raw/`), Parquet table `geoBoundaries-<ISO3>-<LEVEL>.parquet` (`cleaned/`) | `geoboundaries_filename` |
| Content checks | Parseable FeatureCollection, non-empty features, every geometry OGC-valid (`ST_IsValid`) | `RequestGeoBoundaries.check_content` |
| Parquet schema | `iso3`, `level`, `shape_name`, `shape_iso`, `shape_id`, `shape_group`, `shape_type`, `geometry` (EPSG:4326) — the gbOpen properties snake_cased plus the download identity, so each table is self-describing | `BOUNDARIES_COLNAMES` + `_convert_geojson_to_parquet` |
| Registry | `geoboundaries_<iso3>_<level>` → `GeoParquetFileMetadata` (importable by any downstream step) | `geoboundaries_registry_key` |
| Offline mode | The raw GeoJSON files are copied from the offline directory (the API is not queried); the checks and the conversion are unchanged | `send_or_use_offline_raw` |
| Cache-first mode | `--geoboundaries-cache-first`: each raw file is copied from the offline directory when present, reused from the step cache when present, and downloaded from the API only when missing elsewhere | `send_or_use_cache_first_raw` |

### Inputs / Outputs / Dependencies

| | Detail |
|---|---|
| **Inputs** | geoBoundaries API (or the offline raw directory), `AcquisitionConfig.geoboundaries`, DuckDB (spatial extension) |
| **Outputs** | `<work>/10_processing/raw/geoBoundaries-<ISO3>-<LEVEL>.geojson`, `<work>/10_processing/cleaned/geoBoundaries-<ISO3>-<LEVEL>.parquet`, registered as `geoboundaries_<iso3>_<level>` in the registry |
| **Dependencies** | DuckDB + spatial extension, `InfoCurrentStoredData`, `GeoParquetFileMetadata` |

### Detailed behaviour

A missing offline file, an API failure or invalid content raises a
`RuntimeError`, caught by `main.py`: the error is logged, the run continues
and the downstream consumers (step 11) find no registered tables and log
their own error — the whole block never fails the run.

## 3. Technical level

### Change the behaviour

- Add a country or a level: append an entry to `geoboundaries.countries` in
  `config/config-acquisition.yaml` — **no code change**;
- Parquet column schema: `BOUNDARIES_COLNAMES` + the `SELECT` of
  `_convert_geojson_to_parquet`;
- Content strictness: `RequestGeoBoundaries.check_content`.

### Test the change

```bash
poetry run ruff check . && poetry run pyright
poetry run geo_data_collector collect \
    --acquisition-config-file config/config-acquisition.yaml \
    --exceptions-handler-config-file config/config-exceptions-handler.yaml \
    --working-directory /tmp/test-gb --overwrite-working-directory \
    --offline-sources insee,laposte,adminexpress,geoboundaries \
    --offline-data-directory data
python -c "
import duckdb
con = duckdb.connect(); con.load_extension('spatial')
rows = con.execute(\"SELECT iso3, level, count(*) AS n, sum(CASE WHEN ST_IsValid(geometry) THEN 1 ELSE 0 END) AS valid FROM read_parquet('/tmp/test-gb/10_processing/cleaned/geoBoundaries-MAR-ADM2.parquet') GROUP BY ALL\").fetchall()
print(rows)
"
```

### Update the documentation

1. This card and the step 11 card if the download contract changes.
2. Docstrings (rendered in the
   [processings API](../../reference/processings.md) and
   [acquisition API](../../reference/acquisition.md)).
3. [Configuration reference](../../reference/configuration.md) if a new
   `geoboundaries.*` parameter appears.