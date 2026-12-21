# Configure acquisition

Goal: choose your data sources and their connection parameters.

## The acquisition configuration file

The `--acquisition-config-file` option points to a YAML file (by default, the
values built into the code are used). Format:

```yaml title="config/config-acquisition.yaml"
insee:
  endpoint_url: "https://rdf.insee.fr/sparql"   # COG SPARQL endpoint
  backoff_factor: 0.5   # wait multiplier between two attempts
  max_retries: 5        # attempts before failure
  connect_timeout: 20   # connection timeout (s)
  read_timeout: 25      # read timeout (s)
laposte:
  endpoint_url: "https://data.laposte.fr/data-fair/api/v1/datasets/laposte-hexasmal/raw"
  backoff_factor: 0.5
  max_retries: 5
  connect_timeout: 20
  read_timeout: 25
adminexpress:
  catalog_url: "https://data.geopf.fr/telechargement/resource/ADMIN-EXPRESS-COG"
  zone: "FRA"              # France entière, DROM included
  format: "GeoParquet"     # the latest edition matching zone/format is resolved at run time
  backoff_factor: 0.5
  max_retries: 5
  connect_timeout: 20
  read_timeout: 600        # the commune layer is ~450 MB
geoboundaries:
  api_url: "https://www.geoboundaries.org/api/current/gbOpen"
  countries:               # one entry per country: add one to download more
    - iso3: "MAR"          #   boundaries (step 10 — shared download step)
      levels: ["ADM0", "ADM2"]   # administrative levels to fetch
  backoff_factor: 1.0
  max_retries: 5
  connect_timeout: 20
  read_timeout: 120
```

## Parameters and their influence on results

| Parameter | Effect when increased | Effect when decreased |
|---|---|---|
| `max_retries` | Tolerates long network outages, but delays failure when the endpoint is down | Fails faster, may give up on a transient incident |
| `connect_timeout` / `read_timeout` | Tolerates slow endpoints | Errors earlier on a failing source |
| `endpoint_url` / `catalog_url` | — | Targets a mirror or another product catalog (IGN) |
| `adminexpress.zone` / `adminexpress.format` | — | Restricts the Admin Express edition resolved from the catalog (e.g. `FXX`/`GPKG` for a smaller, projected archive) |
| `geoboundaries.countries` | — | Adds/limits the downloaded boundaries: one entry per country (`iso3`) with its `levels` (step 10) |

## Configuration source precedence

Parameters are resolved in this order (last wins):

1. Code defaults (`InseeSupplierConfig`, `LaPosteSupplierConfig`,
   `AdminExpressSupplierConfig`, `GeoBoundariesSupplierConfig`)
2. YAML file passed to `--acquisition-config-file`
3. Environment variables, prefix `GEOCOLLECT_` with `__` separator
   (e.g. `GEOCOLLECT_INSEE__MAX_RETRIES=3`)

For field details, see [Configuration](../reference/configuration.md).

## Check that the configuration is loaded

```bash
poetry run geo_data_collector collect --loglevel DEBUG ... 2>&1 | grep "Loading acquisition config"
```

The log shows the loaded file path; any YAML syntax or type error (e.g. a
non-integer `max_retries`) stops the run with an explicit message.
