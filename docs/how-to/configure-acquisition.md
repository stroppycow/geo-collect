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
overpass:
  endpoint_url: "https://overpass-api.de/api/interpreter"
  user_agent: "rnipp-geo-data-collector/0.1"
  max_retries: 2           # HTTP 5xx retries only (bounded, with backoff)
  connect_timeout: 20
  read_timeout: 600
  query_timeout: 300       # Overpass [timeout:…] query budget
  min_request_interval_seconds: 1.0   # pacing between real requests
  rate_limit_wait_seconds: 30.0       # HTTP 429: wait then one single retry
  error_retry_after_seconds: 86400    # negative caching of failed requests
  name_match_threshold: 85
qlever:
  enabled: true            # fallback when the Overpass endpoint is down
  endpoint_url: "https://qlever.dev/api/osm-planet"
  user_agent: "rnipp-geo-data-collector/0.1"
  connect_timeout: 20
  read_timeout: 120
  min_request_interval_seconds: 1.0
  rate_limit_wait_seconds: 60.0       # the server budget is 30 s per 60 s
  max_retries: 1
  backoff_factor: 2.0
```

## Parameters and their influence on results

| Parameter | Effect when increased | Effect when decreased |
|---|---|---|
| `max_retries` | Tolerates long network outages, but delays failure when the endpoint is down | Fails faster, may give up on a transient incident |
| `connect_timeout` / `read_timeout` | Tolerates slow endpoints | Errors earlier on a failing source |
| `endpoint_url` / `catalog_url` | — | Targets a mirror or another product catalog (IGN) |
| `adminexpress.zone` / `adminexpress.format` | — | Restricts the Admin Express edition resolved from the catalog (e.g. `FXX`/`GPKG` for a smaller, projected archive) |
| `geoboundaries.countries` | — | Adds/limits the downloaded boundaries: one entry per country (`iso3`) with its `levels` (step 10) |
| `overpass.min_request_interval_seconds` | Gentler on the public instance (the collector was IP-banned for request bursts on 2026-12-28) | Faster acquisition; 0 disables the pacing |
| `overpass.rate_limit_wait_seconds` | Waits longer after an HTTP 429 before the one single retry | Retries sooner; the server's `Retry-After` header always wins when larger |
| `overpass.error_retry_after_seconds` | Failed requests are not re-queried for longer (negative caching) | Re-queries failures on every run; 0 disables |
| `qlever.enabled` | `false` disables the fallback: an Overpass endpoint failure stops the batch (circuit breaker) without a negative cache, and `--qlever-cache-first` is rejected at startup | `true` (default) switches to the QLever SPARQL endpoint on Overpass endpoint failures only, and allows `--qlever-cache-first` to read the cached QLever responses after the Overpass caches |

## Configuration source precedence

Parameters are resolved in this order (last wins):

1. Code defaults (`InseeSupplierConfig`, `LaPosteSupplierConfig`,
   `AdminExpressSupplierConfig`, `GeoBoundariesSupplierConfig`,
   `OverpassSupplierConfig`, `QleverSupplierConfig`)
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
