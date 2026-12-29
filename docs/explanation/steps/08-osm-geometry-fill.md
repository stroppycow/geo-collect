# Step 08 — Fill the missing contours from OpenStreetMap

!!! abstract "Summary"
    Fills the contours that Admin Express COG does not cover (COM of
    Polynésie française, Nouvelle-Calédonie, Wallis-et-Futuna, the TAAF
    districts, the Wallis-et-Futuna territorial constituencies, Clipperton…)
    with the OpenStreetMap **boundary relations**,
    queried through the **Overpass API** — only for the currently valid rows
    left with a NULL geometry by step 07. Codes without a `ref:INSEE` tag in
    OSM get a second chance through a **name fallback pass**; the entities
    OSM does not map as administrative boundaries at all (the Île des
    Faisans) are paired through a **curated element mapping**. The rows
    filled by this step also carry the OSM element reference (`osm_id`,
    e.g. `relation/123456`) they come from. The step
    always writes a **geometry coverage report** (`geometry_coverage.csv`).
    Acquisition follows a **frugal policy** (paced requests, bounded retries
    — the public instance banned request bursts on 2026-12-28) with a
    **circuit breaker** on endpoint failures and an automatic **QLever
    fallback**. Outputs six enriched GeoParquet files.

## 1. Methodological level

### Goal

Complete the geometry coverage: after step 07, some active COG entities have
no contour because the IGN product does not cover their territory
(Polynésie française 987, Nouvelle-Calédonie 988, Wallis-et-Futuna 986, the
TAAF 984 and its districts, the Wallis-et-Futuna territorial constituencies
98611–98613, Clipperton 989, the communes 97701/97801).
OpenStreetMap provides the missing boundaries.

### Why only the missing entities

Admin Express COG is the authoritative, legally aligned source: OSM is only
a **complement** for the territories the IGN does not cover. Querying only
the entities left with a NULL geometry (a) keeps the Admin Express contours
untouched and (b) minimises the load on the public Overpass instance: the
missing INSEE codes are grouped by 3-digit prefix into a handful of small
queries.

### Frugal acquisition, circuit breaker and QLever fallback

The main public Overpass instance banned the collector's IP on 2026-12-28
after burst requests. Every Overpass query therefore follows a **frugal
policy** (`processings/frugal_http.py`):

- **Pacing**: at least `min_request_interval_seconds` (default 1 s) between
  two *real* network requests to the endpoint — cached responses are not
  paced.
- **Bounded retries**: HTTP 429 waits `max(rate_limit_wait_seconds,
  Retry-After)` (default 30 s) and is retried **once**; a second consecutive
  429 is an endpoint-level failure. Retryable 5xx (500/502/503/504) are
  retried up to `max_retries` times (default 2) with exponential backoff.
  Connection errors, client timeouts and HTTP 408 **fail fast** (retrying a
  dead endpoint only doubles the wait); HTTP 400 is a request-level failure,
  negatively cached like any other acquisition error.

Two failure classes drive the resilience of the candidate acquisitions
(steps 08 and 09 place seeds):

- **Request-level failures** (e.g. HTTP 400) are negatively cached: the
  error manifest suppresses the same request for `error_retry_after_seconds`
  (default 24 h) instead of re-querying it on every run.
- **Endpoint-level failures** (Overpass unavailable) are never negatively
  cached — the health of the endpoint says nothing about the request. The
  acquisition may then fall back to **QLever**
  (`processings/qlever_fallback.py`, `qlever` configuration section, enabled
  by default): the SPARQL equivalent of the request is sent to the public
  osm2rdf endpoint and the results are converted to the Overpass-style
  payloads the pipeline consumes (the raw SPARQL document is cached under
  the QLever endpoint identity). The switch happens on endpoint failures
  only: an empty Overpass response or a request-level error never triggers
  it. Once the fallback takes over, the run stays out of the Overpass
  endpoint for the remaining requests (the Overpass cache is still consulted
  first) — and when neither source is available the **circuit breaker**
  stops the batch: the untried requests are reported without any manifest
  (so the next run queries them afresh) and the pipeline continues.

`--qlever-cache-first` inverts the read order for the OSM acquisitions
(steps 08 and 09): each request consults the Overpass caches first (the
supplied offline cache, then the step cache), then the **cached QLever
responses** — the `cache` command exports them under `<dir>/qlever/` (older
caches keep them under `<dir>/overpass/`), and they live in the step cache
under their QLever endpoint identity — and finally follows the usual
pipeline (Overpass online, QLever fallback on endpoint failure). A cached QLever response served
this way is a chosen read source, not a fallback: it does **not** mark the
run as degraded. Requires `qlever.enabled: true`.

Fidelity caveats of the public QLever instance (verified 2026-12-29): the
planet dump is weekly (up to ~2 weeks of staleness), only the tags the
acquisition logic reads are fetched, and relation geometries are
pre-assembled WKT flagged by `osm2rdf:hasCompleteGeometry` — relations
without the flag stay in the review queue instead of being exported. The
legacy `merge_osm_geometry` entry point keeps the frugal policy but has no
fallback: a failing query is logged and its prefix skipped.

### How the entities are identified in OSM

The OSM boundary relations of the French overseas territories carry a
`ref:INSEE` tag with the COG INSEE code (3 digits for the COMs, 5 digits for
the TAAF districts and the communes) — verified for all the targeted
entities except the Île des Faisans (981), which OSM does not map as an
administrative boundary at all (see the curated element mapping below).

| COG entity | OSM source | Note |
|---|---|---|
| COM 984 (TAAF), districts 98411–98415 | relations `ref:INSEE` 984/984xx | district codes match the COG codes |
| Circonscriptions 98611–98613 (Alo, Sigave, Uvea) | name fallback pass | no known OSM `admin_level` convention: no preference hint |
| COM 986, 987, 988, 989 | relations `ref:INSEE` 986/987/988/989 | |
| Communes 987xx (48), 988xx (33) | commune relations `ref:INSEE` | |
| Communes 97701, 97801 | commune relations `ref:INSEE` | the island itself |
| COM 981 (Île des Faisans) | curated `element_overrides`: `way/177945817` | condominium islet mapped `place=islet`, not an administrative boundary |

**Name fallback pass.** The codes for which the `ref:INSEE` pass found no
relation get a second chance: one light Overpass query per entity type
selects the administrative boundary relations whose `name` tag matches one
of the spellings of the COG labels still missing — the label itself, its
lowercase and uppercase forms, and its normalized form (accents stripped,
punctuation turned into spaces). The Overpass regex engine rejects the
`(?i)` inline flag, so these variants are enumerated client-side. Each
label is then matched against the returned candidates with a fuzzy
similarity (`rapidfuzz.fuzz.ratio` on normalized names); a candidate is
accepted above the `name_match_threshold` (0-100 scale, default 85),
preferring the `admin_level` expected for the entity type (départements 6,
COMs 4, districts and communes 8, arrondissements municipaux 9, no
preference for the circonscriptions) so that,
e.g., the commune "Saint-Barthélemy" is not filled with the COM relation of
the same name. Every decision (match or rejection) is logged for
auditability. The fallback is anchored on the exact spellings: a relation
whose name differs from the COG label beyond case or accents is not
returned by Overpass and does not fill the geometry.

**Curated element matches.** A few entities are not mapped in OSM as
administrative boundaries at all — the Île des Faisans (981), a Franco-
Spanish condominium islet on the Bidassoa, is mapped as `place=islet`
(`way/177945817`, primary name in Basque: `name=Konpantzia`,
`name:fr=Île des Faisans`). No name- or reference-based query over boundary
relations can find such an element, and relaxing the queries to accept
`place=*` elements would risk false positives on homonymous places. The
pairing is therefore **curated**: `OverpassSupplierConfig.element_overrides`
maps the INSEE code to an explicit OSM element (`way/<id>` or
`relation/<id>`; a malformed reference fails the run loudly). Only the
pairing is curated — the geometry is still fetched from OSM at run time
(`way(177945817); out body; >; out skel qt;`), assembled like the other
passes (a closed way forms a single outer ring), cached and served offline
exactly like the automatic responses, and logged with the element's tags
for auditability. An override whose code is not among the entities missing
a contour is ignored with a warning.

The data comes from OpenStreetMap under the **ODbL** licence: the
attribution "© OpenStreetMap contributors" applies to the geometries filled
by this step.

### Provenance columns and coverage report

Whatever the outcome of the three passes, the step maintains a
`geometry_source` VARCHAR column on every exported row — `osm` when this
step filled the geometry, `adminexpress` when it comes from step 07, NULL
when there is no contour (NULL together with the geometry) — and an
`osm_id` VARCHAR column carrying the OSM element reference
(`relation/<id>` or `way/<id>`, the same convention as
`element_overrides`) of the contour this step filled. The id is read from
the same Overpass responses that carry the geometry — never fetched
additionally — so it is NULL on every other row (Admin Express geometries,
historical versions, entities still without a contour):
`osm_id IS NOT NULL ⇔ geometry_source = 'osm'`.

The step also writes `08_processing/geometry_coverage.csv` **derived from
the `geometry_source` column**: one row
per **currently valid** entity (`end_date IS NULL`) of the six tables, with
the source of its contour — `adminexpress` (step 07), `osm` (filled by this
step) or `none` (NULL column value, still without contour). A per-entity
summary is logged and the entities still without geometry are listed as a
warning. A missing contour never fails the run: the report is the instrument
that tracks the coverage over time.

### Position in the process

```mermaid
flowchart LR
    E07["07 · Admin Express<br/>geometry merge"] --> E08["08 · OSM fill<br/>(this step)"] --> OUT[(Enriched pipeline<br/>outputs)]
```

## 2. Functional level

### Implementation

- Entry function: [`merge_osm_geometry`](../../reference/processings.md)
  (`src/rnipp_geo_data_collector/processings/osm_geometry_merge.py`)
- Pipeline entry point (candidate acquisition of steps 08/09):
  `acquire_osm_candidates` (`processings/osm_candidates.py`) — same Overpass
  client and frugal policy, plus the circuit breaker and the QLever
  fallback; resolution is deferred to step 16.
- Frugal HTTP policy: `processings/frugal_http.py` (`post_with_policy`,
  `wait_for_request_slot`, `RemoteEndpointError` / `RemoteRequestError`).
- QLever fallback: `processings/qlever_fallback.py` (SPARQL builders,
  converters, `run_qlever_query`), config `QleverSupplierConfig` (section
  `qlever`).
- Overpass connection parameters: `OverpassSupplierConfig`
  (`acquisition/suppliers/overpass/config.py`), section `overpass` of the
  acquisition config (endpoint, timeouts, retries, `query_timeout` =
  Overpass `[timeout:…]`).
- Geometry assembly is done **client-side** (pure Python, no shapely): the
  Overpass responses use the light skeleton output (`out body; >; out skel
  qt;`), the member ways are chained into rings, inner rings are attached to
  the smallest containing outer ring, and the result is written as WKT into
  DuckDB (`ST_GeomFromText`).

### Business rules

| Rule | Wording | Source |
|---|---|---|
| Targets | Only the rows with `end_date IS NULL AND geometry IS NULL` in the step-07 outputs | `get_missing_active_codes` |
| Query grouping | One Overpass query per 3-digit prefix of missing codes, relations selected by exact `ref:INSEE` | `build_overpass_query` |
| Name fallback | Codes still missing after the `ref:INSEE` pass: one query per entity type by exact name variants (case/accent spellings enumerated client-side), candidate accepted above `name_match_threshold`, expected `admin_level` preferred | `build_overpass_name_query`, `_select_relation_by_name` |
| Curated elements | `element_overrides` maps an INSEE code to an explicit OSM element (`way/<id>`/`relation/<id>`), fetched by id; malformed reference fails the run; ignored with a warning when the code is not missing a contour | `parse_element_ref`, `assemble_element_geometry` |
| Member roles | Only `outer`/`inner`/empty way members form the contour; other roles (`admin_centre`…) are ignored | `assemble_relation_geometry` |
| Ring assembly | Ways are chained end-to-end (reversed as needed); chains that cannot be closed are dropped with a warning; inner rings attach to the smallest containing outer ring | `_chain_way_segments`, `_rings_to_wkt` |
| Row update | `COALESCE(osm.geometry, cog.geometry)` on a LEFT JOIN restricted to `end_date IS NULL` — matched rows only, all COG rows preserved; `geometry_source` is set to `osm` and `osm_id` records the OSM element reference (`relation/<id>`/`way/<id>`) on the filled rows (NULL elsewhere; the step-07 values are kept otherwise) | export query |
| Resilience | A failing Overpass query (after the bounded 5xx retries, e.g. persistent 502 saturation) only affects its own prefix: logged, skipped, entities keep NULL | `merge_osm_geometry` |
| Frugal policy | Requests paced (`min_request_interval_seconds`, cached responses excluded), HTTP 429 waits `max(rate_limit_wait_seconds, Retry-After)` then retries once, 5xx retried at most `max_retries` times with backoff, connection errors/timeouts/408 fail fast | `post_with_policy`, `run_overpass_query` |
| Negative caching | A failed Overpass acquisition writes an error manifest stamped with `attempted_at`; while it is younger than `error_retry_after_seconds` (default 24 h, 0 disables) the same request is reused instead of re-queried on the next run, and `--overpass-retry-failed` forces a retry. The error never becomes a geometry; strict offline mode is unaffected. Only request-level failures are negatively cached | `cached_error_is_fresh`, `_load_or_fetch_response` |
| Circuit breaker | An endpoint-level failure (Overpass unavailable and fallback unavailable/failing) stops the batch: untried requests get no manifest and are retried on the next run; the run continues with placeholders/reports | `acquire_osm_candidates`, `_acquire_place_candidates` |
| QLever fallback | On Overpass endpoint failures only, the SPARQL equivalent (ref:INSEE, name, element id, place seeds) is sent to the QLever osm2rdf endpoint and converted to Overpass-style payloads; weekly dump (~2 weeks stale), relations without `osm2rdf:hasCompleteGeometry` stay in review; `qlever.enabled: false` disables it | `run_qlever_query`, `convert_qlever_response` |
| Offline | `overpass` is a known offline source: raw JSON responses are read from the offline directory (`<dir>/overpass/`, or `<dir>/08_processing/raw/` when it holds a previous working directory) or the step cache `<output>/08_processing/raw/`; `--overpass-cache-first` relaxes this source only — missing responses are then queried online instead of being skipped; `--qlever-cache-first` additionally consults the cached QLever responses (`<dir>/qlever/` — older caches keep them under `<dir>/overpass/` — then the step cache, QLever endpoint identity) after the Overpass caches and before the network | `merge_osm_geometry`, `main.py`, `_load_cached_qlever_response` |
| Coverage report | Every active entity gets its contour source recorded (`adminexpress`/`osm`/`none`) in `geometry_coverage.csv`, read from the `geometry_source` column of the exported files; never fails the run | `write_geometry_coverage_report` |
| Registry | The six `insee_*` entries are replaced by the 08 outputs | `current_stored_data.replace_data` |

### Inputs / Outputs / Dependencies

| | Detail |
|---|---|
| **Inputs** | Step-07 registry entries (`insee_*`, GeoParquet), `AcquisitionConfig.overpass` |
| **Outputs** | `<work>/08_processing/{departements,collectivites_outremer,districts,circonscriptions,arrondissements_municipaux,communes}.parquet`, `<work>/08_processing/geometry_coverage.csv`, raw responses in `<work>/08_processing/raw/` |
| **Dependencies** | DuckDB + spatial extension, `requests`, `rapidfuzz`, Overpass API (or cached raw responses) |

### Detailed behaviour

```mermaid
sequenceDiagram
    participant M as merge_osm_geometry
    participant O as Overpass API
    participant D as DuckDB
    participant F as File system
    M->>D: find active rows with NULL geometry (5 tables)
    loop each 3-digit prefix of missing codes
        M->>O: POST relation["ref:INSEE"~"^(codes)$"]; out body; >; out skel qt;
        O-->>M: relations + member ways/nodes (JSON)
        M->>F: cache the raw response (raw/)
        M->>M: assemble rings client-side, one WKT per code
    end
    opt codes still missing after the ref:INSEE pass
        M->>O: POST relation["boundary"="administrative"]["name"~"^(label variants)$"]; out body; >; out skel qt;
        O-->>M: candidate relations (JSON)
        M->>F: cache the raw response (raw/)
        M->>M: fuzzy match per label (threshold + admin_level), assemble WKT
    end
    opt element_overrides configured (curated pairing)
        M->>O: POST way(<id>); out body; >; out skel qt;
        O-->>M: element + members (JSON)
        M->>F: cache the raw response (raw/)
        M->>M: assemble WKT (closed way = single outer ring)
    end
    M->>D: osm_geometries(code, geometry, osm_id) + validity check
    loop each entity table
        M->>D: LEFT JOIN ON end_date IS NULL, COALESCE geometry, geometry_source, osm_id
        M->>F: COPY TO 08_processing/<entity>.parquet
        M->>F: replace insee_* registry entry
    end
    M->>F: write geometry_coverage.csv (read from geometry_source, per active entity) + log summary
```

## 3. Technical level

### Change the behaviour

- Change the name fallback acceptance: the similarity threshold is the
  `name_match_threshold` option of the `overpass` configuration section
  (0-100, rapidfuzz scale); the expected `admin_level` per entity type is the
  `EXPECTED_ADMIN_LEVEL_BY_ENTITY` constant.
- Add another fallback source or change the identification (e.g. match by
  `ISO3166-*` tags, or unanchor the name query): adapt
  `build_overpass_query` / `build_overpass_name_query` and
  `_select_relation_for_code` / `_select_relation_by_name`.
- Change the tolerance to invalid rings (currently dropped with a warning):
  see `assemble_relation_geometry`.
- Pair another entity that OSM does not map as an administrative boundary:
  add its INSEE code to `element_overrides` (section `overpass` of the
  acquisition config) with the explicit OSM element
  (`way/<id>` or `relation/<id>`). Only the pairing is curated; the
  geometry keeps coming from OSM. A malformed reference fails the run
  (`parse_element_ref`); an override for a code that is not missing a
  contour is ignored with a warning.
- Disable or retune the QLever fallback: the `qlever` configuration section
  (`enabled`, `endpoint_url`, timeouts, pacing, `rate_limit_wait_seconds`).
  To change what the fallback fetches or how its results are converted,
  adapt the SPARQL builders and converters of
  `processings/qlever_fallback.py`.
- Change the frugal policy (pacing, 429 wait, bounded 5xx retries): the
  `overpass` configuration section; the policy itself lives in
  `processings/frugal_http.py` and is shared with the QLever fallback.

### Test the change

```bash
poetry run ruff check . && poetry run pyright
# Full run, COG sources offline, Overpass online:
poetry run geo_data_collector collect \
    --acquisition-config-file config/config-acquisition.yaml \
    --exceptions-handler-config-file config/config-exceptions-handler.yaml \
    --working-directory /tmp/test-osm --overwrite-working-directory \
    --offline-sources insee,laposte,adminexpress --offline-data-directory data
# Then check the coverage and the geometry validity:
python -c "
import duckdb
con = duckdb.connect(); con.load_extension('spatial')
for entity in ['departements', 'collectivites_outremer', 'districts', 'circonscriptions', 'arrondissements_municipaux', 'communes']:
    r = con.execute(f\"SELECT count(*) FILTER (WHERE end_date IS NULL), count(geometry) FILTER (WHERE end_date IS NULL), count(*) FILTER (WHERE NOT ST_IsValid(geometry)) FROM '/tmp/test-osm/08_processing/{entity}.parquet'\").fetchone()
    print(entity, 'active:', r[0], 'with geometry:', r[1], 'invalid:', r[2])
"
# And the coverage report (entities still without contour):
awk -F, '$5 == \"none\"' /tmp/test-osm/08_processing/geometry_coverage.csv
```

### Update the documentation

1. OSM source table and business rules of this card.
2. Docstring of `merge_osm_geometry` (rendered in the
   [processings API](../../reference/processings.md)).
3. [Configuration reference](../../reference/configuration.md) — section
   `overpass`.
