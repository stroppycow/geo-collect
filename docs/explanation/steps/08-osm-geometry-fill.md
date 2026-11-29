# Step 08 — Fill the missing contours from OpenStreetMap

!!! abstract "Summary"
    Fills the contours that Admin Express COG does not cover (COM of
    Polynésie française, Nouvelle-Calédonie, Wallis-et-Futuna, the TAAF
    districts, Clipperton…) with the OpenStreetMap **boundary relations**,
    queried through the **Overpass API** — only for the currently valid rows
    left with a NULL geometry by step 07. Outputs five enriched GeoParquet
    files.

## 1. Methodological level

### Goal

Complete the geometry coverage: after step 07, some active COG entities have
no contour because the IGN product does not cover their territory
(Polynésie française 987, Nouvelle-Calédonie 988, Wallis-et-Futuna 986, the
TAAF 984 and its districts, Clipperton 989, the communes 97701/97801).
OpenStreetMap provides the missing boundaries.

### Why only the missing entities

Admin Express COG is the authoritative, legally aligned source: OSM is only
a **complement** for the territories the IGN does not cover. Querying only
the entities left with a NULL geometry (a) keeps the Admin Express contours
untouched and (b) minimises the load on the public Overpass instance: the
missing INSEE codes are grouped by 3-digit prefix into a handful of small
queries.

### How the entities are identified in OSM

The OSM boundary relations of the French overseas territories carry a
`ref:INSEE` tag with the COG INSEE code (3 digits for the COMs, 5 digits for
the TAAF districts and the communes) — verified for all the targeted
entities except the Île des Faisans (981), which has no boundary relation in
OSM at all and keeps a NULL geometry.

| COG entity | OSM source | Note |
|---|---|---|
| COM 984 (TAAF), districts 98411–98415 | relations `ref:INSEE` 984/984xx | district codes match the COG codes |
| COM 986, 987, 988, 989 | relations `ref:INSEE` 986/987/988/989 | |
| Communes 987xx (48), 988xx (33) | commune relations `ref:INSEE` | |
| Communes 97701, 97801 | commune relations `ref:INSEE` | the island itself |
| COM 981 (Île des Faisans) | — | no OSM boundary relation; stays NULL |

The data comes from OpenStreetMap under the **ODbL** licence: the
attribution "© OpenStreetMap contributors" applies to the geometries filled
by this step.

### Position in the process

```mermaid
flowchart LR
    E07["07 · Admin Express<br/>geometry merge"] --> E08["08 · OSM fill<br/>(this step)"] --> OUT[(Enriched pipeline<br/>outputs)]
```

## 2. Functional level

### Implementation

- Entry function: [`merge_osm_geometry`](../../reference/processings.md)
  (`src/rnipp_geo_data_collector/processings/osm_geometry_merge.py`)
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
| Member roles | Only `outer`/`inner`/empty way members form the contour; other roles (`admin_centre`…) are ignored | `assemble_relation_geometry` |
| Ring assembly | Ways are chained end-to-end (reversed as needed); chains that cannot be closed are dropped with a warning; inner rings attach to the smallest containing outer ring | `_chain_way_segments`, `_rings_to_wkt` |
| Row update | `COALESCE(osm.geometry, cog.geometry)` on a LEFT JOIN restricted to `end_date IS NULL` — matched rows only, all COG rows preserved | export query |
| Resilience | A failing Overpass query (e.g. 502 saturation) only affects its own prefix: logged, skipped, entities keep NULL | `merge_osm_geometry` |
| Offline | `overpass` is a known offline source: raw JSON responses are read from `<dir>/overpass/` or the step cache `<output>/08_processing/raw/` | `merge_osm_geometry` |
| Registry | The five `insee_*` entries are replaced by the 08 outputs | `current_stored_data.replace_data` |

### Inputs / Outputs / Dependencies

| | Detail |
|---|---|
| **Inputs** | Step-07 registry entries (`insee_*`, GeoParquet), `AcquisitionConfig.overpass` |
| **Outputs** | `<work>/08_processing/{departements,collectivites_outremer,districts,arrondissements_municipaux,communes}.parquet`, raw responses in `<work>/08_processing/raw/` |
| **Dependencies** | DuckDB + spatial extension, `requests`, Overpass API (or cached raw responses) |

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
    M->>D: osm_geometries(code, geometry) + validity check
    loop each entity table
        M->>D: LEFT JOIN ON end_date IS NULL, COALESCE geometry
        M->>F: COPY TO 08_processing/<entity>.parquet
        M->>F: replace insee_* registry entry
    end
```

## 3. Technical level

### Change the behaviour

- Add a fallback source or change the identification (e.g. match by
  `ISO3166-*` tags instead of `ref:INSEE`): adapt `build_overpass_query` and
  `_select_relation_for_code`.
- Change the tolerance to invalid rings (currently dropped with a warning):
  see `assemble_relation_geometry`.
- The Île des Faisans (981) has no OSM boundary relation: to give it a
  geometry, add a dedicated exception-style source (manual WKT) rather than
  loosening the `ref:INSEE` matching.

### Test the change

```bash
poetry run ruff check . && poetry run pyright
# Full run, COG sources offline, Overpass online:
poetry run geo_data_collector \
    --acquisition-config-file config/config-acquisition.yaml \
    --exceptions-handler-config-file config/config-exceptions-handler.yaml \
    --working-directory /tmp/test-osm --overwrite-working-directory \
    --offline-sources insee,laposte,adminexpress --offline-data-directory data
# Then check the coverage and the geometry validity:
python -c "
import duckdb
con = duckdb.connect(); con.load_extension('spatial')
for entity in ['departements', 'collectivites_outremer', 'districts', 'arrondissements_municipaux', 'communes']:
    r = con.execute(f\"SELECT count(*) FILTER (WHERE end_date IS NULL), count(geometry) FILTER (WHERE end_date IS NULL), count(*) FILTER (WHERE NOT ST_IsValid(geometry)) FROM '/tmp/test-osm/08_processing/{entity}.parquet'\").fetchone()
    print(entity, 'active:', r[0], 'with geometry:', r[1], 'invalid:', r[2])
"
```

### Update the documentation

1. OSM source table and business rules of this card.
2. Docstring of `merge_osm_geometry` (rendered in the
   [processings API](../../reference/processings.md)).
3. [Configuration reference](../../reference/configuration.md) — section
   `overpass`.
