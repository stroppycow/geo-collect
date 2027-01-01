# Step 15 — Approximate the foreign-territories contours

!!! abstract "Summary"
    Builds an **approximate but documented** contour for the rows of the COG
    ``pays`` and ``territoires`` registries — the foreign countries and
    territories referenced by the INSEE nomenclature (508 rows,
    1943-01-01 → present): 404 of them carry a geometry source in the
    curated spec (339 ``pays`` + 65 ``territoires``), the 104 ``none`` rows
    (no reliable source found) stay without geometry. Data-driven from the
    curated spec `config/external/foreign_territories/entites.csv` (one row
    per registry row: identity, family, territory, builder and builder
    parameters, source, confidence, review flag, notes) with **five
    builders**: the geoBoundaries ADM0 copies (211 rows), the frozen
    CShapes 2.1 historical spans (175 rows), the
    frozen OpenHistoricalMap relations (16), the frozen OpenStreetMap
    relation (1 — honesty over unifying: an OSM relation is not an OHM
    one) and the chain-curated OSM contour of the Île des Faisans (1).
    Every entity carries its `geometry_source`, its confidence and its
    `needs_review` flag; the assignments were arbitrated through the
    dedicated review IHM (port 5004, sidecar
    `foreign_territories_review.json` — 21 decisions recorded, 3 rejected,
    final block unvalidated: the annotation is **in progress**, and its
    reversibility rests on the git commits of the sidecar). The `validee`
    decisions are read back and carried in the `validated` column, so step 16
    does not ask for them again. The output is
    registered as the `foreign_territories_1943_current` partition — a
    **standalone deliverable**: the ``pays`` / ``territoires`` registries
    are identity CSVs without a geometry column, so step 16 (the merge)
    never consumes it. It **never fails the run**: an entity failure skips
    that entity (logged, listed in the coverage CSV and the rapport) and
    the others are still written.

## 1. Methodological level

### Goal

The COG ``pays`` and ``territoires`` registries list the foreign countries
and territories the INSEE nomenclature references (343 + 165 rows) — but
they are **identity CSVs**: no geometry column, no contour anywhere in the
chain. Steps 07–09 deduce the contours of the French entities and add-on
partitions 11–14 approximate the former French overseas territories; this
step extends the same documented-approximation methodology to the foreign
rows, so the 1943→present foreign territories are mappable alongside them
— an approximation is **documented, never invented**.

### Why this step

Four design decisions, specific to this step:

1. **A standalone deliverable, not a backfill.** The ``pays`` /
   ``territoires`` registries are `GeoCSVFileMetadata` identity tables —
   there is no geometry column to fill, so unlike the Morocco / Tunisia /
   Algeria / former-colonies partitions, this one is never consumed by the
   merge. The partition and its registry key are final outputs in their
   own right, and the merge step keeps its behaviour unchanged — only its
   number moves (15 → 16, per the « merge always last, pushed one rank per
   new partition » rule).
2. **A curated spec as the single machine source** (the add-on contract,
   as in steps 11–14): `entites.csv` carries 508 rows × 15 columns —
   identity (INSEE code, label, period), classification (family,
   territory), the builder and its parameters, and the provenance
   (source, confidence, review flag, approximation notes). The module is a
   data-driven dispatch over that spec: adding an entity is a spec row
   (+ an asset when the construction needs one), no code change.
3. **Honesty over unifying.** OpenHistoricalMap relations (16 rows,
   ``geometry_source`` ``openhistoricalmap``) and OpenStreetMap relations
   (1 row, ``geometry_source`` ``osm``) stay distinct in the provenance —
   an OSM relation is not an OHM one. Water-inclusive island geometries
   (Macao 115.3 km² ×2, Hong Kong 2 895.4 /
   2 755.5 km²) are kept as frozen, with a documented
   note and `needs_review` rather than silently clipped or replaced.
4. **Assignment rules are documented, never invented.** The CShapes spans
   were assigned by **maximal temporal intersection** (the COG period
   `[start_date, end_date[` is end-exclusive, the CShapes
   `[gwsdate, gwedate]` is end-inclusive); the OHM/OSM relations by
   **maximal overlap** (an open-ended COG row prefers an open OHM
   relation; ties broken towards the open relation). The frozen assets
   carry the provenance of every choice (`overlap_jours`, relation ids,
   `is_union`).

### The five builders

| Builder | Rows | Method | Source |
|---|---:|---|---|
| `geoboundaries_adm0` | 211 | The current geoBoundaries ADM0 boundary as-is (the border is unchanged for the current countries). With `parametres.emprises` (a list of `[west, south, east, north]` boxes, and optionally `aire_min_km2`), only the whole parts of the country inside the boxes are kept — see the outlying parts below | geoBoundaries (ODbL) |
| `cshapes_span` | 175 | The CShapes 2.1 historical span of the entity (frozen asset `cshapes_spans.geojson`, several registry rows reuse the same span), assigned by maximal temporal intersection; a self-touching span is repaired (`ST_MakeValid`, same area) | CShapes 2.1 (CC BY-NC-SA 4.0) |
| `ohm_relation` | 16 | The OpenHistoricalMap relation geometry (frozen asset `ohm_relations.geojson`, full resolution; the Borneo 1946 union is pre-computed at freeze time), assigned by maximal overlap | OpenHistoricalMap (ODbL) |
| `osm_relation` | 1 | The OpenStreetMap relation geometry (same asset, `geometry_source` `osm`): the HK SAR (913110 — four OHM relations failed assembly, a 707-point unclosable chain) | OpenStreetMap (ODbL) |
| `curated` | 1 | The OSM contour validated in the chain: the Île des Faisans (99162) reuses the geometry of the chain row 981 (`collectivites_outremer`, source `osm`) — the litigious France/Spain point on the Bidassoa | OpenStreetMap via the chain (ODbL) |
| `none` | 104 | No reliable contour source found — the row stays without geometry (colonial groupings without a single entity, Antarctic claims, the Korean peninsula 1945, the Tangier zone, the Protectorate of South Arabia, …) | — |

### The arbitrated assignments (the 17 OHM/OSM rows)

The sidecar records the IHM arbitration of every OHM/OSM assignment; the
notable ones (the full provenance is in the frozen asset and the rapport):

| COG row | Entity | Relation | Arbitration |
|---|---|---|---|
| 99115 / 99116 | Bohemia / Moravia (protectorate) | OHM 2704750 | the Protectorate, split by the historical lands of OSM 20275184 (Bohemia, 32 289 km²) and 20275186 (Moravia-Silesia, 16 737 km²) |
| 99117 | Slovakia | OHM 2747847 | Slovak Republic 1943 |
| 99119 | Croatia | OHM 2747830 | the NDH (independent State of Croatia) |
| 99120 | Montenegro | OHM 2855621 | Italian/German protectorate regimes |
| 99129 | Vatican | OHM 2751259 | — |
| 99213 | Baluchistan | OHM 2922449 | British protectorate |
| 99218 | Manchukuo | OHM 2885965 | the user rejection note **is the source confirmation** (the OHM URL) — the spec keeps the relation |
| 99225 | British Borneo 1943 | OHM 2848289 (BMA) | user ruling: the borders are stable under the Japanese occupation |
| 99225 | British Borneo 1946 | **union** OHM 2848290 + 2848298 + 2848296 | `is_union` — the three post-war British Borneo territories, union pre-computed at freeze time (224 710 km²) |
| 99230 | Hong Kong colony 1943 | OHM 2694460 | — |
| 99230 | Hong Kong SAR 1997 | **OSM** 913110 | the four OHM relations failed assembly (707-point unclosable chain) → the OSM relation, `geometry_source` `osm` |
| 99232 | Macao 1975 / 1999 | OHM 2694462 / 2939288 | water-inclusive geometries, `needs_review` |
| 99308 | British Indian Ocean Territory | OHM 2831864 | clipped to land with the OSM coastline (53 km²) |
| 99335 | Mali Federation (June–August 1960) | OHM 2918540 | Mali and Senegal (1 450 260 km²) |
| 99445 | Sint Maarten | OHM 2874770 | clipped to land with the OSM coastline (34 km²) |

Three sidecar rejections, three different outcomes — the annotation loop
in miniature:

- **99506 Samoa** — rejection note = the OSM URL → the spec **was updated**;
  since 2027-01-01 it uses the land contour of the same country (WSM ADM0,
  2 835 km²), identical to the 1997 row, instead of OSM 1872673, which includes
  the territorial waters;
- **99218 Manchukuo** — rejection note = the OHM URL confirming the
  relation already in the spec → the spec **keeps** OHM 2885965;
- **99216 China (1943)** — rejection note explains that the COG China is
  the « République de Chine » (its perimeter includes Outer Mongolia,
  excludes Formosa, the HK and Macao colonies, Kouang-Tchéou-Wan and the
  extraterritorial concessions) — **no alternative source** → an annotation
  only, the spec keeps the CShapes span.

Three rows are **outlying parts** of a country, isolated from its ADM0 by
`emprises`: « Territoires portugais de l'océan Atlantique » (the Azores and
Madeira), « Territoires espagnols en Afrique du Nord » (Ceuta, Melilla and the
plazas) and « Turquie d'Europe » (eastern Thrace and Gökçeada). They were drawn
as the whole country until 2027-01-01 and stay `needs_review`.

Two rows lost a misleading contour and have none until a source is found:
Tangier (99325 — the OHM relation covers the 48 km² city, not the ~370 km² zone)
and the Protectorate of South Arabia (99263 — CShapes does not separate it from
the Federation).

### Parameters and influence

The step has no user-facing parameter — every lever is the curated spec,
the frozen assets or a code constant:

| Lever | Effect when it changes |
|---|---|
| A row of `entites.csv` | One registry row built (identity, builder, provenance) — adding an entity is a spec row (+ an asset when needed), no code change |
| The `builder` column | The construction method (the five above + `none`) — an unknown builder, a missing parameter, an invalid date or a duplicate `(insee_code, start_date)` raises at spec-read time (a global failure) |
| `parametres` (JSON) | The builder parameters: `cshapes_cle` (the frozen span key), `relation_ids` + `is_union` (the OHM/OSM relations, the union pre-computed at freeze time), `curated_ref` (the chain reference) |
| The frozen assets | `cshapes_spans.geojson` (125 spans) and `ohm_relations.geojson` (18 relations) — a missing asset skips the entities referencing it |
| The identity registries | The soft chain cross-check: a spec row whose `(insee_code, start_date)` is absent from the registry of its `famille` skips (spec-drift guard); a missing or unreadable registry **disables** the check (logged) — the step then runs on the spec alone |
| The sidecar | The annotation trace (`entites` + `final` blocks) — **not read by the step** (the spec is the contract); a rejection with a source is integrated into the spec, a rejection without one stays an annotation |

### Position in the process

```mermaid
flowchart LR
    E01["01 · COG download<br/>(pays + territoires identity)"] --> E15["15 · Foreign-territories<br/>geometries (this step)"]
    E10["10 · geoBoundaries download<br/>(207 ADM0 tables)"] --> E15
    E09["09 · Historical contours<br/>(chain 981 — curated builder)"] --> E15
    E15 --> P[(Partition pays_et_territoires_<br/>etrangers_1943_current — standalone)]
```

Step 15 runs after step 10 (the geoBoundaries ADM0 tables it needs) and
step 09 (the chain row 981 the `curated` builder reuses). It is a
standalone deliverable — step 16 (the merge) never consumes it, because
the identity registries carry no geometry column to backfill. Like the
other add-ons it never fails the run: `main.py` catches a global failure,
logs it, and the registry stays intact. The step numbering follows the
execution order — the merge is always the last step, pushed down a rank
whenever a new partition is inserted before it (this step took 15 and
pushed the merge to 16).

## 2. Functional level

### Implementation

- Entry function: [`foreign_territories_geometries`](../../reference/processings.md)
  (`src/rnipp_geo_data_collector/processings/foreign_territories_geometries.py`)
- Pure DuckDB spatial SQL (EPSG:4326 exchange, spheroid areas) over the
  registry boundary tables and the curated assets; the SQL helpers are
  local copies of the engine conventions; the assets are read with
  `read_json_auto` (it parses the GeoJSON `geometry` member as a GEOMETRY
  and flattens the properties — the OHM/OSM asset carries array columns
  like `relation_ids` that `st_read` would choke on); no new dependency.

### Business rules

| Rule | Wording | Source |
|---|---|---|
| Spec-driven dispatch | Every registry row is built by the builder named in its spec row; a malformed spec (unknown builder, missing parameter, invalid date, duplicate `(insee_code, start_date)`) raises at read time — a global failure | `_read_entities` / `_entity_from_row` |
| Defensive chain cross-check (soft) | When the `insee_pays` / `insee_territoire` identity registries are registered, the spec row's `(insee_code, start_date)` must exist in the registry of its `famille` — otherwise the entity skips (spec-drift guard); a missing or unreadable registry disables the check (logged) | `_check_chain_row` / `_load_chain_identity` |
| Never-fail per entity | A missing geoBoundaries table or curated asset, a span / relation not found, a missing chain geometry or any unexpected error skips the entity (`_EntitySkip` logged, listed in the coverage CSV and the rapport); the other entities are still written | the build loop |
| Zero written → no output | With no entity written there is no output and the registry stays intact | the entry point |
| Global failure raises | An unreadable or malformed spec raises — `main.py` logs it, the run continues, nothing is written, the registry stays intact | `_read_entities` |
| Documented approximations | The water-inclusive island geometries and the colonial-group supersets are kept with their note and `needs_review` — never silently clipped, replaced or invented | the spec notes + the rapport |
| Registry last, atomically | The `foreign_territories_1943_current` key is added last; any failure above leaves the registry intact | the entry point |

### Inputs / Outputs / Dependencies

| | Detail |
|---|---|
| **Inputs** | Step-10 entries `geoboundaries_<iso3>_adm0` (207 countries — optional, a missing one skips the entities that need it); step-01 entries `insee_pays` / `insee_territoire` (optional — the soft cross-check); step-09 entry `insee_collectivites_outremer` (optional — the `curated` builder); the curated spec + assets of `config/external/foreign_territories/` |
| **Outputs** | `<work>/15_processing/pays_et_territoires_etrangers_1943_current.parquet` (GeoParquet: `insee_code`, `label`, `start_date`, `end_date`, `famille`, `territoire`, `builder`, `geometry_source`, `confiance`, `needs_review`, `notes`, `geometry` — the identity and the full provenance of the written rows), `.geojson` (final visual re-read), `foreign_territories_coverage.csv` (one row per spec row: status, reason, area), `rapport.md` (method, sources and licences, per-family tables, skips); `apercu.png` skipped (matplotlib absent — known behaviour) |
| **Dependencies** | DuckDB + spatial extension, `InfoCurrentStoredData`, `GeoParquetFileMetadata` / `GeoCSVFileMetadata` |

### Detailed behaviour

```mermaid
flowchart TD
    A[read the spec entites.csv<br/>validate every row] --> B[soft inputs loading:<br/>identity registries, curated assets,<br/>ADM0 tables, chain 981 — never-fail]
    B --> C[per-entity build loop:<br/>cross-check + the five builders,<br/>never-fail per entity]
    C --> D{any entity written?}
    D -- no --> E[no output,<br/>registry intact]
    D -- yes --> F[write parquet + geojson<br/>+ coverage CSV + rapport.md]
    F --> G[register foreign_territories_1943_current<br/>last and atomically]
```

## 3. Technical level

### Change the behaviour

- Add or correct an entity: edit `config/external/foreign_territories/entites.csv`
  (+ a frozen asset when the construction needs one); the spec is the
  single machine source — no code change for a new entity built by an
  existing builder.
- Add a builder: a new branch of `_build_entity_geometry` + its name in
  `BUILDERS` (+ its method line in `BUILDER_METHODS` for the rapport).
- Integrate an IHM rejection: when the sidecar rejection note carries a
  source (a relation URL, a user ruling), update the spec row (builder +
  parameters) and freeze the new geometry into the asset — the Samoa and
  Manchukuo rows are the pattern; a rejection without a source stays an
  annotation (the China 99216 row).
- Change the cross-check strictness: `_check_chain_row` (the check is soft
  by design — a disabled registry must never fail the step).

### Test the change

```bash
poetry run ruff check . && poetry run pyright
# Full run (the step never fails the run), then check the partition:
python -c "
import duckdb
con = duckdb.connect(); con.load_extension('spatial')
rows = con.execute(\"SELECT builder, geometry_source, count(*) FROM '/tmp/test-hist/15_processing/pays_et_territoires_etrangers_1943_current.parquet' GROUP BY 1, 2 ORDER BY 1\").fetchall()
print(rows)
"
# And the coverage report (skipped entities and reasons):
cat /tmp/test-hist/15_processing/foreign_territories_coverage.csv
```

### Update the documentation

1. This card (the builder table, the arbitrated assignments) and the spec
   header when the construction changes.
2. Docstring of `foreign_territories_geometries` (rendered in the
   [processings API](../../reference/processings.md)).
3. The step 16 card is **not** affected by a partition change — this
   deliverable is standalone (the merge never consumes it); only the step
   numbering rule (« merge always last ») ties them.

## Sources and licences

| Source | Used for | Licence |
|---|---|---|
| [geoBoundaries](https://www.geoboundaries.org) (step 10) — 207-country ADM0 | Current boundaries (copies and parts, 211 rows) | ODbL — special mentions per release |
| [CShapes 2.1](https://www.harvard.edu/) (frozen asset `cshapes_spans.geojson`, 125 spans) | Historical spans (175 rows) | CC BY-NC-SA 4.0 — citation Schvitz et al. 2022 |
| [OpenHistoricalMap](https://www.openhistoricalmap.org/) (frozen asset `ohm_relations.geojson`, 16 relations) | Historical OHM contours (Borneo, Manchukuo, NDH, protectorates, Tangier, BIOT…) | ODbL © OpenHistoricalMap contributors |
| OpenStreetMap (relation 913110 HK SAR; historical lands 20275184 and 20275186; coastlines; chain contour 981 Île des Faisans) | HK SAR, Bohemia and Moravia, clipping of Sint Maarten and the Chagos, Île des Faisans | ODbL © OpenStreetMap contributors |
| Curated spec `config/external/foreign_territories/` + review IHM annotation (sidecar `foreign_territories_review.json`) | Assignments, arbitrations and approximations of the 508 entities | — |
