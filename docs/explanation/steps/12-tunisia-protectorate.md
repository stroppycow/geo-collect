# Step 12 — Approximate the Tunisia protectorate contours

!!! abstract "Summary"
    Builds the **approximate but exact partition** of the French protectorate
    of Tunisia (1943-01-01 → 1956-03-20): the 114 COG communes of the
    protectorate (codes 96111–96816) and the COM « Tunisie » (96). The
    **emprise** is the current Tunisia as published by geoBoundaries (ADM0),
    taken as-is — the protectorate covered the whole of the current country,
    no documented exclusion. The **partition** is a Voronoi diagram of the
    114 user-reviewed chef-lieu seeds, reprojected to the metric CRS
    EPSG:32632 (UTM 32N), clipped to the emprise and reprojected back to
    EPSG:4326 — no gap, no overlap, by construction. Every cell carries its
    1943-1956 status and parent, its seed and status confidences and quality
    indicators; blocking gates (one entity per seed, valid geometries, union
    = emprise, pairwise disjoint) are measured and reported. The step runs
    the **shared protectorate partition engine** (`protectorate_partition`)
    — the same engine as the Morocco step 11, driven by a country spec. The
    geoBoundaries boundary table (GeoParquet) comes from step 10
    (`download_geoboundaries_data`, the shared acquisition step), the seed
    codes are cross-checked against the step-01 COG communes, and the output
    GeoParquet is registered in `current_stored_data`. The step is an add-on
    deliverable and **never fails the run**.

## 1. Methodological level

### Goal

The historical contours of the Tunisian COG entities are not deducible from
the internal sources: steps 07–09 leave them NULL (the former protectorate
has no successor in the COG). No historical GIS product covering the
protectorate exists in the sources the project collects. Step 12 therefore
does not *deduce* contours — it **approximates** them: an exact partition of
the protectorate emprise over the 114 chef-lieu sites, documented, sourced
and gated, clearly flagged as an approximation (`geometry_source =
external_approx_tunisia`).

### Why an external source, and which one

Three external inputs, all documented with their licence:

1. **geoBoundaries TUN ADM0** (ODbL): downloaded and converted to a Parquet
   boundary table by step 10 (`download_geoboundaries_data`, the shared
   acquisition step; table registered in `current_stored_data` under the key
   `geoboundaries_tun_adm0`) — the current Tunisia, the basis of the emprise;
2. **the curated status table**
   (`config/external/tunisia/statuts_1943_1956.csv`): the 1943-1956 status,
   level and parent of every code — the 1931 administrative organisation of
   the protectorate (the 19 civil contrôles of Fitoussi & Benazet 1931,
   p. 217 bis, extended by the decree dates of the 67 communes, transcribed
   with Arfaoui Khémais 2011);
3. **the phase-0 seeds** (`config/external/tunisia/seeds.csv`, user-reviewed
   114/114): the chef-lieu sites of the 114 entities.

### The emprise rules

- emprise = the geoBoundaries TUN ADM0 polygon **as-is** (155 214 km², 16
  parts including Djerba, La Galite, Kerkennah and Zembretta): the French
  protectorate (1881–1956) covered the whole of the current Tunisian
  territory and no enclave is documented — `emprise_exclusions.csv` is
  empty by construction (unlike the Morocco step, which cuts the Spanish
  northern zone, Tangier, Ifni, Tarfaya and the Spanish Sahara);
- the parts carrying **no seed are kept** (`drop_seedless_parts = False`):
  Kerkennah, Zembretta, La Galite… are real protectorate territories that
  the COG does not carry as communes — the Morocco step instead drops
  seedless tessellation artifacts;
- known anomalies, documented in `rapport.md` and flagged for human
  validation: the southern military caïdats (96800 « Ex-territoires
  militaires du Sud » is an aggregate, Ouerghemma has no COG code, Déhibat
  96815 rattaché to Médenine at low confidence), the low-confidence
  rattachements (96542 → Thala, 96801/96803/96813 → Gabès, 96333 → Medjez
  el Bab, Tadjerouine 96319 à vérifier), the Philippe-Thomas 96537 seed
  ~1.5 km north-west of Métlaoui (possible duplication), and Le Kram / La
  Pêcherie — present in the list of the 67 communes (Khémais 2011) but
  absent from the current COG (no 96xxx code).

### The partition rules

- reproject the seeds and the emprise to EPSG:32632 (UTM 32N, metric — the
  whole country fits in it);
- `ST_VoronoiDiagram` over the 114 seed points; every cell is matched to its
  seed by nearest-seed distance, clipped to the emprise
  (`ST_Intersection`), reprojected back to EPSG:4326;
- the whole pipeline stays in SQL (no intermediate geometry round-trip
  through Python);
- blocking gates, measured in the computation CRS: one entity per seed,
  valid geometries (both CRS), no empty cell, every seed covered by its own
  cell, union of the cells = emprise (< 1e-6 km²), pairwise disjoint
  (< 1 m²/pair). The EPSG:4326 union difference is reported as a projection
  round-trip artifact, not gated.

### Hierarchy and regions

The 114 entities are distributed over **20 regions**: the 19 civil contrôles
of 1931 plus the Territoires du Sud. The 17 coded parents (the caïdat
seats) are all present among the 114 codes; the uncoded administrative
circumscriptions (the 19 contrôles, the Administration militaire du Sud, the
régime municipal spécial de Tunis) appear as `parent_nom` only. The quality
report flags the parents absent from the 114 codes in the `parent_dans_114`
column.

### Position in the process

Step 12 runs after step 10 (the shared geoBoundaries download). It consumes
the chain: the geoBoundaries TUN ADM0 boundary table it needs is registered
by `download_geoboundaries_data` (step 10, run just before it) and read from
the `current_stored_data` registry, and its seed codes are cross-checked
against the step-01 INSEE COG communes (`insee_communes`). Its output
GeoParquet is registered as `tunisia_protectorate_1943_1956`. It never fails
the run — and it runs in its **own** never-fail block in `main.py`, so a
Tunisia failure does not skip the Morocco and Algeria steps (and vice
versa). Step 15 ([card](15-external-approx-merge.md)) then backfills the
chain tables from this partition's contours: its 115 entities fill the NULL
historical geometries of the 114 communes and of the COM « Tunisie »
(period-aware join, NULLs only).

## 2. Functional level

### Implementation

`rnipp_geo_data_collector.processings.tunisia_protectorate_geometries`,
entry point `tunisia_protectorate_geometries(duckdb_connection,
current_stored_data, output_dir, seeds_dir=None)`. The module holds the
Tunisia **spec** (constants + rapport narrative) and delegates the whole
computation to the shared engine
`rnipp_geo_data_collector.processings.protectorate_partition` — the same
engine as the Morocco step 11 and the Algeria step 13, whose
`statut_period_label` spec field renders the « 1943-1956 » texts (default
« 1942 »: the Morocco BnSp annex).
Pure DuckDB SQL over the spatial extension (no new dependency). The
geoBoundaries download is step 10, a separate shared processing:
`download_geoboundaries_data(acquisition_config, duckdb_conn, output_dir,
current_stored_data, offline_raw_dir=None)`, wired just before in `main.py`.

### Business rules

- every one of the 114 codes gets exactly one entity; COM 96 « Tunisie » =
  the emprise polygon;
- each entity carries: 1943-1956 status and parent, seed and status
  confidences, cell area, share of the emprise, distance to the nearest
  neighbouring seed, `needs_review` flag (low seed confidence, low status
  confidence, a documented anomaly or a seed code absent from the current
  COG communes);
- dates: start 1943-01-01, end 1956-03-20;
- provenance: `geometry_source = external_approx_tunisia` on every row.

### Inputs / Outputs / Dependencies

Inputs: `config/external/tunisia/seeds.csv`,
`config/external/tunisia/statuts_1943_1956.csv` (curated configuration; the
status column keeps the engine contract name `statut_1942`); the
geoBoundaries TUN ADM0 boundary table (GeoParquet) registered by step 10
`download_geoboundaries_data` (key `geoboundaries_tun_adm0`); the step-01
`insee_communes` table (COG cross-check of the seed codes).

Outputs (`12_processing/`): `tunisie_cog_1943_1956.geojson` and
`tunisie_cog_1943_1956.parquet` (115 features: 114 communes + COM 96,
registered as `tunisia_protectorate_1943_1956`),
`emprise_protectorat.geojson`, `emprise_exclusions.csv` (0 row — no
exclusion), `rapport_qualite.csv`, `rapport.md`, `apercu.png` (matplotlib
optional — the preview is skipped when it cannot be imported).

### Detailed behaviour

Missing curated input file → `FileNotFoundError` (caught by `main.py`,
logged, run continues). geoBoundaries table not registered (step 10 skipped
or failed) → `RuntimeError` with an explicit message, run continues. A seed
without a 1943-1956 status (or the reverse) → NULL attributes + warning. A
seed code absent from the current COG → cell built anyway, `a_valider` flag
+ warning. Gate failure → `logger.error` + loud section in `rapport.md`,
outputs still written.

## 3. Technical level

### Change the behaviour

- country spec: the constants and the narrative of
  `tunisia_protectorate_geometries.py` (metric CRS, dates, registry key,
  `drop_seedless_parts`, region palette, rapport hypotheses);
- engine behaviour (gates, Voronoi, outputs): `protectorate_partition.py` —
  shared with the Morocco step;
- geoBoundaries acquisition (countries, levels, timeouts): the
  `geoboundaries` section of `config/config-acquisition.yaml` — see the
  [step 10 card](10-download-geoboundaries.md).

### Test the change

```bash
poetry run ruff check . && poetry run pyright
# Full run (COG sources + geoBoundaries offline):
poetry run geo_data_collector collect \
    --acquisition-config-file config/config-acquisition.yaml \
    --exceptions-handler-config-file config/config-exceptions-handler.yaml \
    --working-directory /tmp/test-tunisie --overwrite-working-directory \
    --offline-sources insee,laposte,adminexpress,geoboundaries \
    --offline-data-directory data
# Then check the gates and the quality report:
cat /tmp/test-tunisie/12_processing/rapport.md
cat /tmp/test-tunisie/12_processing/rapport_qualite.csv
```

### Update the documentation

The step card (`docs/explanation/steps/12-tunisia-protectorate.md`), the
`docs/reference/processings.md` table and the module docstring.