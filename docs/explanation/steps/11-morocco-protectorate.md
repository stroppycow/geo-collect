# Step 11 — Approximate the Morocco protectorate contours

!!! abstract "Summary"
    Builds the **approximate but exact partition** of the French protectorate
    of Morocco (1943-01-01 → 1956-03-02): the 151 COG communes of the
    protectorate (codes 95101–95791) and the COM « Maroc » (95). The
    **emprise** is the current Morocco (geoBoundaries ADM0) minus the
    documented exclusion zones at the current-province level (ADM2): the
    Spanish northern zone and Tangier, Ifni, Tarfaya and the Spanish Sahara.
    The **partition** is a Voronoi diagram of the 151 user-reviewed
    chef-lieu seeds, reprojected to the metric CRS EPSG:26191, clipped to the
    emprise and reprojected back to EPSG:4326 — no gap, no overlap, by
    construction. Every cell carries its 1942 status and parent (BnSp annex
    of the COG), its seed and status confidences and quality indicators;
    blocking gates (one entity per seed, valid geometries, union = emprise,
    pairwise disjoint) are measured and reported. The geoBoundaries boundary
    tables (GeoParquet) come from step 10 (`download_geoboundaries_data`,
    the shared acquisition step), the seed codes are cross-checked against
    the step-01 COG communes, and the output GeoParquet is registered in
    `current_stored_data`. The step is an add-on deliverable and **never
    fails the run**.

## 1. Methodological level

### Goal

The historical contours of the Moroccan COG entities are not deducible from
the internal sources: steps 07–09 leave them NULL (the former protectorate
has no successor in the COG). No historical GIS product covering the
protectorate exists in the sources the project collects. Step 11 therefore
does not *deduce* contours — it **approximates** them: an exact partition of
the protectorate emprise over the 151 chef-lieu sites, documented, sourced
and gated, clearly flagged as an approximation (`geometry_source =
external_approx_morocco`).

### Why an external source, and which one

Three external inputs, all documented with their licence:

1. **geoBoundaries MAR ADM0/ADM2** (ODbL): downloaded and converted to
   Parquet boundary tables by step 10 (`download_geoboundaries_data`, the
   shared acquisition step; tables registered in `current_stored_data` under
   the keys `geoboundaries_mar_adm0` / `geoboundaries_mar_adm2`) — the
   current Morocco and its current provinces, the basis of the emprise and
   of the exclusion cuts;
2. **the BnSp annex of the COG** (« Code du Maroc », Lyon, 4 May 1942,
   public domain): the 1942 status and parent of every code, transcribed
   page by page (`config/external/morocco/statuts_1942_bnsp.csv`);
3. **the phase-0 seeds** (`config/external/morocco/seeds.csv`, user-reviewed
   151/151): the chef-lieu sites of the 151 entities.

### The emprise rules

- emprise = ADM0 − union(excluded provinces), the exclusions being the
  Spanish northern zone (Chefchaouen, Al Hoceima, Tetouan, Nador, Driouch),
  the Tangier international zone (Tangier-Assilah, Fahs-Anjra, M'diq-Fnideq),
  Loukos (Larache, medium confidence), Ifni (Sidi Ifni), Tarfaya and the
  Spanish Sahara (Aousserd, Boujdour, Es-Semara, Laayoune);
- the geoBoundaries geometry of Oued Ed-Dahab is corrupted (a 1706-part
  MULTIPOLYGON, its largest part misplaced to the west): the eastern band of
  the Spanish Sahara is rebuilt as a box clipped to the current Morocco
  (medium confidence);
- parts of the difference carrying **no seed** are dropped (province
  tessellation artifacts);
- the southern provinces Tan-Tan and Assa-Zag are **kept** (they are not in
  the method's exclusion list and carry seeds 95791, 95780, 95391);
- known defect, documented in `rapport.md`: the ADM0 southern border has a
  notch between lon −8.7° and −5.5° (the Tan-Tan/Tata region, ~30 000 km²,
  is missing from the geoBoundaries polygon); no seed is affected, but the
  southern borders of the Tata, Akka, Tagounite and Zagora cells are
  truncated. Flagged for human validation.

### The partition rules

- reproject the seeds and the emprise to EPSG:26191 (metric, the whole
  protectorate fits in it);
- `ST_VoronoiDiagram` over the 151 seed points; every cell is matched to its
  seed by nearest-seed distance, clipped to the emprise
  (`ST_Intersection`), reprojected back to EPSG:4326;
- the whole pipeline stays in SQL (no intermediate geometry round-trip
  through Python);
- blocking gates, measured in the computation CRS: one entity per seed,
  valid geometries (both CRS), no empty cell, every seed covered by its own
  cell, union of the cells = emprise (< 1e-6 km²), pairwise disjoint
  (< 1 m²/pair). The EPSG:4326 union difference is reported as a projection
  round-trip artifact, not gated.

### Position in the process

Step 11 runs after step 10 (the shared geoBoundaries download). It consumes
the chain: the geoBoundaries ADM0/ADM2 boundary tables it needs are
registered by `download_geoboundaries_data` (step 10, run just before it in
the same never-fail block) and read from the `current_stored_data` registry,
and its seed codes are cross-checked against the step-01 INSEE COG communes
(`insee_communes`). Its output GeoParquet is registered as
`morocco_protectorate_1943_1956`. It never fails the run — a missing input
or a gate failure is logged as an error and the pipeline completes. Step 15
([card](15-external-approx-merge.md)) then backfills the chain tables from
this partition's contours: its 152 entities fill the NULL historical
geometries of the 151 communes and of the COM « Maroc » (period-aware
join, NULLs only), so the partition contours reach the final deliverables.

## 2. Functional level

### Implementation

`rnipp_geo_data_collector.processings.morocco_protectorate_geometries`,
entry point `morocco_protectorate_geometries(duckdb_connection,
current_stored_data, output_dir, seeds_dir=None)`. The module holds the
Morocco **spec** (constants + rapport narrative) and delegates the whole
computation to the shared engine
`rnipp_geo_data_collector.processings.protectorate_partition` — the same
engine as the Tunisia step 12 and the Algeria step 13 (see the
[step 12 card](12-tunisia-protectorate.md) and the
[step 13 card](13-algeria-departments.md)), whose `statut_period_label`
spec field defaults to « 1942 » (the Morocco BnSp annex). Pure DuckDB SQL
over the spatial extension (no new dependency). The geoBoundaries download
is step
10, a separate shared processing:
`download_geoboundaries_data(acquisition_config, duckdb_conn, output_dir,
current_stored_data, offline_raw_dir=None)`, wired just before in `main.py`
(both calls in the same never-fail block).

### Business rules

- every one of the 151 codes gets exactly one entity; COM 95 = the emprise
  polygon;
- each entity carries: 1942 status and parent (BnSp), seed and status
  confidences, cell area, share of the emprise, distance to the nearest
  neighbouring seed, `needs_review` flag (low seed confidence, low status
  confidence, a documented discordance — 95479 Tinejdad — or a seed code
  absent from the current COG communes);
- dates: start 1943-01-01, end 1956-03-02;
- provenance: `geometry_source = external_approx_morocco` on every row.

### Inputs / Outputs / Dependencies

Inputs: `config/external/morocco/seeds.csv`,
`config/external/morocco/statuts_1942_bnsp.csv` (curated configuration);
the geoBoundaries MAR ADM0/ADM2 boundary tables (GeoParquet) registered by
step 10 `download_geoboundaries_data` (keys `geoboundaries_mar_adm0` /
`geoboundaries_mar_adm2`); the step-01 `insee_communes` table (COG
cross-check of the seed codes).

Outputs (`11_processing/`): `maroc_cog_1943_1956.geojson` and
`maroc_cog_1943_1956.parquet` (152 features: 151 communes + COM 95,
registered as `morocco_protectorate_1943_1956`),
`emprise_protectorat.geojson`, `emprise_exclusions.csv`,
`rapport_qualite.csv`, `rapport.md`, `apercu.png` (matplotlib optional —
the preview is skipped when it cannot be imported).

### Detailed behaviour

Missing curated input file → `FileNotFoundError` (caught by `main.py`,
logged, run continues). geoBoundaries table not registered (step 10 skipped
or failed) → `RuntimeError` with an explicit message, run continues. A seed
without a 1942 status (or the reverse) → NULL attributes + warning. A seed
code absent from the current COG → cell built anyway, `a_valider` flag +
warning. Gate failure → `logger.error` + loud section in `rapport.md`,
outputs still written.

## 3. Technical level

### Change the behaviour

- country spec: the constants and the narrative of
  `morocco_protectorate_geometries.py` — exclusion zones
  (`EXCLUDED_PROVINCES` / `OUED_EDDAHAB_BOX`), metric CRS (`METRIC_CRS`),
  discordances to flag (`DISCORDANCE_CODES`);
- engine behaviour (gates, Voronoi, outputs): `protectorate_partition.py` —
  shared with the Tunisia and Algeria steps, including the gate tolerances
  `GATE_AREA_TOLERANCE_KM2` / `GATE_OVERLAP_TOLERANCE_M2`;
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
    --working-directory /tmp/test-maroc --overwrite-working-directory \
    --offline-sources insee,laposte,adminexpress,geoboundaries \
    --offline-data-directory data
# Then check the gates and the quality report:
cat /tmp/test-maroc/11_processing/rapport.md
cat /tmp/test-maroc/11_processing/rapport_qualite.csv
```

### Update the documentation

The step card (`docs/explanation/steps/11-morocco-protectorate.md`), the
`docs/reference/processings.md` table and the module docstring.
