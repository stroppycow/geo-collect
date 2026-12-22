# Step 13 — Approximate the Algeria departments contours

!!! abstract "Summary"
    Builds the **approximate but exact partition** of the 433 COG entities
    of the four French departments of Algeria (1943-01-01 → 1962-07-05)
    and of the four département container entities (91 Alger, 92 Oran, 93
    Constantine, 94 Territoires du Sud). The **emprise** is the current
    Algeria as published by geoBoundaries (ADM0), taken as-is — the
    1943-1962 French Algeria covered the whole of the current country, no
    documented exclusion. The **partition** is a Voronoi diagram of the
    433 user-reviewed chef-lieu seeds, reprojected to the metric CRS
    EPSG:32631 (UTM 31N), clipped to the emprise and reprojected back to
    EPSG:4326 — no gap, no overlap, by construction. The Algeria variant
    introduces two engine generalizations: **ring pairs** (the 38
    user-validated « communes mixtes entourées » — a mixed commune whose
    seat shares its point with a full-exercise commune leaves the Voronoi
    diagram, the partner keeps a 2 km town core and the mixed commune
    receives the ring) and **multiple container entities** (the four
    départements, each the union of its communes' cells). Every cell
    carries its 1943-1962 status and parent, its seed and status
    confidences and quality indicators; blocking gates (one entity per
    seed, valid geometries, union = emprise, pairwise disjoint) are
    measured and reported. The step runs the **shared protectorate
    partition engine** (`protectorate_partition`) — the same engine as the
    Morocco step 11 and the Tunisia step 12, driven by a country spec. The
    geoBoundaries boundary table (GeoParquet) comes from step 10
    (`download_geoboundaries_data`, the shared acquisition step), the seed
    codes are cross-checked against the step-01 COG communes, and the
    output GeoParquet is registered in `current_stored_data`. The step is
    an add-on deliverable and **never fails the run**.

## 1. Methodological level

### Goal

The historical contours of the Algerian COG entities are not deducible
from the internal sources: steps 07–09 leave them NULL (the four former
departments have no successor in the COG). No historical GIS product
covering French Algeria exists in the sources the project collects. Step
13 therefore does not *deduce* contours — it **approximates** them: an
exact partition of the 1943-1962 emprise over the 433 chef-lieu sites,
documented, sourced and gated, clearly flagged as an approximation
(`geometry_source = external_approx_algeria`).

### Why an external source, and which one

Three external inputs, all documented with their licence:

1. **geoBoundaries DZA ADM0** (ODbL): downloaded and converted to a
   Parquet boundary table by step 10 (`download_geoboundaries_data`, the
   shared acquisition step; table registered in `current_stored_data`
   under the key `geoboundaries_dza_adm0`) — the current Algeria, the
   basis of the emprise;
2. **the curated status table**
   (`config/external/algeria/statuts_1943_1962.csv`): the 1943-1962
   status, level and parent of every code — 337 *communes de plein
   exercice* (level `unité`), 90 *communes mixtes* and 6 *territoires
   sahariens* (level `territoire`), parents = the four département codes
   (91–94);
3. **the phase-0 seeds** (`config/external/algeria/seeds.csv`,
   user-reviewed 433/433 in the Algeria IHM): the chef-lieu sites of the
   433 entities.

### The emprise rules

- emprise = the geoBoundaries DZA ADM0 polygon **as-is** (2 310 022 km²,
  1 part): the 1943-1962 French Algeria covered the whole of the current
  Algerian territory and no enclave is documented —
  `emprise_exclusions.csv` is empty by construction (same rule as the
  Tunisia step, unlike the Morocco step which cuts the Spanish zones);
- the parts carrying **no seed are kept** (`drop_seedless_parts =
  False`): the Sahara is real Algerian territory the COG does not carry
  as ordinary communes — 6 *territoires sahariens* (Touat, Gourara,
  La-Saoura, Tidikelt, Ajjer, Hoggar) hold large normal cells;
- known anomalies, documented in `rapport.md`: the seed 91185
  (Bou-Haroun) sits ~12 m outside the simplified ADM0 coastline (a
  geoBoundaries boundary-resolution artifact — its cell is built, the
  seed is reported in §3 of the rapport and excluded from the coverage
  gate), and the COG counts only 5 groups for department 91 (Blida 91125
  and Aumale 91117 are rows inside 911) — documented in the rapport
  hypotheses, no partition impact.

### The partition rules

- reproject the seeds and the emprise to EPSG:32631 (UTM 31N, metric —
  Algeria spans three UTM zones, 31N with its central meridian at 3°E
  carries the bulk of the territory; the distortion grows towards the
  borders, the partition stays exact in the computation CRS);
- **ring pairs** (the Algeria-specific rule, user-validated): 38 mixed
  communes were annotated at the town centre of a surrounding
  full-exercise commune and share its seed point — a plain Voronoi
  diagram would merge 16 of those pairs into a single cell (one commune
  of each pair losing its territory). Detection: a mixed-commune seed
  whose nearest non-mixte seed is within the 2 km threshold is paired
  with it (greedy conflict resolution). The paired mixed seed **leaves
  the Voronoi diagram**: the full-exercise commune keeps its cell
  minus a 2 km town-core disk, the mixed commune receives the ring
  (cell minus disk, up to the natural Voronoi boundary) — the partition
  stays exact by construction. The 38 pairs are all ≤ 1.4 km apart, the
  closest unpaired case is at 4.9 km (Taher ↔ Strasbourg: two normal
  cells, user decision); the 52 other mixed communes keep a normal
  cell. Biskra is the only cross-department pair (94302, dép. 94,
  receives the ring around 93211, dép. 93 — the city was a civilian
  enclave of Constantine inside the Territoires du Sud, loi du 24
  décembre 1902);
- `ST_VoronoiDiagram` over the remaining (diagram) seeds; every cell is
  matched to its seed by nearest-seed distance, clipped to the emprise
  (`ST_Intersection`), reprojected back to EPSG:4326 — the reprojection
  rounding can invalidate one ring cell (a Voronoi edge grazing the
  town-core disk): such a cell is repaired with `ST_MakeValid` and
  reported (the exact geometry is the metric one; the step logs the
  repair and the rapport carries a line for it);
- the whole pipeline stays in SQL (no intermediate geometry round-trip
  through Python);
- blocking gates, measured in the computation CRS: one entity per seed,
  valid geometries (both CRS), no empty cell, every seed covered by its
  own cell (the ring mixed seeds are checked against their partner's
  core cell; the seeds outside the emprise are reported, not gated),
  union of the cells = emprise (< 1e-6 km²), pairwise disjoint
  (< 1 m²/pair). The EPSG:4326 union difference is reported as a
  projection round-trip artifact, not gated (and never fails the step:
  a topology exception on the diagnostic union is logged and the line
  reported as unmeasured).

### Hierarchy and containers

The 433 entities are distributed over the **4 départements** (150 Alger,
145 Oran, 117 Constantine, 21 Territoires du Sud). Unlike the
protectorate steps (a single COM container = the emprise), the Algeria
spec declares **four container entities** (`union_cells` containers):
each département's geometry is the union of the cells of its communes,
written after the cells in the outputs (437 features = 433 + 4). The
départements are parents by construction — their absence from the 433
seed codes is structural, reported by the
`parent_dans_433` quality column.

### Position in the process

Step 13 runs after step 10 (the shared geoBoundaries download). It
consumes the chain: the geoBoundaries DZA ADM0 boundary table it needs
is registered by `download_geoboundaries_data` (step 10, run just before
it) and read from the `current_stored_data` registry, and its seed codes
are cross-checked against the step-01 INSEE COG communes
(`insee_communes`). Its output GeoParquet is registered as
`algeria_departments_1943_1962`. It never fails the run — and it runs
in its **own** never-fail block in `main.py`, so an Algeria failure
does not skip the Morocco and Tunisia steps (and vice versa). Step 14
([card](14-external-approx-merge.md)) then backfills the chain tables
from this partition's contours: its 437 entities fill the NULL historical
geometries of 459 chain rows (455 commune rows — some codes cover several
consecutive periods — and the four départements; period-aware join, NULLs
only).

## 2. Functional level

### Implementation

`rnipp_geo_data_collector.processings.algeria_departments_geometries`,
entry point `algeria_departments_geometries(duckdb_connection,
current_stored_data, output_dir, seeds_dir=None)`. The module holds the
Algeria **spec** (constants + rapport narrative) and delegates the whole
computation to the shared engine
`rnipp_geo_data_collector.processings.protectorate_partition` — the same
engine as the Morocco step 11 and the Tunisia step 12, whose
`statut_period_label` spec field renders the « 1943-1962 » texts.
Algeria is the first spec with `containers` (four `union_cells`
départements), `ring_pairs` (`RingPairConfig`: threshold, town-core
radius, mixed status) and country-named emprise outputs
(`emprise_algerie_1943_1962.geojson`). Pure DuckDB SQL over the spatial
extension (no new dependency). The geoBoundaries download is step 10, a
separate shared processing:
`download_geoboundaries_data(acquisition_config, duckdb_conn, output_dir,
current_stored_data, offline_raw_dir=None)`, wired just before in
`main.py`.

### Business rules

- every one of the 433 codes gets exactly one entity; the four
  départements (91–94) are container entities (union of their cells);
- each entity carries: 1943-1962 status and parent, seed and status
  confidences, cell area, share of the emprise, distance to the nearest
  neighbouring seed, `needs_review` flag (low seed confidence, low
  status confidence or a seed code absent from the current COG
  communes);
- dates: start 1943-01-01, end 1962-07-05;
- provenance: `geometry_source = external_approx_algeria` on every row.

### Inputs / Outputs / Dependencies

Inputs: `config/external/algeria/seeds.csv`,
`config/external/algeria/statuts_1943_1962.csv` (curated configuration;
the status column keeps the engine contract name `statut_1942`); the
geoBoundaries DZA ADM0 boundary table (GeoParquet) registered by step 10
`download_geoboundaries_data` (key `geoboundaries_dza_adm0`); the
step-01 `insee_communes` table (COG cross-check of the seed codes).

Outputs (`13_processing/`): `algerie_cog_1943_1962.geojson` and
`algerie_cog_1943_1962.parquet` (437 features: 433 communes + 4
départements, registered as `algeria_departments_1943_1962`),
`emprise_algerie_1943_1962.geojson`, `emprise_exclusions.csv` (0 row —
no exclusion), `rapport_qualite.csv`, `rapport.md`, `apercu.png`
(matplotlib optional — the preview is skipped when it cannot be
imported).

### Detailed behaviour

Missing curated input file → `FileNotFoundError` (caught by `main.py`,
logged, run continues). geoBoundaries table not registered (step 10
skipped or failed) → `RuntimeError` with an explicit message, run
continues. A seed without a 1943-1962 status (or the reverse) → NULL
attributes + warning. A seed code absent from the current COG → cell
built anyway, `a_valider` flag + warning. Gate failure → `logger.error`
+ loud section in `rapport.md`, outputs still written.

## 3. Technical level

### Change the behaviour

- country spec: the constants and the narrative of
  `algeria_departments_geometries.py` (metric CRS, dates, registry key,
  containers, `RingPairConfig`, region palette, rapport hypotheses);
- engine behaviour (gates, Voronoi, ring pairs, outputs):
  `protectorate_partition.py` — shared with the Morocco and Tunisia
  steps;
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
    --working-directory /tmp/test-algerie --overwrite-working-directory \
    --offline-sources insee,laposte,adminexpress,geoboundaries \
    --offline-data-directory data
# Then check the gates and the quality report:
cat /tmp/test-algerie/13_processing/rapport.md
cat /tmp/test-algerie/13_processing/rapport_qualite.csv
```

### Update the documentation

The step card (`docs/explanation/steps/13-algeria-departments.md`), the
`docs/reference/processings.md` table and the module docstring.