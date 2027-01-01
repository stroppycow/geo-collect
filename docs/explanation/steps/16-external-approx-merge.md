# Step 16 — Merge the external approximate geometries into the chain

!!! abstract "Summary"
    Backfills the NULL historical geometries of the three chain tables the
    add-on partitions cover — communes, départements and overseas
    collectivités — with the approximate contours of the Morocco
    (1943-01-01 → 1956-03-02), Tunisia (1943-01-01 → 1956-03-20) and
    Algeria (1943-01-01 → 1962-07-05) partitions built by steps 11–13 and
    the former-colonies partition (54 rows, 1943-01-01 → 2011-03-31) built
    by step 14.
    The join is **data-driven and period-aware**: a partition row fills a
    chain row when they share the INSEE code, the chain row is historical
    (`end_date` non-null) and still without a contour, and the chain row
    period is **contained** in the partition period — which is what
    separates a former entity from a later one reusing its INSEE code
    (Casablanca vs Bray-et-Lû, the Alger département vs the Essonne,
    COM « Maroc » vs the Val-d'Oise). Every row of the three tables is
    preserved; only the matched NULL geometries are filled, with the
    `external_approx_morocco` / `_tunisia` / `_algeria` and the
    per-territory former-colony (`external_approx_senegal`, …) provenance.
    The enriched tables are written to `16_processing` and the three registry
    keys are repointed there last and atomically. The step is an add-on
    and **never fails the run**: a partition that is not registered is
    logged and skipped, and with no partition registered at all the step
    is a no-op.

## 1. Methodological level

### Goal

Steps 07–09 leave the former overseas entities without a contour: the
communes of the Moroccan and Tunisian protectorates and of the four
French departments of Algeria, and the 54 former-colony and overseas rows of
overseas collectivités, have no successor in the COG (they
disappeared with the independences) and are not covered by the Admin
Express layer, so step 09 records them as `none` in its coverage report.
Steps 11–13 **approximate** the protectorate and Algeria contours — exact
partitions of the documented emprises — and step 14 approximates the
former-colony contours from curated external sources, but on their own the
partitions are dead ends:
registered deliverables the chain never reads. Step 16 is the bridge: it
carries the partition contours back into the chain tables, so the final
GeoParquet deliverables map the former overseas territories alongside
the deduced metropolitan ones, with an explicit approximate provenance.
The foreign-territories partition (step 15) is the fifth registered
deliverable — and the only one the merge never consumes: the `pays` /
`territoires` identity registries carry no geometry column, so its
contours are a standalone output, not a backfill source.

### Why this step

Three design decisions, all inherited from the add-on contract:

1. **A dedicated step, not a progressive backfill inside steps 11–13.**
   The partitions must stay independent never-fail add-ons: backfilling
   inside each partition step would couple them to the chain registry and
   to each other, and a Morocco failure would have to know whether the
   Tunisia backfill had already run. One dedicated step keeps the
   add-ons independent, gathers the three partitions in a **single join**
   and allows independent replays.
2. **Fill NULLs only, never overwrite.** The contours deduced by steps
   07–09 (Admin Express layer, event graph) are exact or better
   approximations; an external approximation must never replace them.
   The join requires `geometry IS NULL` on the chain side, and the
   export is a `COALESCE(f.geometry, t.geometry)` on a LEFT JOIN.
3. **Period-aware join, because INSEE codes are reused.** The INSEE code
   alone is not enough: 95101 is both the former Casablanca (1943-1956)
   and the current Bray-et-Lû (1968-); 91 is both the former Alger
   département and the current Essonne. A partition row fills a chain row
   only when the chain row period is **contained** in the partition
   period (`chain.start_date >= partition.start_date` and
   `chain.end_date <= partition.end_date`) — the former entity falls
   within the protectorate period, the later one reusing the code does
   not. No code prefix is hard-coded: the rule is purely data-driven.
   The converse also holds: one partition code may fill **several** chain
   rows — a territory reused by several consecutive historical rows of
   the same lineage (the three Berrouaghia rows of code 91202, one per
   period) — each filled with the same contour.

### The backfill rule

A partition row fills a chain row when **all** of the following hold:

| Condition | Role |
|---|---|
| `chain.insee_code = partition.insee_code` | Code identity — the only link between the two sides |
| `chain.end_date IS NOT NULL` | Only historical rows: the active rows already carry their IGN/OSM contour |
| `chain.geometry IS NULL` | Fill missing contours only — a deduced or existing contour always wins |
| `chain.start_date >= partition.start_date AND chain.end_date <= partition.end_date` | Period containment — the anachronism filter that separates the former entity from the code-reusing successors |
| `partition.geometry IS NOT NULL` | Defensive: a partition cell without geometry never fills anything |

The four partitions carry **disjoint (code, period) ranges** (verified on
the real outputs), so a chain row matches at most one partition — the
former-colonies partition reuses codes whose chain rows span consecutive
historical periods (98204/98206/98207 Côte d'Ivoire/Soudan français/Niger
×2, 98402 Comores then Mayotte, 98406 ×2, 98501 Établissements français de
l'Inde ×2), each spec row mirroring one chain period exactly. As a
defensive measure the raw (chain row, partition row) matches are deduped
with `ROW_NUMBER() OVER (PARTITION BY uri ...)` = 1 — the most specific
partition wins (tightest period, ties broken by partition key) — and any
multiplicity is logged before the dedup; on the current data there is none
(759 distinct URIs). The geometry_source of a filled row names the
partition (`external_approx_morocco` / `external_approx_tunisia` /
`external_approx_algeria`, or the per-territory former-colony vocabulary
`external_approx_senegal`, `_mauritania`, `_annam`, …). On the current
data the rule fills **759** chain rows: Morocco 152 (151 communes + COM 95
« Maroc »), Tunisia 115 (114 + COM 96 « Tunisie »), Algeria 459 (455
communes + the 4 départements 91 Alger / 92 Oran / 93 Constantine /
94 Territoires du sud), former colonies 54 (all overseas collectivités)
— 720 communes, 4 départements, 35 overseas collectivités.

### Parameters and influence

The step has no user-facing parameter — every lever is a code constant:

| Lever | Effect when it changes |
|---|---|
| `BACKFILLED_REGISTRY_KEYS` | The set of chain tables backfilled: each added table must expose `uri`, `insee_code`, `label`, `start_date`, `end_date`, `geometry` |
| `PARTITION_REGISTRY_KEYS` | The set of consumed partitions: each added partition must expose `insee_code`, `start_date`, `end_date`, `geometry`, `geometry_source` |
| The join conditions (above) | Loosening the period containment would let a code-reusing successor inherit a foreign contour — the trap the rule exists to prevent |

### Position in the process

```mermaid
flowchart LR
    E09["09 · Historical contours<br/>(chain tables, overseas rows NULL)"] --> E16["16 · External approx merge<br/>(this step)"]
    E11["11 · Morocco partition"] --> E16
    E12["12 · Tunisia partition"] --> E16
    E13["13 · Algeria partition"] --> E16
    E14["14 · Former-colonies partition"] --> E16
    E16 --> OUT[(Final pipeline<br/>outputs)]
    E15["15 · Foreign-territories partition<br/>(standalone — never consumed)"] --> OUT
```

Step 16 runs last in the never-fail add-on block (steps 10 to 16), after
the four backfillable partition steps (11–14). It is the last step of the
pipeline by convention: a new partition inserted later takes the next
number and pushes this merge down a rank — which is exactly what happened
when the foreign-territories partition (step 15) was inserted: the merge
moved from 15 to 16, its consumption unchanged. It consumes the
registered
outputs and repoints the chain registry keys, so every downstream reader of the
registry (and the final deliverables) sees the backfilled tables. It
never fails the run: a partition that is not registered (its step
failed or was skipped) is logged and skipped, the others still backfill,
and with no partition registered at all the step is a no-op — the chain
registry keeps pointing at the `09_processing` outputs and the output
directory is not even created.

## 2. Functional level

### Implementation

- Entry function: [`merge_external_approx_geometries`](../../reference/processings.md)
  (`src/rnipp_geo_data_collector/processings/merge_external_approx_geometries.py`)
- Pure SQL over the three step-09 chain tables and the partition
  GeoParquet files read from the registry paths; no graph, no new
  dependency.

### Business rules

| Rule | Wording | Source |
|---|---|---|
| Partitions optional | A partition registry key that is absent (or not a `GeoParquetFileMetadata`) is logged and skipped; with no partition at all the step returns without writing anything | partition collection loop |
| Fill targets | Only the historical rows (`end_date IS NOT NULL`) with a NULL geometry of the three chain tables | `chain_tables` view + join |
| Period-aware join | The chain row period must be contained in the partition period (`start_date >=`, `end_date <=`) — the INSEE code-reuse guard | `partition_join_selects` |
| One fill per chain row | The raw (chain row, partition row) matches are deduped with `ROW_NUMBER() OVER (PARTITION BY uri ORDER BY tightest period, partition key)` = 1 — the most specific partition wins — and any multiplicity is logged before the dedup (defensive: with disjoint (code, period) ranges there is none today) | `external_geometry_fills` |
| Row preservation | Every row of the three tables is exported; the join is a LEFT JOIN by `uri` and the projection is `SELECT t.* REPLACE (...)` — all columns (including `osm_id`) intact | export query |
| Provenance | `geometry_source` becomes the partition source (`external_approx_*`) **only** on the filled rows; every other row keeps its source | `CASE` in the export query |
| Registry | The three `insee_*` keys (communes, départements, collectivités) are replaced by the `16_processing` outputs — **last and atomically**, so any earlier failure leaves the registry pointing at the step-09 outputs | `current_stored_data.replace_data` loop |
| Coverage report | One row per backfilled chain row in `external_geometry_coverage.csv`; for every partition, the codes that found no eligible chain row are logged as a warning (there should be none) — a missing report never fails the run | `_write_external_geometry_coverage_report` |

### Inputs / Outputs / Dependencies

| | Detail |
|---|---|
| **Inputs** | Step-09 registry entries `insee_communes`, `insee_departements`, `insee_collectivites_outremer` (required); step-11/12/13 entries `morocco_protectorate_1943_1956`, `tunisia_protectorate_1943_1956`, `algeria_departments_1943_1962` and step-14 entry `former_colonies_1943_2007` (optional) |
| **Outputs** | `<work>/16_processing/{communes,departements,collectivites_outremer}.parquet`, `<work>/16_processing/external_geometry_coverage.csv` |
| **Dependencies** | DuckDB + spatial extension (GEOMETRY type, `read_parquet` / `COPY`) |

### Detailed behaviour

```mermaid
flowchart TD
    A[collect the registered partitions<br/>skip the missing ones,<br/>no-op when none] --> B[union the three chain tables<br/>into the chain_tables view]
    B --> C[period-aware join:<br/>external_geometry_matches raw table]
    C --> C2[dedup ROW_NUMBER:<br/>external_geometry_fills<br/>one row per chain row to fill]
    C2 --> D[per table: LEFT JOIN by uri,<br/>COALESCE geometry + CASE geometry_source]
    D --> E[COPY TO 16_processing/&lt;entity&gt;.parquet<br/>every row preserved]
    E --> F[write external_geometry_coverage.csv<br/>+ per-partition unmatched-code warnings]
    F --> G[repoint the three registry keys<br/>at the 16_processing outputs]
```

## 3. Technical level

### Change the behaviour

- Backfill another chain table (e.g. a future partition covering the
  districts): add its registry key to `BACKFILLED_REGISTRY_KEYS` — the
  table must expose `uri`, `insee_code`, `label`, `start_date`,
  `end_date`, `geometry`.
- Consume another partition: add its registry key to
  `PARTITION_REGISTRY_KEYS`; the partition table must expose `insee_code`,
  `start_date`, `end_date`, `geometry`, `geometry_source`.
- Change the join rule (e.g. a different period semantics): the
  `partition_join_selects` block — keep the `geometry IS NULL` condition,
  it is the never-overwrite guarantee.
- Change the provenance naming: the `geometry_source` column of the
  partition tables (written by steps 11–13 and 14) — this step copies it as-is.

### Test the change

```bash
poetry run ruff check . && poetry run pyright
# Full run (COG sources offline), then check the backfill:
python -c "
import duckdb
con = duckdb.connect(); con.load_extension('spatial')
for t in ['communes', 'departements', 'collectivites_outremer']:
    rows = con.execute(f\"SELECT geometry_source, count(*) FROM '/tmp/test-hist/16_processing/{t}.parquet' WHERE geometry_source LIKE 'external_approx_%' GROUP BY geometry_source ORDER BY 1\").fetchall()
    print(t, rows)
"
# And the coverage report (partition codes without an eligible chain row):
grep -c . /tmp/test-hist/16_processing/external_geometry_coverage.csv
```

### Update the documentation

1. The backfill rule and business rules of this card.
2. Docstring of `merge_external_approx_geometries` (rendered in the
   [processings API](../../reference/processings.md)).
3. The step 11, 12, 13 and 14 cards (« Position in the process ») when the
   partition contract (columns, registry keys, periods) changes.