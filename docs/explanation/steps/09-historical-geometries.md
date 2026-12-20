# Step 09 — Deduce the historical contours

!!! abstract "Summary"
    Deduces the contours of the **historical COG entities** — the rows with a
    non-null `end_date`: merged communes, split départements, dissolved
    districts… — from the data the pipeline already holds: **no external
    source is queried** (no Overpass, no new download). The contours of the
    former communes still mapped as *communes associées ou déléguées* come
    from the Admin Express layer of step 06; every other historical row is
    deduced from the current contours through the **event graph** of the
    geographic entity movements, by **transitive closure**: a single reachable
    contour gives its contour (exact when it shares the INSEE code of the
    historical row — re-enrolment or renaming — approximate when it does not —
    merge chain), several reachable contours (split event) give the union of
    their contours. An entity inherits only from rows of its own entity table;
    a row whose entity left its table (the overseas status changes — a COM
    that becomes a department, a former commune that becomes a territory)
    falls back to the unrestricted graph. Outputs the six final GeoParquet
    deliverables and a historical geometry coverage report.

## 1. Methodological level

### Goal

Steps 07 and 08 only fill the contours of the **currently valid** rows
(`end_date IS NULL`): IGN and OpenStreetMap provide the boundaries of the
present state. Every historical row — an entity that no longer exists —
keeps a NULL geometry. Step 09 completes the historised tables by
**deducing** those historical contours, so that every dated version of an
entity can be mapped, not only the current one.

### Why no external source

Historical boundaries are not covered by the current-state products
(IGN Admin Express COG, OpenStreetMap): a dedicated historical GIS product
would be needed, and the project deliberately stays with the sources it
already collects. The deduction uses only:

1. the **current contours** of the step-08 outputs (the geometry of the
   entities that descend from the historical one),
2. the **directed event graph** of the geographic entity movements — the
   same graph as steps 03–05, where an edge `A → B` means "B descends from A"
   (A ended and B started at the same geographic event),
3. the **Admin Express "communes associées ou déléguées" layer** of step 06
   (`06_processing`), whose associated and delegated communes are generally
   the old communes: the layer carries the contour of the former commune
   itself.

### The deduction rules

| Case | Deduction | `geometry_source` |
|---|---|---|
| A historical **commune** whose INSEE code is in the "communes associées ou déléguées" layer | The layer contour — the former commune's own contour, more precise than any deduction; it wins over the graph | `adminexpress_associee_ou_deleguee` |
| A historical row reaching a **single** contour-carrying row through the graph, **with the same INSEE code** | That contour — re-enrolment or renaming of the same entity: the territory is unchanged, so the deduction is **exact** | `deduced_same_code` |
| A historical row reaching a **single** contour-carrying row through the graph, **with another INSEE code** | That contour (a merger into a new entity: the new contour only approximates the old territory) | `deduced` |
| A historical row reaching **several** contour-carrying rows (a split event, chains of different depths) | The union (`ST_Union_Agg`) of their contours | `deduced_union` |
| Any other historical row | No deduction — the row keeps a NULL geometry (never a failure) | `none` |

The reachable rows are computed by a **transitive closure** of the graph
(directed `source_uri → target_uri` edges, recursive CTE, no depth cap):
steps 07/08 only fill the currently valid rows, so the re-enrolment or
renaming chain of a former entity ends on a valid row a few hops away and
the direct successors carry no contour yet. Only the rows whose contour is
not NULL are used. The closure follows the direction of time (never
backwards), revisits nothing (SQL `UNION` semantics) and stops at cycles,
so it terminates.

The closure runs first over the graph **restricted to the rows of the same
entity table** (`movement_edges_same_table`, priority 2): the graph links the
six tables at their shared events, and a cross-type edge would let, e.g., a
commune inherit the contour of a département started at the same event. A row
whose entity has **no successor at all within its own table** — the entity
left the table — then falls back to the **unrestricted** graph (priority 3):
this is the case of the overseas status changes (a COM that becomes a
département and back, a former commune that becomes a territory), whose
successor lives in another table. Rows that keep a same-table successor are
never deduced across tables: their lineage continues inside their own table,
and crossing tables would let, e.g., the former Comores territory (which lost
three of its four islands at the independences) inherit Mayotte's contour
through the renamed same-code rows of the Mayotte lineage.

A row that reaches no contour-carrying row (typically a former **foreign
territory** — Morocco, Algeria, the French protectorates — that disappeared
with the independences and has no successor in the COG) has no graph
deduction; for the communes, the layer covers the common cases.

### Provenance column and coverage report

The step preserves the `geometry_source` provenance column of steps 07/08:
`adminexpress`/`osm` keep marking the contours of the currently valid rows,
`deduced_same_code`, `deduced`, `deduced_union` and
`adminexpress_associee_ou_deleguee` mark the historical contours deduced by
this step, and NULL means "no contour" (NULL together with the geometry).
It also writes `09_processing/historical_geometry_coverage.csv`: one row per
**historical** row of the six tables with the source of its contour — the
historical counterpart of the step-08 `geometry_coverage.csv`. A missing
contour never fails the run.

### Position in the process

```mermaid
flowchart LR
    E08["08 · OSM fill<br/>(active contours)"] --> E09["09 · Historical contours<br/>(this step)"] --> OUT[(Final pipeline<br/>outputs)]
    E06["06 · Admin Express<br/>(communes associées<br/>ou déléguées)"] -.-> E09
```

## 2. Functional level

### Implementation

- Entry function: [`merge_historical_geometries`](../../reference/processings.md)
  (`src/rnipp_geo_data_collector/processings/historical_geometries_merge.py`)
- The event graph is built by
  [`build_history_graph_of_geo_entities`](../../reference/graph.md) over the
  six step-08 outputs — the same function as steps 03–05, extended to accept
  the GeoParquet registry entries — restricted to the event columns
  (`GRAPH_KEEP_COLUMNS`) so the geometry columns stay out of the graph.

### Business rules

| Rule | Wording | Source |
|---|---|---|
| Targets | Only the rows with `end_date IS NOT NULL AND geometry IS NULL` of the six step-08 outputs | `_deduce_historical_geometries` |
| Layer first | For the communes, the "communes associées ou déléguées" contour (joined on `insee_code = code_insee`) wins over the graph deduction | `commune_layer_deductions` CTE, priority 1 |
| Same-table guard | Movement edges restricted to the rows of the same entity table (`movement_edges_same_table`): the primary deduction never crosses entity tables | `movement_edges_same_table` |
| Graph deduction | Transitive closure of the same-table edges; single reachable contour → its contour (`deduced_same_code` when the INSEE code matches, `deduced` otherwise); several → their union (`deduced_union`) | `reachable_same_table` + `graph_deductions_same_table` CTEs, priority 2 |
| Cross-table fallback | A row with **no successor at all** within its own entity table (the entity left the table — overseas status change) is deduced from the unrestricted graph, same result rules | `fallback_rows` + `reachable_all_edges` + `graph_deductions_all_edges` CTEs, priority 3 |
| Row update | `COALESCE(deduced.geometry, t.geometry)` on a LEFT JOIN by `uri` — matched rows only, every row of the step-08 outputs is preserved; `geometry_source` records the deduction on the filled rows | export query |
| Registry | The six `insee_*` entries are replaced by the 09 outputs (same columns) | `current_stored_data.replace_data` |
| Coverage report | Every historical row gets its contour source recorded (`deduced_same_code`/`deduced`/`deduced_union`/`adminexpress_associee_ou_deleguee`/`none`) in `historical_geometry_coverage.csv`; never fails the run | `write_historical_geometry_coverage_report` |

### Inputs / Outputs / Dependencies

| | Detail |
|---|---|
| **Inputs** | Step-08 registry entries (`insee_*`, GeoParquet), step-06 entry `adminexpress_communes_associees_ou_deleguees` (GeoParquet) |
| **Outputs** | `<work>/09_processing/{departements,collectivites_outremer,districts,circonscriptions,arrondissements_municipaux,communes}.parquet`, `<work>/09_processing/historical_geometry_coverage.csv` |
| **Dependencies** | DuckDB + spatial extension (`ST_Union_Agg`, `ST_IsValid`), `igraph` (event graph) |

### Detailed behaviour

```mermaid
flowchart TD
    A[build the event graph over the<br/>six step-08 tables] --> B[register the graph edges<br/>in a temporary table,<br/>+ a same-table-restricted subset]
    B --> C[deduction CTE:<br/>1. layer contour for the communes<br/>2. same-table transitive closure<br/>3. unrestricted-graph fallback<br/>for the rows with no same-table successor]
    C --> D[validity check<br/>ST_IsValid, warning only]
    D --> E[per table: LEFT JOIN by uri,<br/>COALESCE geometry + geometry_source]
    E --> F[COPY TO 09_processing/&lt;entity&gt;.parquet<br/>+ registry replace]
    F --> G[write historical_geometry_coverage.csv<br/>+ log summary]
```

## 3. Technical level

### Change the behaviour

- Add another internal contour source for the historical rows: extend the
  deduction CTE in `_deduce_historical_geometries` (a new CTE with its own
  `priority` — the lowest priority wins per `uri` through the `QUALIFY`).
- Change the accepted reachable-row multiplicity (e.g. refuse the unions):
  the `graph_deductions_same_table` / `graph_deductions_all_edges` CTEs.
- Change the transitive closure (depth, direction): the
  `reachable_same_table` / `reachable_all_edges` recursive CTEs (the `UNION`
  semantics deduplicate the reached pairs, so cycles terminate the
  recursion).
- Change which rows the cross-table fallback applies to: the `fallback_rows`
  CTE (the historical rows with no successor in their own entity table).
- Change the graph scope (which tables feed the graph, which columns are
  kept): `HISTORICAL_GEOMETRY_REGISTRY_KEYS` and `GRAPH_KEEP_COLUMNS`.

### Test the change

```bash
poetry run ruff check . && poetry run pyright
# Full run (COG sources offline):
poetry run geo_data_collector collect \
    --acquisition-config-file config/config-acquisition.yaml \
    --exceptions-handler-config-file config/config-exceptions-handler.yaml \
    --working-directory /tmp/test-hist --overwrite-working-directory \
    --offline-sources insee,laposte,adminexpress --offline-data-directory data
# Then check the historical coverage:
python -c "
import duckdb
con = duckdb.connect(); con.load_extension('spatial')
for entity in ['departements', 'collectivites_outremer', 'districts', 'circonscriptions', 'arrondissements_municipaux', 'communes']:
    r = con.execute(f\"SELECT count(*) FILTER (WHERE end_date IS NOT NULL), count(geometry) FILTER (WHERE end_date IS NOT NULL), count(*) FILTER (WHERE end_date IS NOT NULL AND NOT ST_IsValid(geometry)) FROM '/tmp/test-hist/09_processing/{entity}.parquet'\").fetchone()
    print(entity, 'historical:', r[0], 'with geometry:', r[1], 'invalid:', r[2])
"
# And the coverage report (entities still without contour):
awk -F, '$5 == \"none\"' /tmp/test-hist/09_processing/historical_geometry_coverage.csv
```

### Update the documentation

1. Deduction rules and business rules of this card.
2. Docstring of `merge_historical_geometries` (rendered in the
   [processings API](../../reference/processings.md)).
3. [Graph API](../../reference/graph.md) and
   [methodology](../../explanation/methodology.md) when the graph scope
   changes.
