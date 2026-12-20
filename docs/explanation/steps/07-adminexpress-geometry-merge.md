# Step 07 — Merge Admin Express COG geometries

!!! abstract "Summary"
    Left-joins the current IGN **Admin Express COG** contours (step 06) to
    the historized INSEE COG entities (steps 01–05) on the INSEE geographic
    code, and produces one enriched **GeoParquet** file per entity type —
    departements, collectivites_outremer, districts, circonscriptions,
    arrondissements_municipaux, communes — with two trailing columns:
    `geometry` (`GEOMETRY('OGC:CRS84')`, NULL when no contour matches) and
    `geometry_source` (`adminexpress` when a contour matches, NULL
    otherwise).

## 1. Methodological level

### Goal

Give every COG entity of the pipeline a current contour when one exists.
Steps 01–05 produce the *semantic* history (codes, labels, validity
periods); step 06 downloads the *cartographic* counterpart. This step
reconciles the two into the final enriched tables.

### Why a LEFT JOIN on the INSEE code

The COG tables are **historized** while Admin Express COG is a **current
snapshot**: an IGN contour can only describe the currently valid state of a
geographic code. The join therefore:

- keeps **every** COG row, historical or current (LEFT JOIN) — nothing is
  filtered out, and rows without a match get a `NULL` geometry;
- matches only the **currently valid** COG rows (`end_date IS NULL`) to the
  Admin Express layer rows, on equality of the INSEE geographic code
  (`insee_code` = `code_insee`). A code is unique within an Admin Express
  layer (checked in step 06) and can have at most one currently valid COG
  row (overlap checks in step 01), so the join is 1:1 on active rows.

Consequently, a historical COG row never inherits the geometry of its code's
current incarnation — the contour describes the current entity, not the
historical one.

### Layer mapping

| COG table (registry key) | Admin Express layer | Expected unmatched active rows |
|---|---|---|
| `insee_departements` | `adminexpress_departements` | none (96 metropolitan + 5 DROM) |
| `insee_collectivites_outremer` | `adminexpress_collectivites_territoriales` | COM without IGN contours: TAAF (984), Wallis-et-Futuna (986), Polynésie française (987), Nouvelle-Calédonie (988), … |
| `insee_districts` | — (no Admin Express layer) | all (TAAF districts are not covered by Admin Express) |
| `insee_circonscriptions` | — (no Admin Express layer) | all (the Wallis-et-Futuna territorial constituencies are not covered by Admin Express) |
| `insee_arrondissements_municipaux` | `adminexpress_arrondissements_municipaux` | none |
| `insee_communes` | `adminexpress_communes` | communes of Polynésie française (987) and Nouvelle-Calédonie (988), and the COM-level communes of Saint-Barthélemy (977) and Saint-Martin (978) |

The geometry is stored as a **native `GEOMETRY('OGC:CRS84')` column** in the
GeoParquet output (DuckDB writes the GeoParquet `geo` metadata); NULL value
= no matching contour. A trailing `geometry_source` VARCHAR column records
the provenance of each contour (`adminexpress` for a matched row, NULL when
the row has no geometry — the two columns are NULL together), so that
downstream steps and the coverage report never have to guess it.

### Position in the process

```mermaid
flowchart LR
    E05[05 · Postal codes] --> E07["07 · Geometry merge<br/>(this step)"]
    E06[06 · Admin Express COG] --> E07
    E07 --> OUT[(Enriched pipeline<br/>outputs)]
```

## 2. Functional level

### Implementation

- Entry function:
  [`merge_adminexpress_geometry`](../../reference/processings.md)
  (`src/rnipp_geo_data_collector/processings/adminexpress_geometry_merge.py`)
- Matching specifications: `GEOMETRY_MERGE_SPECS` (one entry per entity
  type: registry key, optional Admin Express registry key, output filename)
- Everything is executed in DuckDB: the COG tables are imported with
  `GeoCSVFileMetadata.get_duckdb_sql_import_query`, the Admin Express layers
  with `GeoParquetFileMetadata.get_duckdb_sql_import_query`, the LEFT JOIN is
  a plain SQL query exported with `COPY (... ) TO '<parquet>' (FORMAT
  PARQUET)`.

### Business rules

| Rule | Wording | Source |
|---|---|---|
| Row preservation | Every COG row (historical or current) is written to the output | LEFT JOIN on the COG side |
| Match condition | `cog.end_date IS NULL AND cog.insee_code = ae.code_insee` | `_merge_entity_geometry` |
| Geometry column | Trailing `geometry` column, native `GEOMETRY('OGC:CRS84')`, NULL when unmatched | `GeometryColumnDataType(name="geometry")` |
| Source column | Trailing `geometry_source` VARCHAR column: `adminexpress` for a matched row, NULL otherwise (NULL together with the geometry) | `StringColumnDataType(name="geometry_source")` |
| No Admin Express layer | When `adminexpress_registry_key` is `None` (districts, circonscriptions), all geometries and sources are `NULL` | `_merge_entity_geometry` |
| Registry | Each output file replaces its `insee_*` registry entry, as `GeoParquetFileMetadata` with the original columns + `geometry` + `geometry_source` | `current_stored_data.replace_data` |
| All-NULL geometry caveat | When no row has a geometry (districts, circonscriptions), Parquet cannot carry the `GEOMETRY` logical type: the column reads back as `BLOB` and must be cast (`CAST(geometry AS GEOMETRY)`) before spatial use | Parquet writer limitation |

### Inputs / Outputs / Dependencies

| | Detail |
|---|---|
| **Inputs** | Registry entries `insee_departements`, `insee_collectivites_outremer`, `insee_districts`, `insee_circonscriptions`, `insee_arrondissements_municipaux`, `insee_communes` (CSV) and `adminexpress_departements`, `adminexpress_collectivites_territoriales`, `adminexpress_arrondissements_municipaux`, `adminexpress_communes` (GeoParquet) |
| **Outputs** | `<work>/07_processing/{departements,collectivites_outremer,districts,circonscriptions,arrondissements_municipaux,communes}.parquet` (GeoParquet, registered as `insee_*` keys) |
| **Dependencies** | DuckDB + spatial extension (GeoParquet reading/writing), `InfoCurrentStoredData` |

### Detailed behaviour

```mermaid
sequenceDiagram
    participant M as merge_adminexpress_geometry
    participant D as DuckDB
    participant F as File system
    loop each entity in GEOMETRY_MERGE_SPECS
        M->>D: import COG CSV (typed view)
        M->>D: import Admin Express layer (code_insee, geometrie)
        M->>D: LEFT JOIN ON end_date IS NULL AND insee_code = code_insee
        M->>F: COPY (…, geometrie AS geometry, CASE … AS geometry_source) TO 07_processing/<entity>.parquet
        M->>M: log matched / unmatched counts
        M->>F: replace insee_* registry entry (GeoParquet, + geometry, geometry_source columns)
    end
```

## 3. Technical level

### Change the behaviour

- Match a new entity: add a `GeometryMergeSpec` to `GEOMETRY_MERGE_SPECS`
  (registry keys of the COG table and of the Admin Express layer, output
  filename). The COG table must expose `insee_code` and `end_date`.
- Change the match condition (e.g. match historical rows too, or use the
  `adminexpress_communes_associees_ou_deleguees` layer for communes
  déléguées/associées): adapt the `ON` clause in `_merge_entity_geometry` —
  keep the LEFT JOIN semantics so that unmatched rows survive.

### Test the change

```bash
poetry run ruff check . && poetry run pyright
poetry run geo_data_collector collect \
    --acquisition-config-file config/config-acquisition.yaml \
    --exceptions-handler-config-file config/config-exceptions-handler.yaml \
    --working-directory /tmp/test-geo --overwrite-working-directory
python -c "
import duckdb
con = duckdb.connect(); con.load_extension('spatial')
for entity in ['departements', 'collectivites_outremer', 'districts', 'circonscriptions', 'arrondissements_municipaux', 'communes']:
    r = con.execute(f\"SELECT count(*), count(geometry) FROM '/tmp/test-geo/07_processing/{entity}.parquet'\").fetchone()
    print(entity, 'rows:', r[0], 'with geometry:', r[1])
"
```

### Update the documentation

1. Layer mapping table and sequence diagram of this card.
2. Docstring of `merge_adminexpress_geometry` (rendered in the
   [processings API](../../reference/processings.md)).
3. [Architecture](../architecture.md) if the number of pipeline steps
   changes.
