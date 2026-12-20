# Technical architecture

This page answers the developer's question: **how is the code organised,
what are the data flows and dependencies?**

## Module overview

```mermaid
flowchart TB
    CLI[cli.py<br/>Typer] --> MAIN[main.py<br/>collect_geo_data]
    CLI --> CACHE[cache/<br/>cache_raw_data<br/>restore_cache]
    MAIN --> ACQ[acquisition/]
    MAIN --> PROC[processings/]
    PROC --> GRAPH[graph/graph_event.py]
    ACQ --> CHECKS_INSEE[suppliers/insee/checks/<br/>17 checks]
    ACQ --> CHECKS_LAPOSTE[suppliers/laposte/checks/<br/>6 checks]
    ACQ --> CHECKS_IGN[suppliers/adminexpress/checks/<br/>5 checks]
    ACQ --> CONFIG[config.py<br/>pydantic]
    UTILS[utils/<br/>duckdb, logging] --> MAIN
    UTILS --> CACHE
    CACHE --> S3[(S3 / local<br/>destination)]
    META[metadata.py<br/>InfoCurrentStoredData] --> MAIN
    META --> PROC
    subgraph DuckDB
        V[(SQL views)]
    end
    ACQ --> V
    PROC --> V
```

## Role of each module

| Module | Responsibility |
|---|---|
| `cli.py` | Typer boundary: `collect` options → `main.collect_geo_data`; `cache`/`restore` options → `cache.cache_raw_data` / `cache.restore_cache` |
| `main.py` | Pipeline orchestration, working directory management, offline raw-directory resolution (canonical and pipeline layouts), clean connection shutdown |
| `cache/` | Export of the raw data of the last computation (raw directories of the acquisition sources) to a local folder or S3 in the canonical offline layout, and restoration of such a cache, with replacement confirmation |
| `acquisition/config.py` | pydantic models `AcquisitionConfig` / `ErrorHandlerConfig` + YAML/JSON loading |
| `acquisition/suppliers/{insee,laposte,adminexpress}/requests.py` | HTTP/SPARQL/catalog requests per entity type, raw file writing (CSV / GeoParquet) |
| `acquisition/suppliers/{insee,laposte,adminexpress}/checks/` | Post-download quality checks (`Check*` classes) |
| `processings/` | The nine pipeline steps (`download_*`, `*_correction`, `communes_typology`, `postal_codes_merge`, `adminexpress_geometry_merge`, `osm_geometry_merge`, `historical_geometries_merge`) |
| `graph/graph_event.py` | `igraph` event graph built from the DuckDB views |
| `metadata.py` | Registry of loaded data (`InfoCurrentStoredData`) and column typing (`ColumnDataType`) |
| `utils/duckdb.py` | DuckDB connection setup (ICU/JSON/spatial extensions, memory/thread limits) |

## Data flow of a run

```mermaid
sequenceDiagram
    participant U as User
    participant C as CLI (Typer)
    participant M as collect_geo_data
    participant D as DuckDB
    participant F as File system
    U->>C: geo_data_collector collect --acquisition-config-file ...
    C->>M: typed options
    M->>F: working directory creation
    M->>D: init (extensions, threads, limits)
    loop Steps 01 to 09
        M->>F: read config / write CSV or GeoParquet + registry
        M->>D: SQL views + check queries
        D-->>M: results (anomalous row = failure)
    end
    M->>D: close
    M-->>U: return code 0 or explicit error
```

## Design invariants

1. **Fail loudly**: a failing quality check stops the pipeline with a full
   error message (entity URI, row, violated rule).
2. **Central registry**: every loaded dataset is declared in
   `InfoCurrentStoredData` with its metadata (path, typed columns);
   downstream steps only read this registry.
3. **Queries in templates**: SQL lives in `.mustashe.sql` files rendered by
   pystache — never SQL concatenated in Python.
4. **A single graph**: steps 03, 04, 05 and 09 build the event graph through
   the same function
   [`build_history_graph_of_geo_entities`](../reference/graph.md).
5. **GeoParquet stays GeoParquet**: the Admin Express COG layers (step 06)
   are downloaded, corrected and checked as GeoParquet files — the DuckDB
   spatial extension types the `geometrie` column as `GEOMETRY` end to end.

## Documentation / code correspondence

The documentation is tied to the code through mkdocstrings: the
[reference](../reference/acquisition.md) pages embed Python objects
directly (`::: rnipp_geo_data_collector...`). Updating a docstring therefore
propagates automatically to the site; step cards describe business rules and
link to the reference.
