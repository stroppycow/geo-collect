# Graph API

Module `rnipp_geo_data_collector.graph`: the event graph shared by steps
03, 04, 05 and 09.

::: rnipp_geo_data_collector.graph.graph_event

## Role in the pipeline

```mermaid
flowchart LR
    T1[insee_departements] --> G
    T2[insee_communes +<br/>departements + COM] --> G
    T3[insee_communes +<br/>arrondissements] --> G
    T4[step-08 outputs<br/>GeoParquet, event<br/>columns only] --> G
    G["build_history_graph_of_geo_entities<br/>(directed igraph)"]
    G --> E03[03 · Metropolitan France]
    G --> E04[04 · Typology]
    G --> E05[05 · Postal codes]
    G --> E09[09 · Historical contours]
```

The graph is directed: dated edges link every entity to its start and end
events. Any historical question ("who existed when", "who descends from
whom") becomes a graph traversal. See the
[technical architecture](../explanation/architecture.md).
