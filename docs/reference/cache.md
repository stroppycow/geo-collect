# Cache API

Module `rnipp_geo_data_collector.cache`: export of the **raw data** of the
last computation (the `raw/` directories of the acquisition sources of a
`collect` run) to a local folder or an S3 bucket/prefix, in the canonical
offline layout, and restoration of such a cache back into a local directory
(so it can be fed to `collect --offline-data-directory`), with a
confirmation prompt before any replacement.

| Function | Role |
|---|---|
| `cache_raw_data` | Orchestration (push): raw-file collection, source/destination resolution, confirmation, removal and transfer |
| `restore_cache` | Orchestration (pull): cache materialisation into a local directory, same confirmation semantics |
| `parse_destination` | Destination backend selection (`s3://` URI vs local path) |

## Orchestration

::: rnipp_geo_data_collector.cache

## Local destination

::: rnipp_geo_data_collector.cache.local

## S3 destination

::: rnipp_geo_data_collector.cache.s3
