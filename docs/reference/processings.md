# Processings API

Module `rnipp_geo_data_collector.processings`: the pipeline steps (steps
10–16 are the add-on deliverables: the shared geoBoundaries download, the
Morocco, Tunisia and Algeria partitions, the former-colonies partition,
the foreign-territories partition and the backfill of the chain tables
from the backfillable partition contours). Each function is
documented by its step card.

| Function | Card |
|---|---|
| `download_cog_data` | [01 — Download the INSEE COG](../explanation/steps/01-download-insee-cog.md) |
| `download_laposte_data` | [02 — Download LaPoste Hexasmal](../explanation/steps/02-download-laposte.md) |
| `correct_metropolitan_france_dummy` | [03 — Metropolitan France correction](../explanation/steps/03-metropolitan-france-correction.md) |
| `typologize_communes` | [04 — Communes typology](../explanation/steps/04-communes-typology.md) |
| `merge_postal_codes` | [05 — Postal codes merge](../explanation/steps/05-postal-codes-merge.md) |
| `download_adminexpress_data` | [06 — Download Admin Express COG](../explanation/steps/06-download-adminexpress-cog.md) |
| `merge_adminexpress_geometry` | [07 — Merge Admin Express geometries](../explanation/steps/07-adminexpress-geometry-merge.md) |
| `merge_osm_geometry` | [08 — Fill missing contours from OpenStreetMap](../explanation/steps/08-osm-geometry-fill.md) |
| `acquire_osm_candidates` | [08 — Fill missing contours from OpenStreetMap](../explanation/steps/08-osm-geometry-fill.md) (candidate pipeline) |
| `merge_historical_geometries` | [09 — Deduce the historical contours](../explanation/steps/09-historical-geometries.md) |
| `download_geoboundaries_data` | [10 — Download geoBoundaries boundaries](../explanation/steps/10-download-geoboundaries.md) |
| `morocco_protectorate_geometries` | [11 — Approximate the Morocco protectorate contours](../explanation/steps/11-morocco-protectorate.md) |
| `tunisia_protectorate_geometries` | [12 — Approximate the Tunisia protectorate contours](../explanation/steps/12-tunisia-protectorate.md) |
| `algeria_departments_geometries` | [13 — Approximate the Algeria departments contours](../explanation/steps/13-algeria-departments.md) |
| `former_colonies_geometries` | [14 — Approximate the former-colonies contours](../explanation/steps/14-former-colonies.md) |
| `foreign_territories_geometries` | [15 — Approximate the foreign-territories contours](../explanation/steps/15-foreign-territories.md) |
| `merge_external_approx_geometries` | [16 — Merge the external approximate geometries into the chain](../explanation/steps/16-external-approx-merge.md) |

## Download

::: rnipp_geo_data_collector.processings.download_cog_data

::: rnipp_geo_data_collector.processings.download_laposte_data

::: rnipp_geo_data_collector.processings.download_adminexpress_data

::: rnipp_geo_data_collector.processings.download_geoboundaries_data

## Enrichment

::: rnipp_geo_data_collector.processings.metropolitan_france_dummy_correction

::: rnipp_geo_data_collector.processings.communes_typology

::: rnipp_geo_data_collector.processings.postal_codes_merge

::: rnipp_geo_data_collector.processings.adminexpress_geometry_merge

::: rnipp_geo_data_collector.processings.osm_geometry_merge

::: rnipp_geo_data_collector.processings.historical_geometries_merge

::: rnipp_geo_data_collector.processings.morocco_protectorate_geometries

::: rnipp_geo_data_collector.processings.tunisia_protectorate_geometries

::: rnipp_geo_data_collector.processings.algeria_departments_geometries

::: rnipp_geo_data_collector.processings.former_colonies_geometries

::: rnipp_geo_data_collector.processings.foreign_territories_geometries

::: rnipp_geo_data_collector.processings.merge_external_approx_geometries

## Acquisition support (OSM steps)

::: rnipp_geo_data_collector.processings.osm_candidates.acquire_osm_candidates

::: rnipp_geo_data_collector.processings.frugal_http

::: rnipp_geo_data_collector.processings.qlever_fallback
