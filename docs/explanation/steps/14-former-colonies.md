# Step 14 — Approximate the former-colonies contours

!!! abstract "Summary"
    Builds an **approximate but documented** contour for 54 historical
    rows of `collectivites_outremer` left without geometry — the former
    French colonies and concessions (AOF, AEF, Indochine, Extrême-Orient,
    Océan Indien, Pacifique, Amériques), 1943-01-01 → 2011-03-31 — the only ones left
    in the chain after the step-16 backfill of the Morocco/Tunisia/Algeria
    partitions. Data-driven from the curated spec
    `config/external/former_colonies/entites.csv` (one row per chain row:
    identity, family, territory, builder and builder parameters, source,
    confidence, review flag, notes) with **eleven builders** grouped by
    territory: ADM0 copies, the AOF 1932-1947 partition (CShapes spans +
    validated hole assignment), the repaired Vietnam trio, the Comores ∪
    Mayotte union, the French India shapes (+ the Chandernagor circle),
    the French-Cameroons variant, the Fezzan polygon, the OSM GTW districts,
    the user Shanghai quadrilateral and the unions of current contours for
    the territories that are still French. Every entity carries its
    `geometry_source`, its confidence and its `needs_review` flag. The
    33 rows of former colonies were validated in the review IHM (33/33,
    final 2026-12-23T21:22:20): those decisions are read back and carried in
    the `validated` column, so step 16 never asks for them again. The 21 rows
    added on 2027-01-01 have no such decision. The output is registered as the
    `former_colonies_1943_2007` partition consumed by step 16, which
    backfills it into the chain right after. It **never fails the run**: a
    territory failure skips that entity (logged, listed in the coverage
    CSV and the rapport) and the others are still written.

## 1. Methodological level

### Goal

Steps 07–09 deduce the contours of the historical rows from internal data
only; the 33 rows of former colonies and concessions have no successor in
the COG (they disappeared with the independences) and are not covered by
the Admin Express layer, so they keep a NULL geometry. Another 21 rows are
earlier statuses of territories that are still French (La Réunion, Guadeloupe,
the Polynesian archipelagos…) plus Madagascar: their contours are composed
from the current ones. Steps 11–13 already
approximate the Morocco/Tunisia/Algeria entities — backfilled into the
chain by step 16 — and step 14 is the
fourth add-on deliverable: it **approximates** these 54 contours
from documented external sources — an approximation is **documented, never
invented** — so the chain maps the former overseas territories of the
French union alongside the deduced metropolitan ones, with an explicit
approximate provenance (`external_approx_*`) and a review flag wherever
the source is rough or user-arbitrated.

### Why this step

The methodology is the one inherited from add-ons 10–13, with three
decisions specific to this step:

1. **One step, one registry key, one partition.** The 54 rows span seven
   families and eleven very different construction methods; splitting them
   into six family steps would multiply the registry keys and the
   never-fail blocks for no consumer benefit — step 16 is already
   generic per partition key. The step is autonomous (the
   `protectorate_partition` engine is untouched, the SQL helpers are local
   copies) with never-fail **internal** per territory.
2. **A curated spec as the single machine source.** `entites.csv` carries
   the identity (INSEE code, label, period), the classification (family,
   territory), the builder and its parameters, and the provenance
   (source, confidence, review flag, approximation notes) of every row.
   The module is a data-driven dispatch over that spec: adding an entity
   is a spec row (+ an asset when the construction needs one), no code
   change. The spec was built and validated through the dedicated review
   IHM (port 5003, sidecar
   `config/external/former_colonies/former_colonies_review.json`): 33/33
   entities + 6 arbitraries validated, seven entities corrected after an
   IHM rejection (« il est sans doute possible de trouver un contour
   approximatif »).
3. **The merge is always the last step.** Step 14 produces the partition,
   step 16 backfills it into the chain — the step numbering follows the
   execution order, and a new partition inserted later takes the next
   number and pushes the merge down a rank (exactly what happened when
   the foreign-territories partition took step 15 and pushed this merge
   to 16 — a docs-and-wiring-only change).

### The eleven builders

| Builder | Rows | Method | Source |
|---|---:|---|---|
| `adm0_copy` | 21 | The current geoBoundaries ADM0 boundary as-is (borders unchanged since the independences — no computation) | geoBoundaries (ODbL) |
| `cshapes_partition_1943` | 3 | AOF partition of 1932-1947: modern ADM0 ∪ (CShapes 2.1 span 1932-1947 ∩ Burkina Faso ADM0) + the hole fragments of the validated IHM assignment (vendorized asset — the assignment rule of the prototype is not reproducible in code, the validated assignment is frozen). Upper Volta did not exist in 1943 — its territory was split between the three spans | CShapes 2.1 (CC BY-NC-SA 4.0) + geoBoundaries BFA ADM0 |
| `hb_trio_repair` | 3 | The Tonkin / Annam / Cochin China trio of historical-basemaps `world_1945` clipped to the modern Vietnam ADM0; the residual fragments (the parts of Vietnam outside the trio — holes and overlaps of the independently drawn polygons) re-assigned to the nearest polygon, ties broken by the source-file order (the `ordre` asset property), then unioned per polygon | historical-basemaps (GPL-3.0) + geoBoundaries VNM ADM0 |
| `adm0_union_mayotte` | 1 | COM ADM0 ∪ MYT ADM0 — the Comores 1943-1975 including Mayotte | geoBoundaries (ODbL) |
| `union_forms` | 1 | Union of the named geoBoundaries India shapes — the French India settlements (the ADM1 « Puducherry » shape aggregates the 4 remaining enclaves) | geoBoundaries IND ADM1 |
| `union_forms_plus_cercle` | 1 | The same union plus a 2 km-radius circle standing for Chandernagor — no reliable source found (the geoBoundaries IND ADM0/ADM2 document the absence of any Chandernagor boundary shape): the circle is centred on the OSM node of the former city, a documented approximation (IHM arbitrage) | geoBoundaries IND ADM1 + OpenStreetMap node 1672312671 |
| `cmr_variant` | 1 | CMR ADM0 − the North-West and South-West regions (the ex-British Southern Cameroons) — the French Cameroons alone, user-arbitrated variant b | geoBoundaries CMR ADM0 + ADM1 |
| `historical_polygon` | 1 | The « Fezzan (Frech Lybia) » polygon of `world_1945` (coarse 1945 boundary — IHM arbitrage) | historical-basemaps (GPL-3.0) |
| `osm_districts_union` | 1 | The OSM `admin_level=6` districts of Zhanjiang (Chikan, Xiashan, Potou, Mazhang) merged and clipped to the Natural Earth 10 m land mask — Kouang-Tchéou-Wan (IHM arbitrage, validated construction) | OpenStreetMap (ODbL) + Natural Earth (public domain) |
| `user_polygon` | 1 | The 20-vertex quadrilateral provided by the user — the French concession of Shanghai (the four main arteries of its 1914-1943 perimeter) | user-provided |
| `chain_union` | 20 | Union of the current contours listed in `parametres.pieces` (registry key → INSEE codes). Each piece is the active Admin Express contour of step 07, otherwise the single valid exact OSM candidate of step 08. If one piece is missing, the entity is skipped: a truncated contour is never written | Admin Express, OpenStreetMap (ODbL) |

The `chain_union` rows without reservation (`needs_review` = non) are the
territories whose extent did not change. Five rows keep a reservation: New
Caledonia before 1961 (with or without Wallis-et-Futuna), and the two « Îles de
l'océan Indien » and two southern rows, whose exact composition is uncertain
(Terre Adélie has no validated contour and is left out). OSM contours of
scattered islands include territorial waters.

### The equivalences (54 rows)

One row per chain row to fill, ordered by family. The period mirrors the
chain exactly (the spec is the mirror of the chain rows — the invariant
step 16 relies on): reused codes (98204, 98206, 98207, 98402, 98406,
98501) carry **adjacent non-overlapping periods**.

| Code | Period | Historical label | Family | Builder | geometry_source | Confiance | needs_review |
|---|---|---|---|---|---|---|---|
| 98201 | 1943-01-01 → 1960-11-28 | Mauritanie | aof | `adm0_copy` | `external_approx_mauritania` | high | non |
| 98202 | 1943-01-01 → 1960-06-22 | Sénégal et circonscription de Dakar | aof | `adm0_copy` | `external_approx_senegal` | high | non |
| 98203 | 1943-01-01 → 1958-10-02 | Guinée française | aof | `adm0_copy` | `external_approx_guinea` | high | non |
| 98204 | 1943-01-01 → 1947-09-06 | Côte d’Ivoire | aof | `cshapes_partition_1943` | `external_approx_ivory_coast` | medium | oui |
| 98204 | 1947-09-06 → 1960-08-07 | Côte d’Ivoire | aof | `adm0_copy` | `external_approx_ivory_coast` | high | non |
| 98205 | 1943-01-01 → 1960-08-01 | Dahomey | aof | `adm0_copy` | `external_approx_benin` | high | non |
| 98206 | 1943-01-01 → 1947-09-06 | Soudan français | aof | `cshapes_partition_1943` | `external_approx_mali` | medium | oui |
| 98206 | 1947-09-06 → 1960-06-22 | Soudan français | aof | `adm0_copy` | `external_approx_mali` | high | non |
| 98207 | 1943-01-01 → 1947-09-06 | Niger | aof | `cshapes_partition_1943` | `external_approx_niger` | medium | oui |
| 98207 | 1947-09-06 → 1960-08-03 | Niger | aof | `adm0_copy` | `external_approx_niger` | high | non |
| 98208 | 1943-01-01 → 1960-04-27 | Togo | aof | `adm0_copy` | `external_approx_togo` | high | non |
| 98209 | 1947-09-06 → 1960-08-05 | Haute-Volta | aof | `adm0_copy` | `external_approx_burkina_faso` | high | non |
| 98301 | 1943-01-01 → 1960-08-17 | Gabon | aef | `adm0_copy` | `external_approx_gabon` | high | non |
| 98302 | 1943-01-01 → 1960-08-15 | Moyen Congo | aef | `adm0_copy` | `external_approx_congo` | high | non |
| 98303 | 1943-01-01 → 1960-08-13 | Oubangui-Chari | aef | `adm0_copy` | `external_approx_central_african_republic` | high | non |
| 98304 | 1943-01-01 → 1960-08-11 | Tchad | aef | `adm0_copy` | `external_approx_chad` | high | non |
| 98305 | 1943-01-01 → 1961-10-01 | Cameroun | aef | `cmr_variant` | `external_approx_french_cameroons` | medium | oui |
| 98306 | 1943-01-01 → 1951-12-24 | Territoire du Fezzan | aef | `historical_polygon` | `external_approx_fezzan` | medium | oui |
| 98502 | 1943-01-01 → 1954-07-20 | Annam | indochine | `hb_trio_repair` | `external_approx_annam` | medium | oui |
| 98503 | 1943-01-01 → 1953-11-09 | Cambodge | indochine | `adm0_copy` | `external_approx_cambodia` | high | non |
| 98504 | 1943-01-01 → 1954-07-20 | Cochinchine | indochine | `hb_trio_repair` | `external_approx_cochin_china` | medium | oui |
| 98505 | 1943-01-01 → 1953-10-22 | Laos | indochine | `adm0_copy` | `external_approx_laos` | high | non |
| 98506 | 1943-01-01 → 1954-07-20 | Tonkin | indochine | `hb_trio_repair` | `external_approx_tonkin` | medium | oui |
| 98501 | 1943-01-01 → 1950-05-02 | Établissements français de l’Inde | extreme_orient | `union_forms_plus_cercle` | `external_approx_french_india` | low | oui |
| 98501 | 1950-05-02 → 1954-11-01 | Établissements français de l’Inde | extreme_orient | `union_forms` | `external_approx_french_india` | high | non |
| 98507 | 1943-01-01 → 1946-02-28 | Kouang-Tchéou-Wan | extreme_orient | `osm_districts_union` | `external_approx_guangzhouwan` | low | oui |
| 98508 | 1943-01-01 → 1946-02-28 | Shanghaï | extreme_orient | `user_polygon` | `external_approx_french_concession_shanghai` | medium | oui |
| 98402 | 1943-01-01 → 1975-07-06 | Comores | ocean_indien | `adm0_union_mayotte` | `external_approx_comoros` | high | non |
| 98402 | 1975-07-06 → 1977-05-20 | Mayotte | ocean_indien | `adm0_copy` | `external_approx_mayotte` | high | non |
| 98406 | 1943-01-01 → 1967-07-03 | Côte française des Somalis | ocean_indien | `adm0_copy` | `external_approx_djibouti` | high | non |
| 98406 | 1967-07-03 → 1977-06-27 | Territoire français des Afars et des Issas | ocean_indien | `adm0_copy` | `external_approx_djibouti` | high | non |
| 985 | 1977-05-20 → 2007-02-23 | Mayotte | ocean_indien | `adm0_copy` | `external_approx_mayotte` | high | non |
| 98608 | 1943-01-01 → 1980-07-30 | Nouvelles-Hébrides | pacifique | `adm0_copy` | `external_approx_vanuatu` | high | non |
| 98401 | 1943-01-01 → 1960-06-26 | Madagascar | ocean_indien | `adm0_copy` | `external_approx_madagascar` | high | non |
| 98405 | 1943-01-01 → 1946-03-21 | La Réunion | ocean_indien | `chain_union` | `external_approx_reunion` | high | non |
| 98702 | 1943-01-01 → 1946-03-21 | Guadeloupe | ameriques | `chain_union` | `external_approx_guadeloupe` | high | non |
| 98703 | 1943-01-01 → 1946-03-21 | Martinique | ameriques | `chain_union` | `external_approx_martinique` | high | non |
| 98704 | 1943-01-01 → 1946-03-21 | Guyane et territoire de l’Inini | ameriques | `chain_union` | `external_approx_guyane` | high | non |
| 98701 | 1943-01-01 → 1976-07-21 | Saint-Pierre-et-Miquelon | ameriques | `chain_union` | `external_approx_saint_pierre_et_miquelon` | high | non |
| 976 | 2007-02-23 → 2011-03-31 | Mayotte | ocean_indien | `chain_union` | `external_approx_mayotte` | high | non |
| 98607 | 1961-07-31 → 1969-03-30 | Nouvelle-Calédonie | pacifique | `chain_union` | `external_approx_new_caledonia` | high | non |
| 98607 | 1943-01-01 → 1961-07-31 | Nouvelle-Calédonie | pacifique | `chain_union` | `external_approx_new_caledonia` | medium | oui |
| 98609 | 1961-07-31 → 1985-01-01 | Wallis-et-Futuna | pacifique | `chain_union` | `external_approx_wallis_and_futuna` | high | non |
| 98601 | 1943-01-01 → 1972-05-21 | Îles du Vent | pacifique | `chain_union` | `external_approx_windward_islands` | high | non |
| 98602 | 1943-01-01 → 1972-05-21 | Îles Sous-le-Vent | pacifique | `chain_union` | `external_approx_leeward_islands` | high | non |
| 98603 | 1943-01-01 → 1972-05-21 | Archipel des Gambier | pacifique | `chain_union` | `external_approx_gambier` | high | non |
| 98604 | 1943-01-01 → 1972-05-21 | Îles Australes | pacifique | `chain_union` | `external_approx_austral_islands` | high | non |
| 98605 | 1943-01-01 → 1972-05-21 | Archipel Tuamotu | pacifique | `chain_union` | `external_approx_tuamotu` | high | non |
| 98606 | 1943-01-01 → 1972-05-21 | Archipel des Marquises | pacifique | `chain_union` | `external_approx_marquesas` | high | non |
| 98403 | 1960-06-26 → 2007-02-23 | Îles Éparses de l’océan Indien | ocean_indien | `chain_union` | `external_approx_scattered_islands` | high | non |
| 98403 | 1943-01-01 → 1955-08-10 | Îles de l’océan Indien | ocean_indien | `chain_union` | `external_approx_scattered_islands` | low | oui |
| 98403 | 1955-08-10 → 1960-06-26 | Îles de l’océan Indien | ocean_indien | `chain_union` | `external_approx_scattered_islands` | low | oui |
| 98404 | 1943-01-01 → 1955-08-10 | Îles de l’océan austral | ocean_indien | `chain_union` | `external_approx_southern_islands` | low | oui |
| 98404 | 1955-08-10 → 2007-02-23 | Terres australes et antarctiques françaises | ocean_indien | `chain_union` | `external_approx_southern_islands` | low | oui |

### The IHM arbitraries

The review IHM (port 5003) recorded six arbitraries (sidecar
`arbitrages` block) — each one is a builder parameter of the spec:

| Arbitrage | Choice | Effect |
|---|---|---|
| `vietnam_98502_98504_98506` | `hb_trio_repare` | The historical-basemaps `world_1945` trio, repaired (residual fragments re-assigned) rather than a native Voronoi partition — the trio is the documented 1945 source, the repair keeps it |
| `cmr_98305` | `b` | CMR ADM0 − North-West − South-West: the French Cameroons alone (the ex-British Southern Cameroons subtracted) |
| `fezzan_98306` | `polygone_hb` | The coarse `world_1945` « Fezzan (Frech Lybia) » polygon, `needs_review` |
| `gtw_98507` | `approximation` | The OSM `admin_level=6` districts of Zhanjiang merged and clipped to the Natural Earth land mask (interactive construction validated in the IHM) |
| `shanghai_98508` | `approximation` | The 20-vertex quadrilateral provided by the user (the four main arteries of the concession perimeter) |
| `efli_98501` | `attendre_source` | The Chandernagor continental factory has no reliable boundary source (the geoBoundaries IND ADM0/ADM2 document the absence): a 2 km-radius circle on the OSM node 1672312671 of the former city, P1 only |

### Parameters and influence

The step has no user-facing parameter — every lever is the curated spec or
a code constant:

| Lever | Effect when it changes |
|---|---|
| A row of `entites.csv` | One chain row built (identity, builder, provenance) — adding an entity is a spec row (+ an asset when needed), no code change |
| The `builder` column | The construction method (the ten above) — an unknown builder raises at spec-read time |
| `parametres` (JSON) | The builder parameters (CShapes key, intersection ISO3, union list, hb polygon name, Fezzan feature name, EFLI circle) |
| `GATE_COVER_TOLERANCE_KM2` / `GATE_OVERLAP_TOLERANCE_KM2` | The Vietnam repair gates (1e-6 km² = 1 m² — the protectorate-engine tolerances); a failure skips the three Vietnam entities, never the others |
| The curated assets | The frozen constructions (CShapes spans, AOF holes, Vietnam trio order, GTW, Shanghai, Fezzan) — a missing asset skips the entities that reference it |

### Position in the process

```mermaid
flowchart LR
    E09["09 · Historical contours<br/>(54 NULL rows)"] --> E14["14 · Former-colonies<br/>geometries (this step)"]
    E10["10 · geoBoundaries download<br/>(22 former-colony countries)"] --> E14
    E14 --> E16["16 · External approx merge<br/>(backfill)"]
    E11["11 · Morocco"] --> E16
    E12["12 · Tunisia"] --> E16
    E13["13 · Algeria"] --> E16
    E16 --> OUT[(Final pipeline<br/>outputs)]
```

Step 14 runs after step 10 (the geoBoundaries tables it needs) and right
before step 16 (which backfills its partition into the chain; step 15,
the foreign-territories partition, is a standalone deliverable the merge
never consumes). Like the
other add-ons it never fails the run: `main.py`
catches a global failure, logs it, and the registry stays intact.

## 2. Functional level

### Implementation

- Entry function: [`former_colonies_geometries`](../../reference/processings.md)
  (`src/rnipp_geo_data_collector/processings/former_colonies_geometries.py`)
- Pure DuckDB spatial SQL (EPSG:4326 exchange, spheroid areas) over the
  registry boundary tables and the curated assets; the SQL helpers are
  local copies of the engine conventions — the
  `protectorate_partition` engine is untouched, no new dependency.

### Business rules

| Rule | Wording | Source |
|---|---|---|
| Spec-driven dispatch | Every chain row is built by the builder named in its spec row; a malformed spec (unknown builder, missing parameter, invalid date, duplicate (code, start_date)) raises at read time — a global failure | `_read_entities` / `_entity_from_row` |
| Chain cross-check | An entity is built only when its (code, period) row exists in `collectivites_outremer` **with a NULL geometry** (an existing contour is never overwritten); a homonymous code with a NULL geometry in `communes` / `departements` (soft guards) and a compatible period is skipped — the 98501-98508 Mayotte communes trap | `_check_chain_row` |
| Never-fail per territory | A missing table or asset, a shape not found, a failed gate or any unexpected error skips the entity (`_EntitySkip` logged, listed in the coverage CSV and the rapport); the other territories are still written | the build loop |
| Global failure raises | An unreadable spec or a missing chain target table raises — `main.py` logs it, the run continues, nothing is written, the registry stays intact | `_load_chain_tables` |
| Vietnam gates | The union of the three repaired polygons must cover the Vietnam ADM0 within 1e-6 km² and no two polygons may overlap beyond 1e-6 km² (measured 0.000000 km² / 0.000000 km² — they hold by construction and are re-measured as a safety net); a failure skips the three entities | `_compute_vietnam_repair` |
| Documented overlaps, not gates | The inherited AOF P1 overlaps (CIV ∩ MLI ≈ 356 km², MLI ∩ NER ≈ 431 km² — artefacts of the modern geoBoundaries ADM0 already present in the validated P2 rows) are **documented in the rapport, never a skip gate** | `rapport.md` |
| Registry last, atomically | The `former_colonies_1943_2007` key is added last; with 0 entity written there is no output and the registry stays intact | the entry point |

### Inputs / Outputs / Dependencies

| | Detail |
|---|---|
| **Inputs** | Step-09 registry entries `insee_collectivites_outremer` (required — the backfill target) and `insee_communes` / `insee_departements` (soft guards); step-10 entries `geoboundaries_<iso3>_adm0` (21 countries) + `geoboundaries_cmr_adm1` + `geoboundaries_ind_adm1` (optional — a missing one skips the entities that need it); the curated spec + assets of `config/external/former_colonies/` |
| **Outputs** | `<work>/14_processing/anciennes_colonies_1943_2007.parquet` (slim GeoParquet: `insee_code`, `label`, `start_date`, `end_date`, `geometry_source`, `needs_review`, `validated`, `notes`, `geometry` — step 16 only reads the join columns), `.geojson` (final visual re-read), `former_colonies_coverage.csv` (one row per spec row: status, reason, area), `rapport.md` (methods, sources and licences, per-family tables, gates, documented overlaps); `apercu.png` skipped (matplotlib absent — known behaviour) |
| **Dependencies** | DuckDB + spatial extension, `InfoCurrentStoredData`, `GeoParquetFileMetadata` |

### Detailed behaviour

```mermaid
flowchart TD
    A[read the spec entites.csv<br/>validate every row] --> B[chain cross-check:<br/>eligible entities only]
    B --> C[load the shared inputs:<br/>curated assets, ADM0/ADM1 tables<br/>never-fail loading]
    C --> D[shared computations:<br/>AOF slivers,<br/>Vietnam repair + gates]
    D --> E[per-entity build loop:<br/>the eleven builders,<br/>never-fail per territory]
    E --> F{any entity written?}
    F -- no --> G[no output,<br/>registry intact]
    F -- yes --> H[write parquet + geojson<br/>+ coverage CSV + rapport.md]
    H --> I[register former_colonies_1943_2007<br/>last and atomically]
```

## 3. Technical level

### Change the behaviour

- Add or correct an entity: edit `config/external/former_colonies/entites.csv`
  (+ a curated asset when the construction needs one); the spec is the
  single machine source — no code change for a new entity built by an
  existing builder.
- Add a builder: a new branch of `_build_entity_geometry` + its name in
  `BUILDERS` (+ its method line in `BUILDER_METHODS` for the rapport).
- Change a gate tolerance: `GATE_COVER_TOLERANCE_KM2` /
  `GATE_OVERLAP_TOLERANCE_KM2` (keep the 1e-6 km² = 1 m² convention — the
  protectorate-engine tolerances).
- Change the chain guard: `_check_chain_row` (keep the `geometry IS NULL`
  condition — it is the never-overwrite guarantee).

### Test the change

```bash
poetry run ruff check . && poetry run pyright
# Full run (the step never fails the run), then check the partition:
python -c "
import duckdb
con = duckdb.connect(); con.load_extension('spatial')
rows = con.execute(\"SELECT geometry_source, count(*) FROM '/tmp/test-hist/14_processing/anciennes_colonies_1943_2007.parquet' GROUP BY 1 ORDER BY 1\").fetchall()
print(rows)
"
# And the coverage report (skipped entities and reasons):
cat /tmp/test-hist/14_processing/former_colonies_coverage.csv
```

### Update the documentation

1. This card (the builder table, the equivalences, the arbitraries) and
   the spec header when the construction changes.
2. Docstring of `former_colonies_geometries` (rendered in the
   [processings API](../../reference/processings.md)).
3. The step 16 card when the partition contract (columns, registry key,
   periods) changes.

## Sources and licences

| Source | Used for | Licence |
|---|---|---|
| [geoBoundaries](https://www.geoboundaries.org) (step 10) — 21 former-colony countries ADM0 + CMR ADM1 + IND ADM1 | Current boundaries (copies, unions, retranchements, rognages) | ODbL — special mentions: MYT CC BY, IND ADM1 CC BY 2.5 IN, DJI public domain |
| [CShapes 2.1](https://www.harvard.edu/) (curated spans + holes assets) | AOF partition 1932-1947 (Upper Volta split) | CC BY-NC-SA 4.0 — citation Schvitz et al. 2022 |
| [aourednik/historical-basemaps](https://github.com/aourednik/historical-basemaps) — `world_1945` | Vietnam trio (repaired), Fezzan | GPL-3.0 |
| OpenStreetMap (Zhanjiang `admin_level=6` districts, Chandernagor node 1672312671) + [Natural Earth](https://www.naturalearthdata.com/) 10 m (land mask) | Kouang-Tchéou-Wan (98507), EFLI circle | ODbL © OpenStreetMap contributors / public domain |
| Quadrilateral provided by the user | French concession of Shanghai (98508) | provided for this repository |
| Review IHM validation (sidecar `former_colonies_review.json`, final 2026-12-23T21:22:20) | Assignments, arbitraries and approximations of the 33 entities | — |