# COG contour collection and validation

This document describes the implemented COG contour collection and validation
pipeline. The contour chain is deliberately split into acquisition, candidate
resolution, historical proposals, human review and validated materialisation.

## Pipeline

| Step | Responsibility | Main outputs |
|---|---|---|
| 01–07 | Existing COG, LaPoste, typology, postal and Admin Express acquisition/fusion | Enriched COG inputs and step-07 geometry snapshots |
| 08 | OSM acquisition for active rows without a step-07 contour | Raw Overpass responses + manifests + `contour_candidates_osm.parquet` |
| 09 | OpenHistoricalMap acquisition by stable IDs and bounded COG-derived searches | Raw OHM responses + manifests + `contour_candidates_ohm.parquet` |
| 10 | Shared geoBoundaries acquisition | Hashed raw releases, manifests and boundary GeoParquet tables |
| 11–14 | Morocco, Tunisia, Algeria and former-colonies approximate partitions | Candidate partitions and quality reports |
| 15 | Pays/territoires candidate normalization from CShapes, geoBoundaries, OHM/OSM and curated inputs | `foreign_territories_1943_current` candidate partition |
| 16 | Network-free assembly and automatic resolution of every candidate | `contour_candidates`, `contour_assignments`, `contour_provenance`, initial review/quality/delta reports |
| 17 | Global COG event graph and historical proposals | `historical_contour_proposals.parquet`, proposal candidates and review findings |
| External | Human review of ambiguous, incomplete, fuzzy, multiple, cross-type or historical cases | Versioned JSON decision sidecar |
| 18 | Apply valid automatic assignments and exact human decisions; export and validate | Final per-type GeoParquet, reports and `manifest.json` |

Steps 16–18 do not perform network requests. Steps 08–10 use strict offline
mode, cache-first mode, or online acquisition according to the CLI flags.
A missing cached response is recorded as an acquisition error; it never becomes
a valid contour.

## Candidate and decision contracts

`contour_candidates` contains the common fields `candidate_id`, `entity_uri`
or `source_entity_key`, `entity_type`, `cog_row_hash`, `source`, `source_id`,
`source_period`, `match_method`, `match_score`, `status`, `geometry`,
`geometry_hash`, `derivation`, `graph_path` and `review_key`, plus technical
snapshot/hash/component fields. A shared OSM/OHM relation can therefore have
one component and several entity candidates. Alternatives are never discarded
by choosing the first or best relation.

The final technical tables remain separate:

- `contour_candidates.parquet`
- `contour_assignments.parquet`
- `contour_provenance.parquet`
- `historical_contour_proposals.parquet`

A human decision is reused only when all of these still match: entity URI,
COG row hash (including the entity registry/type), candidate ID, candidate
hash and rules version. Unchanged decisions from `--previous-manifest-file`
are applied automatically; a current sidecar replaces only the same complete
binding and cannot hide a stale record. Only decisions that actually produce
a human accept/reject assignment are written as applied manifest bindings.
The sidecar is written atomically. Legacy IHM `entites` files do not contain
these bindings and are intentionally not treated as valid decisions.

```json
{
  "schema_version": 1,
  "rules_version": "cog-contours-2026-01",
  "decisions": [
    {
      "entity_uri": "http://id.insee.fr/geo/commune/...",
      "cog_row_hash": "...",
      "candidate_id": "...",
      "candidate_hash": "...",
      "rules_version": "cog-contours-2026-01",
      "decision": "accept",
      "note": "reviewed historical continuity",
      "reviewer": "name",
      "decided_at": "2026-01-01T00:00:00Z"
    }
  ]
}
```

`accept`/`validate`/`validee` and `reject`/`rejetee` are accepted as input
vocabulary; the stored normalized values are `accept` and `reject`.

## Acceptance and review rules

Automatic acceptance is limited to one active, valid, CRS84 candidate with a
complete provenance binding, compatible entity type and period, and an exact
stable matching method. A previous valid annual decision can also be reused
when every binding is unchanged. A historical partition is auto-acceptable
only when its machine-readable `gates.json` shows every blocking gate passed,
its row is not marked `needs_review`, and its specification, curated-input,
partition and quality hashes are unchanged during annual replay. Other rows
with review flags remain individually unresolved without blocking valid rows.

The following always require review unless a valid human decision is present:

- name or fuzzy matching, multiple candidates, or an incomplete geometry;
- simple INSEE-code equality for a historical entity or code reuse;
- union/division, cross-type links, ambiguous events and cycles;
- an incomplete successor frontier or a partial/anachronistic source period;
- invalid, empty, non-CRS84 geometry or incomplete provenance.

An unresolved entity remains in `review_queue.csv` with a null final geometry
and a reason. It does not block other entities. Invalid final geometry or
missing final provenance is a BLOQUANT error and prevents the final registry
from being repointed.

The historical graph records direct and terminal successor frontiers. It does
not turn `finants × commençants` products into proof or automatically union
reachable contours. Proposal candidates remain review-only and can be selected
by a human through the same hashed decision contract.

## Final deliverables

`18_processing` contains one GeoParquet per COG registry:

```text
departements.parquet
communes.parquet
arrondissements_municipaux.parquet
collectivites_outremer.parquet
districts.parquet
circonscriptions.parquet
pays.parquet
territoires.parquet
```

Each file preserves all COG rows and type-specific variables and adds:
`geometry`, `geometry_source`, `geometry_method`, `provenance_id`,
`approximation`, `source_period`, `review_status` and `review_reason`.
Every non-null geometry has source, source ID, snapshot, source hash, a
canonical binary geometry hash, method and validated review status. Null
geometries have a review status and reason.

Mandatory reports are:

- `review_queue.csv`
- `annual_delta.csv`
- `geometry_coverage.csv`
- `historical_geometry_coverage.csv`
- `quality_report.csv` with BLOQUANT/REVUE/INFO findings
- `manifest.json` with the COG snapshot/millésime, input and curated-asset
  hashes, canonical config/rules/cache/decision/candidate hashes, and output
  hashes (including the technical tables)

The manifest has no wall-clock execution timestamp. Sorted inputs, candidates,
assignments, proposals and exports make repeated offline runs reproducible.
Candidate geometry hashes are computed from DuckDB's binary geometry, and the
final export checks that hash against the exported geometry.

## Human annotation application

`geo_data_collector annotate` starts a local, standard-library HTTP server and
a vendored Leaflet frontend for the current contour review queue. It is intended
for entity-by-entity arbitration of the candidates that the resolver can still
consume, including `cog_graph` alternatives linked to historical proposals.

```bash
geo_data_collector annotate \
  --working-directory /tmp/cog-output \
  --review-file /tmp/cog-output/18_processing/contour_review.json \
  --reviewer "your-name"
# Open http://127.0.0.1:5004/
```

The default sidecar is `<working-directory>/18_processing/contour_review.json`.
Use `--prepare-only` to run the spatial preparation and print counts without
starting the server; `--host`, `--port` and `--rules-version` are configurable.
The server also accepts the SSP `/proxy/<port>/` route prefix.

Preparation reads `18_processing/review_queue.csv` (with the step-17 fallback),
`17_processing/contour_candidates.parquet` (with the step-16 fallback),
historical proposals and the small COG CSV snapshots. It never writes those
inputs. Historical proposal source IDs are not mistaken for graph candidate
IDs: only candidates whose entity key, entity URI and COG row hash match the
target are exposed, using the `graph:<proposal_id>:<source_id>` link when needed.
Proposals without an exact candidate binding remain visible but are not
arbitrable.

The UI provides search/filtering, a map, source/period/provenance details,
notes, accept/reject/clear actions and keyboard shortcuts. Large JSON responses
are gzip-compressed and simplified geometries are fetched on demand through
`/api/geometry/<item_id>`, so the initial map does not download every contour.
The only state it writes is the selected sidecar, atomically and under a server
lock. It uses the
same five-field binding as the pipeline (`entity_uri`, `cog_row_hash`,
`candidate_id`, `candidate_hash`, `rules_version`); it does not write the legacy
`entites` format. Invalid/empty geometry, incomplete provenance, stale bindings
and unsupported geometry types block acceptance. A human may explicitly
accept a period override (a note is recommended), which the resolver reports as
`human_period_override`. Rejections without notes are flagged as
`rejet_sans_note`.

After reviewing, replay step 18 with the sidecar (and optionally the previous
manifest) as shown below. Candidate tables and final GeoParquet files are not
edited by the annotation application.

## Commands

```bash
# Complete offline run using a raw-data cache
geo_data_collector collect \
  --acquisition-config-file config/config-acquisition.yaml \
  --exceptions-handler-config-file config/config-exceptions-handler.yaml \
  --working-directory /tmp/cog-output \
  --overwrite-working-directory \
  --offline \
  --offline-data-directory /path/to/raw-data

# Replay with an earlier manifest and optional new human decisions
geo_data_collector collect \
  --acquisition-config-file config/config-acquisition.yaml \
  --exceptions-handler-config-file config/config-exceptions-handler.yaml \
  --working-directory /tmp/cog-output-next \
  --overwrite-working-directory \
  --offline --offline-data-directory /path/to/raw-data \
  --contour-review-file /path/to/review.json \
  --previous-manifest-file /tmp/cog-output/18_processing/manifest.json
```

For an unchanged annual replay, omit `--contour-review-file`: valid decisions
from the previous manifest are reused automatically. Supply the sidecar only
for new or changed human arbitrations.

Use `--ohm-cache-first`, `--overpass-cache-first` or
`--geoboundaries-cache-first` for a source-specific mixed mode. Strict offline
mode disables network extension installation as well as source requests.

## Verification

```bash
python -m unittest discover -s tests -v
ruff check src tests
pyright src tests
```

The tests cover exact and ambiguous assignment, provenance binding, review
sidecars, empty caches, Ain/Isère/Rhône, missing successors, code reuse,
cross-type events, cycles, OSM alternatives, historical review and final
GeoParquet/provenance exports. Spatial integration tests skip explicitly when
the DuckDB spatial extension is unavailable; run them in the project Docker
image or with a matching spatial extension for the full acceptance run.
