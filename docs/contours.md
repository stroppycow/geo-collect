# COG contour collection and validation

This document describes the implemented COG contour collection and validation
pipeline. The contour chain is deliberately split into acquisition, candidate
resolution, historical proposals, human review and validated materialisation.

## Pipeline

| Step | Responsibility | Main outputs |
|---|---|---|
| 01–07 | Existing COG, LaPoste, typology, postal and Admin Express acquisition/fusion | Enriched COG inputs and step-07 geometry snapshots |
| 08 | OSM acquisition for active rows without a step-07 contour, plus place nodes for the French-commune Voronoi fallback | Raw Overpass responses + manifests + `contour_candidates_osm.parquet` |
| 09 | OHM for historical foreign/non-commune entities; Admin Express exact/difference candidates and OSM-seeded Voronoi fallback for French communes | Raw OHM/Overpass responses + manifests + `contour_candidates_ohm.parquet` and `contour_candidates_french_communes.parquet` |
| 09b | Recursive Voronoi orchestration (rule R4): closes R0–R3 in memory, acquires the OSM seeds of the historical fusions still open and exports rule candidates for step 16 | `recursive_voronoi_candidates.parquet` (registry `contour_candidates_recursive_voronoi`) and `recursive_voronoi_report.csv` |
| 10 | Shared geoBoundaries acquisition | Hashed raw releases, manifests and boundary GeoParquet tables |
| 11–14 | Morocco, Tunisia, Algeria and former-colonies approximate partitions | Candidate partitions and quality reports |
| 15 | Pays/territoires candidate normalization from CShapes, geoBoundaries, OHM/OSM and curated inputs | `foreign_territories_1943_current` candidate partition |
| 16 | Network-free candidate assembly, qualified historical deductions (rules R0–R6, including the R6 department–commune unions) and automatic resolution | `contour_candidates`, `contour_assignments`, `contour_provenance`, initial review/quality/delta reports |
| 17 | Global COG event graph and proposals for the remaining unresolved frontiers | `historical_contour_proposals.parquet`, proposal candidates and review findings |
| External | Human review of ambiguous, incomplete, fuzzy, multiple, cross-type or historical cases | Versioned JSON decision sidecar |
| 18 | Apply valid automatic assignments and exact human decisions; export and validate | Final per-type GeoParquet, reports and `manifest.json` |

Steps 16–18 do not perform network requests; step 09b acquires OSM seeds only
in its orchestration phase and never inside step 16. Steps 08–10 (09b
included) use strict offline
mode, cache-first mode, or online acquisition according to the CLI flags.
The Voronoi place-seed responses use the same Overpass cache as step 08
(`08_processing/raw/` or `raw-data/overpass/`). A missing cached response is
recorded as an acquisition error; it never becomes a valid contour.

Each French-commune fusion plan sends its own place-seed Overpass query,
restricted to the bounding box of its new commune (seeds are filtered by
intersection with the target contour anyway) and carrying a single-plan cache
identity: changing or adding one plan never invalidates the other plans'
requests. Failed Overpass acquisitions are negatively cached: an error
manifest stamped with `attempted_at` suppresses the same request for
`overpass.error_retry_after_seconds` (default 24 h, 0 disables the mechanism)
instead of re-querying it on every run, and `--overpass-retry-failed` forces a
retry regardless of that delay. A recorded error is still never a geometry:
the case stays unresolved or incomplete, and the logs and reports
distinguish cache hits, recent-error skips and fresh fetches.

Overpass acquisition follows a frugal policy (the public instance banned
request bursts on 2026-12-28): requests are paced, HTTP 429 waits and retries
once, 5xx retries are bounded, connection errors and timeouts fail fast.
Request-level failures (e.g. HTTP 400) are the ones negatively cached;
endpoint-level failures are never cached — they switch to the QLever SPARQL
fallback (`qlever` configuration section, enabled by default) when one is
available, and stop the batch otherwise (circuit breaker): untried requests
get no manifest and are retried on the next run. Once the fallback takes
over, the run stays out of the Overpass endpoint for the remaining requests.
`--qlever-cache-first` is the mirror image: the cached QLever responses are
consulted after the Overpass caches and before any network access, as a
chosen read source rather than a fallback.
See the step 08 card for the fidelity caveats of the public QLever instance.

The postal enrichment canonicalises history-graph vertex order before computing
connected components. This makes `cluster_id`, CSV row order and the resulting
COG file hashes reproducible when the logical inputs are unchanged. Cache
manifests still require the exact request, target and COG hashes: a manifest
written for an older, non-deterministic COG snapshot is not silently reused.
For such an old snapshot, run once with `--overpass-cache-first` to refresh the
missing or stale Overpass responses. Cache-first fills the current run's step
cache; it does not modify the supplied offline directory. Pass that refreshed
working directory as `--offline-data-directory` on the next strict-offline run
(or export its raw files to a new cache destination) to reuse the new manifests.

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
Changing a proposal's `candidate_ids` changes its stable proposal ID; decisions
bound to a removed `cog_graph` clone therefore remain stale and must be replaced
by a decision for the direct source candidate, never reused silently.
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

## Historical French commune candidates

OHM acquisition does not target `insee_communes`: former French communes are
handled by Admin Express first, while OHM remains available for former pays,
territoires and other non-commune historical entities. For each qualified
one-to-many commune fusion, the step-09 French-commune candidate builder:

1. uses a unique, valid Admin Express associated/delegated contour when its
   INSEE code, parent code, normalized label and temporal binding match;
2. when exactly one old contour is missing, derives it as the new Admin Express
   commune minus the union of the other associated contours, provided the
   result is valid and covered by the new contour;
3. only when those exact methods cannot determine every old contour, acquires
   or reuses cached OSM `place=city|town|village|hamlet|quarter` nodes as
   Voronoi
   seeds — one Overpass query per fusion plan, restricted to the envelope of
   the new commune and cached under a single-plan identity, so changing one
   plan never invalidates the other plans' requests. Cells are computed in a
   metric UTM CRS and clipped again to the new commune in CRS84. Non-polygonal
   boundary artifacts are removed with `ST_CollectionExtract(..., 3)` without
   simplifying the polygon vertices. Four bounding-box corners are assigned to
   the nearest natural seed as computational coverage anchors, then merged
   back into that seed's cell so the diagram covers the whole commune; these
   anchors are not historical entities or provenance seeds. Coverage and
   pairwise overlap are validated on the final CRS84 geometries before export,
   allowing at most 1 m² or 20 parts per million of the target area for
   projection/topology artifacts. A complete, unambiguous seed set is required;
   otherwise the case remains unresolved rather than receiving an invented
   contour. Associated contours already exported for the fusion are subtracted
   from the target first, so the cells never overlap them.
   An associated contour that covers the whole merged commune while the
   fusion has several predecessors (Pontorson) is ignored as evidence.

### Cadastral prefixes before Voronoi

Before drawing Voronoi cells, step 09 and rule R4 look at the Etalab cadastre
(`processings/cadastre_contours.py`). A cadastral section keeps a prefix, usually
the last three digits of the INSEE code of the absorbed commune (`000` for the
seat): the union of its sections is the surveyed contour. The partition is used
only when:

- every unlocated predecessor owns at least one prefix, and every significant
  prefix belongs to exactly one predecessor, itself or a commune it absorbed
  earlier (COG lineage);
- the sections overlap by at most 1% and leave at most 5% of the target
  uncovered; these slivers go to the adjacent cells, so the result tiles the
  target exactly and passes the same coverage validation as Voronoi cells;
- no OSM place node found for a predecessor lies in a sibling's cell.

Otherwise the Voronoi path below applies. Most communes merged before 1970 were
re-surveyed without prefix and stay on it. Candidates are
`cadastre_section_prefix` (step 09) and `cog_cadastre_partition` (R4), both
accepted automatically when unique and marked `approximation=true`; the reports
show `mode=cadastre`. The files come from a dated release
(`cadastre.snapshot`), always cache-first: `<offline-data-directory>/cadastre/`,
then `09_processing/raw_cadastre/`, then the network unless `cadastre` is
declared offline. `cadastre.enabled: false` restores the Voronoi-only result.

### Completing the place seeds

This applies to the step-09 fallback and to rule R4 alike. When the first
place request leaves a plan without a full seed set (and did not fail), one
supplementary request (`place_seed_supplement`, cached separately so the
existing place-seed cache stays valid) searches the target envelope for:

- more spellings of the labels: hyphens replaced by spaces and conversely,
  typographic apostrophes, accents removed (`Berny-sur-Noye` is mapped as
  `Berny sur Noye`);
- minor places (`suburb`, `neighbourhood`, `isolated_dwelling`, `locality`),
  used only when no city/town/village/hamlet/quarter matches;
- the `admin_centre` of the OSM administrative relation carrying the target's
  INSEE code.

If exactly one predecessor is then still unlocated, the `admin_centre` becomes
its seed (Acquin, from the Acquin-Westbécourt centre). The predecessor must
share the target's INSEE code, which follows the seat of the merged commune;
the centre must also be unique, inside the partitioned geometry, and not
already a sibling's seed. Otherwise the plan stays incomplete. Such seeds are
recorded as `osm_admin_centre` (R4) or
`osm_admin_centre_voronoi_with_coverage_anchors` (step 09) in the derivation.

Finally, a seat still unlocated is searched by INSEE code in Wikidata
(`processings/wikidata_places.py`), before the `admin_centre` of rule R4. The
point must lie inside the partitioned geometry and be unique there (items less
than 1.5 km apart describe one seat), which discards the codes reassigned to
another commune. When several communes carry the very same coordinates, the
point belongs to the oldest item. Such seeds are recorded as `wikidata_place`. The response is
read from `<offline-data-directory>/wikidata/`, then from
`09_processing/raw_wikidata/`, then from the network unless `wikidata` is
declared offline; `wikidata.enabled: false` disables this source.

**Communes that had already absorbed others.** A commune merged twice gets one
seed per village: its own seat, plus the Wikidata seat of every commune it had
absorbed (COG lineage), recorded as `wikidata_absorbed_place`. Its contour is the
union of these cells. With its own seat alone, it would lose the villages it had
absorbed to its neighbours.

The outputs are `contour_candidates_french_communes.parquet` and
`french_commune_candidates_report.csv`. Associated contours and set
differences are exported as `proposed` rule evidence with their `current`
source period and hashed provenance, but never as standalone auto-acceptable
candidates: they are consumed by rules R1/R2 below, which re-check every
precondition and emit the target-period candidate that can be accepted
automatically. The precomputed `adminexpress_difference` candidate also
serves as the R2 consistency control (recorded as `evidence_check` in the
derivation); it never blocks acceptance. The step-09 Voronoi cells
(`osm_voronoi_approx`) carry the period of their COG row and are accepted
automatically when they are the only usable candidate, like the recursive
variant of step 09b (rule R4 below); they stay marked `approximation=true`.

## Acceptance and review rules

Automatic acceptance is limited to one active, valid, CRS84 candidate with a
complete provenance binding, compatible entity type and period, and an exact
stable matching method — the derived `cog_deduction` methods (`cog_continuity`,
`cog_associated_predecessor`, `cog_fusion_union`, `cog_fusion_difference`,
`cog_division_union`, `cog_division_difference`, the R4 `cog_osm_voronoi`,
`cog_shared_territory` and
the R6 `cog_department_commune_union`) qualify as exact stable methods, as
does the validated step-09 partition `osm_voronoi_approx`. The
single exception to the one-candidate rule is R6: when a historical
metropolitan department row carries exactly one `cog_department_commune_union`
candidate and every other active candidate is review-grade (fuzzy, graph
clone or unvalidated partition), the deterministic union is auto-accepted and
the alternatives stay visible as non-selected rows. It never supersedes an
exact automatic method or another deduction. A previous valid annual decision can also be
reused when every binding is unchanged. A historical partition is auto-acceptable
only when its machine-readable `gates.json` shows every blocking gate passed,
its row is not marked `needs_review`, and its specification, curated-input,
partition and quality hashes are unchanged during annual replay. Other rows
with review flags remain individually unresolved without blocking valid rows.

The following always require review unless a valid human decision is present:

- name or fuzzy matching, multiple candidates — including divergent rule
  candidates flagged by the R5 consistency check — or an incomplete geometry;
- simple INSEE-code equality for a historical entity or code reuse;
- cross-type links, ambiguous or many-to-many events and cycles;
- an incomplete successor frontier or a partial/anachronistic source period
  when no qualified automatic deduction applies;
- invalid, empty, non-CRS84 geometry or incomplete provenance;
- a qualified fusion whose R4 partition has missing, ambiguous or failed OSM
  place seeds (`recursive_voronoi_report.csv`), or a historical entity that
  no rule could determine and that has no source candidate at all.

An unresolved entity remains in `review_queue.csv` with a null final geometry
and a reason. It does not block other entities. Invalid final geometry or
missing final provenance is a BLOQUANT error and prevents the final registry
from being repointed.

### Recursive contour resolution (rules R0–R6)

Step 16 closes the historical contour graph deterministically, from the
active terminals inward. Every deduction carries its rule identifier in the
candidate derivation and provenance:

- **R0 — active terminals**: rows without an end date keep their step-07
  Admin Express contour; they start the recursion.
- **Continuity or renaming (`Old → New`, `cog_continuity`)**: copy `Old` to
  `New` when only `New` is unknown, and copy `New` back to `Old` when only
  `Old` is unknown.
- **R1 — associated predecessor (`associated_predecessor`,
  `cog_associated_predecessor`)**: on a qualified fusion whose target is an
  active terminal, an unknown predecessor with exactly one valid
  `adminexpress_associated_exact` evidence candidate adopts it. The terminal
  contour must cover the adopted geometry (`ST_Covers`, re-checked when the
  spec applies); otherwise the deduction is skipped and the entity stays in
  review.
  A predecessor that had absorbed other communes before the fusion keeps, in
  Admin Express, only the contour of its former seat. Step 09 completes it with
  the associated contours of the communes it absorbed, provided that all the
  contours then tile the merged commune within 1%
  (`adminexpress_associated_with_absorbed_communes`).
  When step 09 could not complete it and it is the only predecessor in this
  situation, R1 skips it: once its siblings are known, R2 gives it the whole
  remainder (Airvault, Treigny).
- **R2 — exact difference (`*_difference`, `cog_fusion_difference` /
  `cog_division_difference`)**: when the parent/target and every sibling but
  one are known, the single missing sibling is recomputed as
  `parent − union(known siblings)`. The step-09 precomputed
  `adminexpress_difference` candidate, when present, is compared as a
  consistency control (`evidence_check`: `equivalent` or `divergent`) and
  never blocks acceptance.
- **R3 — exact union (`*_union`, `cog_fusion_union` / `cog_division_union`)**:
  when every sibling is known and the parent/target is unknown, the target is
  their union.
- **R4 — recursive Voronoi (`recursive_voronoi`, `cog_osm_voronoi`)**: step
  09b partitions a known target among the predecessors that have no candidate
  at all (see below).
- **R4 with cadastral prefixes (`cadastre_partition`,
  `cog_cadastre_partition`)**: the same partition drawn from surveyed sections,
  preferred to Voronoi whenever it is available.
- **Shared territory (`shared_territory`, `cog_shared_territory`)**: estimated
  limits before a many-to-many event (see below).
- **R5 — rule consistency**: before insertion, a deduction whose geometry is
  equivalent — within `CONSISTENCY_TOLERANCE` (1e-6 of the planar symmetric
  difference over the union) — to a candidate already present for the same
  entity is not inserted twice; the agreeing rule is recorded in the
  surviving candidate's derivation (`consistency` entries). A divergent
  deduction is inserted so the assignment engine routes the entity to human
  review ("multiple possible contour candidates"). One tolerance: a difference
  that adds less than 1% of the merged commune to a contour adopted by R1
  (`ASSOCIATED_GAP_TOLERANCE`: polders, coastline) agrees with it.
- **Territory exchange (`territory_exchange`, `cog_territory_exchange`)**: when
  an event ends and starts exactly the same communes (codes and names), the
  later contour is copied back to each of them, always marked
  `approximation=true`: the COG does not describe the exchanged area. Events
  creating or removing a commune stay in review.
- **Re-established commune (`reinstated_commune`, `cog_reinstated_commune`)**:
  last resort of step 16, once the previous rules found nothing more. A commune
  absorbed then re-established takes back its later contour, always marked
  `approximation=true`; continuity then carries it through earlier renamings.
  The INSEE code must be the same, the name too — up to a complement such as
  "Pretz" → "Pretz-en-Argonne", but not "Nonsard" → "Nonsard-Lamarche" — and
  the commune must come out of the entity that had absorbed it, which excludes
  codes reassigned to an unrelated commune.
- **R6 — department–commune union (`department_commune_union`,
  `cog_department_commune_union`)**: historical metropolitan department rows
  that R0–R5 could not settle derive their contour from the union of their
  member communes, planned once after the fixed point (see below).

For countries, territories and overseas collectivities, a continuity copy that
changes the label is refused when another row with the target's label has its
own, different sourced contour: the COG links Serbia (1943) to Yugoslavia
(1945) alone, which does not make their territories equal.

A commune changing department shares its event with the departments; only its
one-to-one link is used, and only under an unchanged name. A territory exchange
across a department boundary is likewise read from its communes alone.

For countries, territories and overseas collectivities, a sourced partition
(`partition_validated`, status `proposed`) in competition with review-grade
candidates is accepted when OpenHistoricalMap confirms it: at least one fuzzy
candidate with a known start covers its whole period, and all of those that do
overlap it by at least 97% (`INDEPENDENT_AGREEMENT_IOU`). Partitions carrying a
reservation (`needs_review`) always go to a human, unless that human already
decided: the `validee` decisions of the former-colonies and foreign-territories
review sidecars are read back (`validated` column of the partitions, candidate
status `validated`) and win over review-grade alternatives. A decision is bound
to `code|start_date`: when the contour of a validated row changes, remove its
decision from the sidecar.

The rules use only qualified, same-type events and never use an ambiguous
candidate as a source. R1–R3 are iterated to a fixed point inside step 16,
so a contour derived in one pass feeds the next link of a chain; R6 runs
once afterwards, from the already-resolved commune terminals. A difference
is inserted only when the known parent contour covers the union of its known
siblings, and an adoption only when the terminal contour covers it. Invalid,
empty, non-CRS84 or non-polygonal results are not accepted. Cycles, duplicate
identities, cross-type events, ambiguous alternatives and explicit human
review decisions remain blocking conditions: a decided entity is never
re-derived. An INSEE code reused after an interruption is only a reported
diagnostic: qualified events identify their entities by URI and event
membership, so code reuse never disqualifies a deduction.

A derived candidate carries the **target COG row's period**, because the rule
is an assertion about that row; the source periods of the evidence stay in
the provenance. The derivation JSON preserves the rule, event URI, target
entity key and period, and the source candidate IDs, geometry hashes, periods
and roles; `coverage_candidate_id` names the contour that covers the result,
and `evidence_check`/`consistency` record the R2/R5 controls. Continuity
copies and R1 adoptions of exact contours are not marked as approximations;
union, difference and R4 Voronoi results are marked as approximations (and
inherit any source approximation flag). The normal geometry, provenance,
period, alternative-candidate and human-decision checks still run before
automatic acceptance.

#### Rule R4 — recursive OSM-seeded Voronoi

Step 09b (`processings/recursive_commune_contours.py`) runs before step 16
and is the only phase that acquires new OSM seeds for historical contours.
For each qualified fusion event whose target contour is resolved and whose
predecessors are still open (at least two of them, and none of them carrying
any candidate — a predecessor with any evidence is left to R1/R2 or to human
review), it:

1. closes rules R0–R3 in memory to a fixed point;
2. plans the partition with a deterministic `plan_id` hashed from the event
   URI, the target key, the sorted source keys and the target geometry hash;
3. acquires or reuses cached OSM `place=city|town|village|hamlet|quarter`
   nodes as Voronoi seeds — one Overpass query per plan, restricted to the
   target envelope, under a single-plan cache identity;
4. computes the cells in a metric UTM CRS, clips them against a buffered
   target and intersects them again with the exact CRS84 target, so the cells
   tile it without the chord artifacts a vertex-only transformation would
   leave; the four envelope corners are assigned to the nearest natural seed
   as computational coverage anchors and merged back into that seed's cell;
5. validates coverage and pairwise overlap on the final CRS84 geometries
   (at most 1 m² or 20 parts per million of the target area);
6. exports `cog_osm_voronoi` candidates — status `proposed`,
   `approximation=true`, target period, seed/response hashes in the
   provenance — under the registry key
   `contour_candidates_recursive_voronoi`, then loops back to step 1 until no
   new candidate appears.

Known predecessors are reserved: their resolved contours are subtracted from
the target before the diagram, so the cells and the known contours partition
it exactly. A plan is exported only with a complete, unambiguous seed set: a
missing, ambiguous or failed seed acquisition leaves the plan incomplete
(see `mode`/`reason` in `recursive_voronoi_report.csv`) and its entities in
the step-16 review queue — never an invented contour. R4 cells are
approximations and never replace a deterministic rule result.

#### Shared territory — many-to-many events

The COG records that a commune was shared between its neighbours (Creusy, 1965)
or created from parts of them (Les Ulis, 1977) without describing the parts.
The later contours are known, so the territory to redistribute is known; only
the inner limits are estimated (`processings/shared_territory.py`), once R4 has
nothing left to partition:

- **suppressed commune**: inside each commune that received a part, the area
  closer to the suppressed seat than to the seat of the receiving commune. Every
  seat comes from Wikidata; if one is missing the event stays in review;
- **created commune**: each point of its area goes back to the nearest
  neighbour that took part in the event.

The earlier contours must tile the later ones within 1%, otherwise nothing is
exported. They are marked `approximation=true`, with `mode=shared` in
`recursive_voronoi_report.csv`.

#### Protectorate communes divided later

The Morocco, Tunisia and Algeria partitions have one cell per INSEE code for
their whole period. Before a commune was divided, its contour is the union of its
cell and of the cells of the communes created from it. A partition only applies
to COG rows whose period overlaps its own: since 1968, Essonne reuses the codes
of the department of Alger.

#### Coherence controls

Steps 16 and 18 check two consequences of the COG movements on the resolved
communes (`contours/coherence.py`):

- `territory_not_conserved`: the communes before and after an event must cover
  the same area within 1%; the earlier contours are suspected;
- `absorbed_commune_outside`: a merged commune must contain each commune it
  absorbed — half of its contour when it is known, otherwise its Wikidata seat.
  Current Admin Express contours are not questioned by a seat, and a seat lying
  outside the current communes as well is ignored (homonym, misplaced item).

An automatic contour that breaks a control is withheld: the entity goes to
`review_queue.csv` with the reason, and `quality_report.csv` holds a `BLOQUANT`
row. The run does not fail. When a human acceptance is involved the contour is
kept and the finding is reported as `REVUE`.

#### Human rejections and rules

Rejecting a candidate excludes that candidate only: the rules may still derive
another contour for the entity. A human acceptance stops the rules for it; when
the accepted contour comes from a rule, that rule runs again to produce it.

#### Communes re-established later

Before R4 estimates the predecessors of a fusion, those re-established later
under the same name and code take back the contour they have since then
(`reinstated_commune`); only the others are partitioned.

#### Rule R6 — historical department–commune unions

Step 16 plans rule R6 once, after the R0–R5 fixed point, for the historical
(ended) `insee_departements` rows flagged `is_france_metropolitaine` that
still have no resolved contour. Algeria (covered by the step-13 external
partition), Guadeloupe, Saint-Pierre-et-Miquelon and every active department
are out of scope: an active metropolitan department keeps its exact Admin
Express contour.

Members are the `insee_communes` rows whose COG `parent_uri` contains the
department URI and whose period overlaps the department row (end-exclusive:
`commune.start < department.end AND (commune.end IS NULL OR commune.end >
department.start)`; a commune without a start date is never a member). Each
member contributes its own resolved contour when it has one; a historical
member without a contour is completed by the resolved terminals of its
qualified same-type successor branch (typically the active communes its
fusions created). The union is computed under the same validity, CRS84 and
polygonal guards as the other rules, carries the target row's period and is
always marked `approximation=true`; the derivation records the member count,
the sorted member terminals with their candidate IDs, geometry hashes and
periods, and the member→terminal pairs.

Because the union supersedes them at acceptance time, competing review-grade
direct candidates (fuzzy matches, graph clones, ambiguous evidence) do not
block R6 planning for these targets; explicit human decisions still block
every entity.

An incomplete succession branch never becomes an accepted contour: when a
member branch dead-ends or loops without reaching a resolved contour, the
spec is still planned with the available terminals but inserted with status
`incomplete`, so it is excluded from automatic acceptance; the derivation
lists the missing members (`incomplete_members`) and the quality report
surfaces the reason. A department without any resolvable member is not
planned at all and keeps its review rows.

The historical graph also records direct and terminal successor frontiers for
the cases that remain unresolved. It never turns `finants × commençants`
products into proof. Proposal candidates for unresolved events remain
review-only and can be selected by a human through the same hashed decision
contract. A proposal whose entity is itself settled — by an automatic rule or
by an exact human decision — is written with status `resolved` and never
enters the review queue (step 17 reads the step-16 assignments; step 18
recomputes them with the current decisions), even when another event of the
same entity is still open. Once every entity in a qualified event is
resolved, its proposal is removed from the final review queue instead of
reappearing in the IHM.

For a qualified French commune fusion, step 17 reuses the former commune's own
Admin Express associated/difference or Voronoi candidates instead of cloning
the new commune's complete geometry. The same source-specific rule applies to
French commune partitions (including the Morocco, Tunisia and Algeria commune
partitions): a `partition_validated` candidate remains attached to its historical
entity, and no `cog_graph` country/successor clone is created for that proposal.
Non-commune partitions keep the legacy event-only behavior.
A `partition_candidate` awaiting validation follows the same binding rule but
still requires human review. A former-colony commune without a usable partition
on a fusion, division or status-change event remains incomplete rather than
inheriting the country contour; renaming and continuity without a partition keep
the legacy event-only behavior. Other event-only proposals keep their existing
successor-frontier behavior. When a direct candidate is resolved,
automatically or by an exact human decision, the generic proposal row is removed
from the final review queue so the validated case does not reappear.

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
- `quality_report.csv` with BLOQUANT/REVUE/INFO findings; for countries,
  territories and overseas collectivities it lists the contours overlapping at a
  same date (`contour_overlap`) and the area changes above 25% between two
  successive rows of one entity (`contour_area_jump`)
- `manifest.json` with the COG snapshot/millésime, input and curated-asset
  hashes, canonical config/rules/cache/decision/candidate hashes, and output
  hashes (including the technical tables)

The manifest has no wall-clock execution timestamp. Sorted inputs, candidates,
assignments, proposals and exports make repeated offline runs reproducible.
Candidate geometry hashes are computed from DuckDB's binary geometry, and the
final export checks that hash against the exported geometry.

## Human annotation application

`geo_data_collector annotate` starts a local, standard-library HTTP server and
a vendored Leaflet frontend for the current contour review queue. A **case** is
one COG entity (`entity_key`/`entity_uri`): the UI shows one case at a time
with every proposal bound to that entity, intended for arbitration of the
candidates that the resolver can still consume, including direct
source/partition candidates and `cog_graph` alternatives linked to historical
proposals.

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

The UI presents one case at a time, with previous/next case navigation,
search/filtering, source/period/provenance details, notes, accept/reject/clear
actions and keyboard shortcuts. Each case header identifies the COG entity and
summarises its status (`undecided`, `partial`, `accept`, `reject`); historical
proposals without an exact candidate binding appear as a case context banner,
while the proposal list contains only the arbitrable contour candidates of the
same entity. Candidate-less lines are counted in the banner, never shown as
cards. Decisions remain per candidate/proposition. “Accepter cette proposition
et rejeter les autres” accepts the selected proposal and rejects only the other
undecided arbitrable proposals of the same case, with the same note, in one
atomic write. A second acceptance inside one case is blocked by the server and
the UI (the pipeline keeps at most one accepted candidate per entity); existing
conflicting acceptances are surfaced as alerts. After a decision the reviewer
stays on the current case; navigation to the next/previous case is explicit.
Cases without any arbitrable proposal are excluded from the default queue and
counted separately; the “inclure les cas non arbitrables” checkbox reveals
them. Category cards and the category selector show
live volumes (arbitrable cases, non-arbitrable cases and decisions still to
arbitrate) for metropolitan,
DOM and COM communes, historical Maghreb communes, historical COM/colonies and
the other COG entity types. The category is derived from the step-04
`location_typology` and the COG row; `historical` remains a separate badge for
old French communes. Preparation is metadata-only: full GeoJSON is loaded when
a proposal or graph node is selected, not for the whole queue.

The map supports comparison of the current case with up to six graph nodes.
Clicking nodes adds/removes them from the comparison; each node has its own
color and up to two candidates are checked by default, with checkboxes for the
other complete, non-simplified candidates (12 comparison contours maximum).
Colors identify entities, while text and line styles identify roles: `CAS`
marks the current case (`CAS·P1` when it is a proposal), `N…·P…` marks a
proposal and `N…·C…` marks a context contour. The map legend lists each visible
contour and can recenter it. The case panel shows the number of linked proposals
and their operations; the candidate browser groups proposals and context/source
contours, including explicit zero counts. Technical provenance is collapsible.
The graph defaults to the readable
hierarchical layout, offers chronological layout, zoom in/out, fit and a
collapse button (also `g`). Its labels/tooltips expose dates, entity names,
categories and URIs, and the collapsed panel keeps its show button available.

The HTTP API separates navigation, graph metadata and detail geometries:

- `/api/categories` returns live category summaries (arbitrable and
  non-arbitrable cases, candidates, undecided/accepted/rejected and historical
  counts). `/api/case/next` and `/api/case/<case_id>` also include these
  summaries and accept `category` and `include_non_arbitrable` query
  parameters. They return one `case` (entity context, aggregated status,
  historical proposals and the list of arbitrable proposals) plus case-level
  navigation (`previous_case_id`/`next_case_id`) and filters; geometries are
  not embedded. A direct link to a case accepted by `item_id` resolves to its
  case. A direct link to a case excluded by the
  active filters keeps those filters, disables previous/next navigation and
  marks the case as outside the filter instead of switching to the whole queue.
- `/api/geometry/<item_id>` returns the complete, non-simplified GeoJSON of one
  selected proposal on demand.
- `/api/cases/<case_id>/component?mode=qualified|all` returns graph metadata
  only. `qualified` is the default deduction context and uses rule-qualified
  edges. `all` additionally exposes ambiguous/cross-type edges, marked
  non-probative in the UI and never used for automatic deductions. Responses
  are bounded (100 nodes/500 edges by default) and use a connected subgraph
  around the current case when truncated; no component geometries are loaded.
  Graph nodes carry their `case_id`.
- `/api/entities/<entity_key>/geometries` returns complete, non-simplified
  GeoJSON for at most 25 candidates of one selected graph node. The frontend
  calls it for each selected comparison node and displays the current case plus
  the checked candidates of all selected nodes.

Decisions are written by `POST /api/decision` (one proposal) or
`POST /api/cases/<case_id>/decision` (one proposal plus, with
`reject_others: true`, rejections of the other undecided arbitrable proposals
of the case, in one atomic sidecar write). Large JSON responses are gzip-compressed.
The legacy `/api/entities` listing
is retained for API compatibility but is not the frontend's primary path.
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

Use `--ohm-cache-first`, `--overpass-cache-first`, `--qlever-cache-first` or
`--geoboundaries-cache-first` for a source-specific mixed mode.
`--qlever-cache-first` additionally reads the cached QLever responses of the
OSM acquisitions (steps 08 and 09) after the Overpass caches; a cache hit
never degrades the run. Strict offline
mode disables network extension installation as well as source requests.
Failed Overpass acquisitions are negatively cached for
`overpass.error_retry_after_seconds` (default 24 h) so a run does not repeat
the same failing queries; `--overpass-retry-failed` forces a retry of those
recently failed requests regardless of that delay.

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
