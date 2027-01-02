"""Candidates for historical French communes involved in mergers.

Admin Express is the preferred source for former communes.  A unique
associated/delegated contour is used directly; when exactly one contour of a
fusion is missing, it can be derived as the new commune minus the other
associated contours.  The remaining cases are planned for the OSM-seeded
Voronoi fallback implemented below.  Bounding-box coverage anchors make the
Voronoi diagram cover the whole new commune; they are computational helpers,
not additional historical entities or provenance seeds.
"""

from __future__ import annotations

import json
import logging
import unicodedata
from collections import defaultdict
from collections.abc import Callable, Collection, Mapping
from collections.abc import Set as AbstractSet
from dataclasses import dataclass, field
from functools import partial
from pathlib import Path
from typing import Any

import duckdb

from ..acquisition.config import AcquisitionConfig
from ..contours.deduction import (
    ASSOCIATED_GAP_TOLERANCE,
    _event_groups,
    _target_period,
    absorbed_communes,
)
from ..contours.entities import (
    EntityCatalog,
    create_entity_table,
    load_entity_catalog,
    source_file_hashes,
)
from ..contours.history import build_event_model
from ..contours.model import CANDIDATE_FIELD_NAMES, file_hash, stable_hash
from ..contours.reports import write_csv_atomic
from ..contours.store import (
    create_candidate_table,
    fetch_dictionary_rows,
    register_candidate_parquet,
    sql_string,
    write_candidate_parquet,
)
from ..metadata import GeoParquetFileMetadata, InfoCurrentStoredData
from ..utils.labels import normalize_label
from .cadastre_contours import (
    CADASTRE_MATCH_METHOD,
    CADASTRE_MATCH_SCORE,
    CADASTRE_SEED_SOURCE,
    CadastrePlan,
    CadastreSections,
    CommuneLineage,
    build_cadastre_partitions,
    use_cadastre_cells,
)
from .osm_candidates import _load_or_fetch_response
from .osm_geometry_merge import _escape_regex, _name_query_variants, _new_session
from .qlever_fallback import (
    QleverRequest,
    build_qlever_place_query,
    build_qlever_place_supplement_query,
)
from .wikidata_places import (
    WIKIDATA_ABSORBED_SEED_SOURCE,
    WIKIDATA_SEED_SOURCE,
    WikidataPlaces,
)

logger = logging.getLogger(__name__)

FRENCH_COMMUNE_CANDIDATES_REGISTRY_KEY = "contour_candidates_french_communes"
FRENCH_COMMUNE_CANDIDATE_TABLE = "french_commune_candidates"
ADMINEXPRESS_COMMUNES_KEY = "adminexpress_communes"
ADMINEXPRESS_ASSOCIATED_KEY = "adminexpress_communes_associees_ou_deleguees"
ALLOWED_GEOMETRY_TYPES = {"POLYGON", "MULTIPOLYGON"}
ALLOWED_CRS = {4326, "4326", "EPSG:4326", "OGC:CRS84"}
VORONOI_AREA_TOLERANCE_M2 = 1.0
# Reprojection slivers: 20 m² per km², far below the precision of a cell.
VORONOI_AREA_RELATIVE_TOLERANCE = 2e-5
VORONOI_OVERLAP_TOLERANCE_M2 = 1.0
PRIMARY_PLACE_TYPES = ("city", "town", "village", "hamlet", "quarter")
# Lesser places, searched only by the supplementary request and used only when
# no primary place matches: a former seat may survive as a mere locality.
MINOR_PLACE_TYPES = ("suburb", "neighbourhood", "isolated_dwelling", "locality")


@dataclass(frozen=True)
class FusionGroup:
    event_uri: str
    target_key: str
    source_keys: tuple[str, ...]

    @property
    def plan_id(self) -> str:
        return stable_hash(
            {
                "namespace": "french-commune-fusion-v1",
                "event_uri": self.event_uri,
                "target_key": self.target_key,
                "source_keys": self.source_keys,
            }
        )


@dataclass
class GroupPlan:
    group: FusionGroup
    target: dict[str, Any]
    sources: tuple[dict[str, Any], ...]
    target_match: dict[str, Any] | None
    matches: dict[str, dict[str, Any]]
    ambiguous_sources: tuple[str, ...]
    mode: str
    reason: str
    # Associated contours exported as rule-R1 evidence (entity key -> cleabs).
    # They are carved out of the Voronoi target instead of being partitioned.
    reserved: dict[str, str] = field(default_factory=dict)
    # Associated contours of the communes a predecessor absorbed before this
    # fusion (entity key -> cleabs), completing its own associated contour.
    absorbed: dict[str, list[str]] = field(default_factory=dict)

    @property
    def unknown_sources(self) -> tuple[dict[str, Any], ...]:
        return tuple(
            source
            for source in self.sources
            if source["entity_key"] not in self.reserved
        )


@dataclass(frozen=True)
class PlaceSeedRequest:
    """One OSM place-seed request, independent of how the plan was built.

    ``target_geometry_sql`` is a single-row CRS84 geometry expression: the
    envelope and the seed-containment test are evaluated against it, so the
    same acquisition code serves an active Admin Express commune (step 09) and
    a resolved historical target contour (the recursive rule R4).  ``None``
    means no target contour exists, and the request is skipped without a
    network attempt.  ``sources`` carry ``entity_key`` and ``label``: OSM node
    names are matched against those labels.  ``target_code`` is the INSEE code
    whose OSM relation provides the ``admin_centre`` of the supplementary
    request.
    """

    plan_id: str
    target_geometry_sql: str | None
    sources: tuple[dict[str, Any], ...]
    target_code: str | None = None


def _fusion_groups(catalog: EntityCatalog) -> list[FusionGroup]:
    """Return qualified one-to-many commune fusion events."""

    model = build_event_model(catalog)
    grouped: dict[tuple[str, str], set[str]] = defaultdict(set)
    for edge in model.edges:
        if edge.operation != "fusion" or not edge.qualified:
            continue
        source = model.rows[edge.source_key]
        target = model.rows[edge.target_key]
        if source["registry_key"] != "insee_communes" or target["registry_key"] != "insee_communes":
            continue
        if source.get("end_date") is None or target.get("end_date") is not None:
            continue
        grouped[(edge.event_uri, edge.target_key)].add(edge.source_key)
    return [
        FusionGroup(event_uri, target_key, tuple(sorted(source_keys)))
        for (event_uri, target_key), source_keys in sorted(grouped.items())
        if len(source_keys) >= 2
    ]


def _path(registry: InfoCurrentStoredData, key: str) -> Path:
    metadata = registry.get_data(key)
    if not isinstance(metadata, GeoParquetFileMetadata):
        raise TypeError(f"{key} must be a GeoParquet metadata entry")
    return metadata.path


def _create_input_tables(
    connection: duckdb.DuckDBPyConnection,
    registry: InfoCurrentStoredData,
) -> tuple[Path, Path]:
    """Create lightweight views of the two Admin Express layers."""

    connection.execute("SET geometry_always_xy = true")
    commune_path = _path(registry, ADMINEXPRESS_COMMUNES_KEY)
    associated_path = _path(registry, ADMINEXPRESS_ASSOCIATED_KEY)
    commune_sql = str(commune_path.resolve()).replace("'", "''")
    associated_sql = str(associated_path.resolve()).replace("'", "''")
    connection.execute(
        f"""
        CREATE OR REPLACE TEMPORARY TABLE fc_communes AS
        SELECT cleabs, code_insee, nom_officiel, geometrie
        FROM read_parquet('{commune_sql}')
        """
    )
    connection.execute(
        f"""
        CREATE OR REPLACE TEMPORARY TABLE fc_associated AS
        SELECT
            cleabs,
            code_insee,
            nom_officiel,
            code_insee_de_la_commune_de_rattach,
            geometrie
        FROM read_parquet('{associated_sql}')
        """
    )
    return commune_path, associated_path


def _geometry_fields(alias: str) -> str:
    geometry = f"CAST({alias}.geometrie AS GEOMETRY('OGC:CRS84'))"
    return f"""
        {alias}.geometrie IS NOT NULL AS geometry_present,
        ST_IsValid({geometry}) AS geometry_valid,
        ST_IsEmpty({geometry}) AS geometry_empty,
        ST_GeometryType({geometry}) AS geometry_type,
        ST_CRS({geometry}) AS crs
    """


def _geometry_ok(row: dict[str, Any]) -> bool:
    return (
        row.get("geometry_present") is True
        and row.get("geometry_valid") is True
        and row.get("geometry_empty") is False
        and row.get("crs") in ALLOWED_CRS
        and row.get("geometry_type") in ALLOWED_GEOMETRY_TYPES
    )


def _load_admin_metadata(
    connection: duckdb.DuckDBPyConnection,
    codes: set[str],
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """Read geometry checks, never the potentially large geometries."""

    if not codes:
        return [], []
    values = ", ".join(sql_string(code) for code in sorted(codes))
    communes = fetch_dictionary_rows(
        connection,
        f"""
        SELECT cleabs, code_insee, nom_officiel, {_geometry_fields('c')}
        FROM fc_communes c
        WHERE c.code_insee IN ({values})
        """,
    )
    associated = fetch_dictionary_rows(
        connection,
        f"""
        SELECT
            cleabs,
            code_insee,
            nom_officiel,
            code_insee_de_la_commune_de_rattach,
            {_geometry_fields('a')}
        FROM fc_associated a
        WHERE a.code_insee_de_la_commune_de_rattach IN ({values})
        """,
    )
    return communes, associated


def _first_start_by_code(catalog: EntityCatalog) -> dict[str, str]:
    first: dict[str, str] = {}
    for row in catalog.rows:
        code = str(row.get("insee_code") or "")
        start = str(row.get("start_date") or "")[:10]
        if not code or not start:
            continue
        first[code] = min(start, first.get(code, start))
    return first


def _target_match(
    target: dict[str, Any], rows: list[dict[str, Any]]
) -> tuple[dict[str, Any] | None, str]:
    label = normalize_label(str(target.get("label") or ""))
    matches = [
        row
        for row in rows
        if row.get("code_insee") == target.get("insee_code")
        and normalize_label(str(row.get("nom_officiel") or "")) == label
        and _geometry_ok(row)
    ]
    if len(matches) == 1:
        return matches[0], ""
    if len(matches) > 1:
        return None, "several Admin Express contours match the new commune"
    return None, "no valid Admin Express contour matches the new commune"


def _associated_match(
    source: dict[str, Any],
    target: dict[str, Any],
    rows: list[dict[str, Any]],
    first_start: dict[str, str],
) -> tuple[dict[str, Any] | None, bool]:
    """Return a unique, temporally compatible associated contour."""

    label = normalize_label(str(source.get("label") or ""))
    matches = [
        row
        for row in rows
        if row.get("code_insee_de_la_commune_de_rattach") == target.get("insee_code")
        and row.get("code_insee") == source.get("insee_code")
        and normalize_label(str(row.get("nom_officiel") or "")) == label
        and _geometry_ok(row)
    ]
    if len(matches) > 1:
        return None, True
    if not matches:
        return None, False
    match = matches[0]
    end = str(source.get("end_date") or "")[:10]
    parent_first_start = first_start.get(str(target.get("insee_code") or ""), "")
    if end and parent_first_start and parent_first_start > end:
        # Do not confuse a later entity which reused the same INSEE code with
        # the historical commune that ended before the parent appeared.
        return None, False
    return match, False


def _plan_groups(
    connection: duckdb.DuckDBPyConnection,
    catalog: EntityCatalog,
    groups: list[FusionGroup],
    commune_path: Path,
    associated_path: Path,
) -> list[GroupPlan]:
    del commune_path, associated_path  # Paths are used when candidates are written.
    rows_by_key = {row["entity_key"]: row for row in catalog.rows}
    target_codes = {rows_by_key[group.target_key]["insee_code"] for group in groups}
    communes, associated = _load_admin_metadata(connection, target_codes)
    first_start = _first_start_by_code(catalog)
    plans: list[GroupPlan] = []
    for group in groups:
        target = rows_by_key[group.target_key]
        sources = tuple(rows_by_key[key] for key in group.source_keys)
        target_match, target_error = _target_match(target, communes)
        matches: dict[str, dict[str, Any]] = {}
        ambiguous: list[str] = []
        for source in sources:
            match, is_ambiguous = _associated_match(
                source, target, associated, first_start
            )
            if is_ambiguous:
                ambiguous.append(source["entity_key"])
            elif match is not None:
                matches[source["entity_key"]] = match
        unresolved = [source for source in sources if source["entity_key"] not in matches]
        if target_match is None:
            mode = "unresolved"
            reason = target_error
        elif not unresolved:
            mode = "exact"
            reason = "all old contours have a unique Admin Express associated contour"
        elif len(unresolved) == 1 and not ambiguous and len(matches) == len(sources) - 1:
            mode = "difference"
            reason = "one old contour is missing; derive it from the new commune minus the others"
        else:
            mode = "voronoi"
            reason = "Admin Express cannot determine every old contour"
        plans.append(
            GroupPlan(
                group=group,
                target=target,
                sources=sources,
                target_match=target_match,
                matches=matches,
                ambiguous_sources=tuple(sorted(ambiguous)),
                mode=mode,
                reason=reason,
            )
        )
    for (plan_id, entity_key), cleabs in _absorbed_matches(
        catalog, plans, associated
    ).items():
        next(p for p in plans if p.group.plan_id == plan_id).absorbed[entity_key] = cleabs
    return plans


def _absorbed_matches(
    catalog: EntityCatalog, plans: list[GroupPlan], associated: list[dict[str, Any]]
) -> dict[tuple[str, str], list[str]]:
    """Associated contours of the communes a predecessor absorbed earlier.

    Admin Express attaches every associated commune to the current one.  When
    a commune merged after having absorbed others, its own associated contour
    is only its former seat: the contours of the absorbed communes complete
    it.  Returns their ``cleabs`` by (plan, predecessor); communes that two
    predecessors could claim are left out.
    """

    before: dict[str, set[str]] = defaultdict(set)
    for event in _event_groups(catalog):
        if event.operation == "division" or event.ending[0]["entity_type"] != "communes":
            continue
        for old, new in event.edges:
            before[new].add(old)
    rows = {row["entity_key"]: row for row in catalog.rows}
    attached: dict[Any, list[dict[str, Any]]] = defaultdict(list)
    for row in associated:
        attached[row.get("code_insee_de_la_commune_de_rattach")].append(row)

    def absorbed(key: str) -> set[tuple[str, str]]:
        seen = {key}
        stack = [key]
        while stack:
            for other in before.get(stack.pop(), set()) - seen:
                seen.add(other)
                stack.append(other)
        return {
            (str(rows[k]["insee_code"]), normalize_label(str(rows[k].get("label") or "")))
            for k in seen
        }

    found: dict[tuple[str, str], list[str]] = {}
    for plan in plans:
        if plan.mode != "exact":
            continue
        used = {str(match["cleabs"]) for match in plan.matches.values()}
        claims: dict[str, list[str]] = defaultdict(list)
        for source in plan.sources:
            identities = absorbed(source["entity_key"])
            for row in attached[plan.target.get("insee_code")]:
                if (
                    str(row["cleabs"]) not in used
                    and (
                        str(row.get("code_insee")),
                        normalize_label(str(row.get("nom_officiel") or "")),
                    )
                    in identities
                    and _geometry_ok(row)
                ):
                    claims[str(row["cleabs"])].append(source["entity_key"])
        for cleabs, keys in sorted(claims.items()):
            if len(keys) == 1:
                found.setdefault((plan.group.plan_id, keys[0]), []).append(cleabs)
    return found


def _completes_target(
    connection: duckdb.DuckDBPyConnection, target_cleabs: str, cleabs: list[str]
) -> bool:
    """Whether surveyed contours tile the merged commune, within 1%."""

    values = ", ".join(sql_string(value) for value in sorted(cleabs))
    row = connection.execute(
        f"""
        SELECT
            ST_Area(ST_Intersection(t.g, a.g)) / ST_Area(t.g),
            a.total / ST_Area(t.g)
        FROM (
            SELECT any_value(geometrie) AS g FROM fc_communes
            WHERE cleabs = {sql_string(target_cleabs)}
        ) t, (
            SELECT ST_Union_Agg(geometrie) AS g, sum(ST_Area(geometrie)) AS total
            FROM fc_associated WHERE cleabs IN ({values})
        ) a
        """
    ).fetchone()
    return (
        row is not None
        and row[0] is not None
        and row[0] >= 1 - ASSOCIATED_GAP_TOLERANCE
        and row[1] <= 1 + ASSOCIATED_GAP_TOLERANCE
    )


def _candidate_count(connection: duckdb.DuckDBPyConnection) -> int:
    row = connection.execute(
        f"SELECT count(*) FROM {FRENCH_COMMUNE_CANDIDATE_TABLE}"
    ).fetchone()
    if row is None:
        raise RuntimeError("Unable to count French commune candidates")
    return int(row[0])


def _plan_candidate_count(
    connection: duckdb.DuckDBPyConnection, plan: GroupPlan
) -> int:
    row = connection.execute(
        f"""
        SELECT count(*) FROM {FRENCH_COMMUNE_CANDIDATE_TABLE}
        WHERE component_id LIKE ?
        """,
        [f"french-commune:{plan.group.plan_id}:%"],
    ).fetchone()
    if row is None:
        raise RuntimeError("Unable to count candidates for a fusion group")
    return int(row[0])


def _insert_candidate(
    connection: duckdb.DuckDBPyConnection,
    *,
    plan: GroupPlan,
    source: dict[str, Any],
    source_name: str,
    source_id: str,
    match_method: str,
    derivation: str,
    geometry_sql: str,
    source_snapshot: str,
    source_hash: str,
    approximation: bool,
    review_reason: str,
    status: str = "needs_review",
    match_score: float = 1.0,
    coverage_cleabs: str | None = None,
    period: tuple[str, Any, Any] = ("current", None, None),
) -> bool:
    """Insert one native-geometry candidate and report whether it was valid."""

    before = _candidate_count(connection)
    source_period, source_start, source_end = period
    columns = ", ".join(CANDIDATE_FIELD_NAMES)
    graph_path = json.dumps(
        [source["entity_key"], plan.group.target_key], ensure_ascii=False
    )
    component_id = f"french-commune:{plan.group.plan_id}:{source['entity_key']}"
    # Rule R1 precondition "inclusion dans le parent": an associated contour
    # outside the target commune contour is not usable evidence.  The same
    # condition is re-checked with the resolved terminal contour at step 16.
    coverage_condition = ""
    if coverage_cleabs is not None:
        target = _commune_geometry_sql(coverage_cleabs)
        coverage_condition = f"""
          AND ST_Covers({target}, g.geometry)"""
        if len(plan.sources) > 1:
            # Admin Express sometimes repeats the merged commune's contour as
            # its associated commune: it leaves no room for the other
            # predecessors, so it cannot describe one of them.
            coverage_condition += f"""
          AND ST_Area(ST_Difference({target}, g.geometry))
              > {VORONOI_AREA_RELATIVE_TOLERANCE} * ST_Area({target})"""
    connection.execute(
        f"""
        INSERT INTO {FRENCH_COMMUNE_CANDIDATE_TABLE} ({columns})
        WITH g AS (
            SELECT
                e.entity_key,
                e.entity_uri,
                e.insee_code,
                e.entity_type,
                e.cog_row_hash,
                ({geometry_sql}) AS geometry
            FROM cog_entities e
            WHERE e.entity_key = {sql_string(source['entity_key'])}
        )
        SELECT
            '' AS candidate_id,
            g.entity_uri,
            g.insee_code AS source_entity_key,
            g.entity_type,
            g.cog_row_hash,
            {sql_string(source_name)} AS source,
            {sql_string(source_id)} AS source_id,
            {sql_string(source_period)} AS source_period,
            {sql_string(match_method)} AS match_method,
            {match_score} AS match_score,
            {sql_string(status)} AS status,
            g.geometry,
            sha256(ST_AsBinary(g.geometry)) AS geometry_hash,
            {sql_string(derivation)} AS derivation,
            {sql_string(graph_path)} AS graph_path,
            g.entity_key AS review_key,
            g.entity_key,
            {sql_string(source_snapshot)} AS source_snapshot,
            {sql_string(source_hash)} AS source_hash,
            '' AS candidate_hash,
            {sql_string(review_reason)} AS review_reason,
            {str(approximation).upper()} AS approximation,
            {sql_string(component_id)} AS component_id,
            {_date_sql(source_start)} AS source_start_date,
            {_date_sql(source_end)} AS source_end_date
        FROM g
        WHERE g.geometry IS NOT NULL
          AND ST_IsValid(g.geometry)
          AND NOT ST_IsEmpty(g.geometry)
          AND ST_GeometryType(g.geometry) IN ('POLYGON', 'MULTIPOLYGON'){coverage_condition}
        """
    )
    after = _candidate_count(connection)
    return after > before


def _date_sql(value: Any) -> str:
    if value is None or value == "":
        return "NULL"
    return f"CAST({sql_string(str(value)[:10])} AS DATE)"


def _direct_geometry(cleabs: str) -> str:
    return f"""(
        SELECT CAST(a.geometrie AS GEOMETRY('OGC:CRS84'))
        FROM fc_associated a
        WHERE a.cleabs = {sql_string(cleabs)}
    )"""


def _associated_union(cleabs: list[str]) -> str:
    if len(cleabs) == 1:
        return _direct_geometry(cleabs[0])
    values = ", ".join(sql_string(value) for value in cleabs)
    return f"""(
        SELECT ST_Union_Agg(CAST(a.geometrie AS GEOMETRY('OGC:CRS84')))
        FROM fc_associated a
        WHERE a.cleabs IN ({values})
    )"""


def _difference_geometry(target_cleabs: str, known_cleabs: list[str]) -> str:
    known = ", ".join(sql_string(value) for value in sorted(known_cleabs))
    return f"""(
        SELECT ST_Difference(t.geometrie, u.geometries)
        FROM fc_communes t
        CROSS JOIN (
            SELECT ST_Union_Agg(CAST(a.geometrie AS GEOMETRY('OGC:CRS84'))) AS geometries
            FROM fc_associated a
            WHERE a.cleabs IN ({known})
        ) u
        WHERE t.cleabs = {sql_string(target_cleabs)}
          AND ST_Covers(CAST(t.geometrie AS GEOMETRY('OGC:CRS84')), u.geometries)
    )"""


def _write_exact_candidates(
    connection: duckdb.DuckDBPyConnection,
    plans: list[GroupPlan],
    commune_path: Path,
    associated_path: Path,
) -> tuple[list[GroupPlan], list[dict[str, Any]]]:
    """Write exact/difference candidates and return plans needing Voronoi."""

    associated_hash = file_hash(associated_path)
    commune_hash = file_hash(commune_path)
    fallback: list[GroupPlan] = []
    report: list[dict[str, Any]] = []
    for plan in plans:
        before = _candidate_count(connection)
        absorbed = plan.absorbed
        if absorbed and not _completes_target(
            connection,
            str(plan.target_match["cleabs"]) if plan.target_match else "",
            [str(match["cleabs"]) for match in plan.matches.values()]
            + [value for values in absorbed.values() for value in values],
        ):
            absorbed = {}
        for source in plan.sources:
            match = plan.matches.get(source["entity_key"])
            if match is None:
                continue
            cleabs = str(match["cleabs"])
            parts = [cleabs, *absorbed.get(source["entity_key"], [])]
            associated_inserted = _insert_candidate(
                connection,
                plan=plan,
                source=source,
                source_name="adminexpress_associee_ou_deleguee",
                source_id=",".join(parts),
                match_method="adminexpress_associated_exact",
                derivation=(
                    "adminexpress_associated_current"
                    if len(parts) == 1
                    else "adminexpress_associated_with_absorbed_communes"
                ),
                geometry_sql=_associated_union(parts),
                source_snapshot=associated_hash,
                source_hash=associated_hash,
                approximation=False,
                # Rule evidence: never accepted on its own (the method is not
                # an automatic match), but it no longer forces a human review
                # by principle — the associated-predecessor deduction (R1)
                # produces the target-period candidate that is accepted.
                status="proposed",
                review_reason=(
                    "Admin Express associated contour; evidence for rule R1 "
                    "(associated predecessor of an active terminal)"
                ),
                coverage_cleabs=(
                    str(plan.target_match["cleabs"])
                    if plan.target_match is not None
                    else None
                ),
            )
            if associated_inserted:
                plan.reserved[source["entity_key"]] = cleabs
        if plan.mode == "difference" and plan.target_match is not None:
            unresolved = [
                source
                for source in plan.sources
                if source["entity_key"] not in plan.matches
            ]
            known = [str(match["cleabs"]) for match in plan.matches.values()]
            if len(unresolved) == 1 and known:
                source = unresolved[0]
                snapshot = stable_hash(
                    {
                        "adminexpress_communes": commune_hash,
                        "adminexpress_associated": associated_hash,
                        "known": sorted(known),
                    }
                )
                inserted = _insert_candidate(
                    connection,
                    plan=plan,
                    source=source,
                    source_name="adminexpress_difference",
                    source_id=f"difference:{plan.target_match['cleabs']}:{','.join(sorted(known))}",
                    match_method="adminexpress_difference",
                    derivation="adminexpress_current_minus_associated",
                    geometry_sql=_difference_geometry(
                        str(plan.target_match["cleabs"]), known
                    ),
                    source_snapshot=snapshot,
                    source_hash=snapshot,
                    approximation=True,
                    # Rule R2 evidence: the resolution phase recomputes the
                    # difference dynamically from resolved contours and keeps
                    # this precomputed candidate as a consistency control.
                    status="proposed",
                    review_reason=(
                        "Current Admin Express difference; evidence for rule "
                        "R2 (exact difference), recomputed at resolution time"
                    ),
                    match_score=0.75,
                )
                if inserted:
                    plan.reason = "one missing old contour derived by exact set difference"
                else:
                    plan.mode = "voronoi"
                    plan.reason = "the Admin Express difference is empty, invalid, or not covered by the new contour"
        after = _candidate_count(connection)
        if plan.mode in {"exact", "difference"}:
            report.append(
                {
                    "plan_id": plan.group.plan_id,
                    "event_uri": plan.group.event_uri,
                    "target_entity_key": plan.group.target_key,
                    "mode": plan.mode,
                    "reason": plan.reason,
                    "candidates": after - before,
                }
            )
        else:
            fallback.append(plan)
    return fallback, report


def _place_query(
    names: list[str],
    query_timeout: int,
    bbox: tuple[float, float, float, float] | None = None,
) -> str:
    """Build a bounded Overpass query for place-seed nodes.

    The accepted ``place`` values (city, town, village, hamlet, quarter) are
    the ones the real French communes carry for their seat: former commune
    seats are often tagged ``quarter`` inside the merged commune.

    The optional ``bbox`` is ``(south, west, north, east)`` in degrees and
    restricts the search to the target-commune envelope: place seeds are
    filtered with ``ST_Intersects`` on the new commune anyway, so the bbox
    only removes the planet-wide scan without ever excluding a usable node.
    """

    variants = set().union(*(_name_query_variants(name) for name in names))
    names_regex = "|".join(_escape_regex(name) for name in sorted(variants))
    bbox_clause = ""
    if bbox is not None:
        south, west, north, east = bbox
        bbox_clause = f"({south},{west},{north},{east})"
    return (
        f"[out:json][timeout:{query_timeout}];"
        f'node["place"~"^(city|town|village|hamlet|quarter)$"]["name"~"^({names_regex})$"]{bbox_clause};'
        "out body;"
    )


def _supplementary_name_variants(label: str) -> set[str]:
    """Spellings missing from the first request, which only knows the label's
    own punctuation: OSM often drops the COG hyphens ("Berny sur Noye")."""

    spellings = {label}
    for old, new in (("-", " "), (" ", "-"), ("'", "\u2019"), ("\u0153", "oe")):
        spellings |= {value.replace(old, new) for value in spellings}
    spellings |= {
        "".join(
            char
            for char in unicodedata.normalize("NFD", value)
            if unicodedata.category(char) != "Mn"
        )
        for value in spellings
    }
    return spellings.union(*(_name_query_variants(value) for value in spellings))


def _supplementary_place_query(
    variants: set[str],
    query_timeout: int,
    bbox: tuple[float, float, float, float],
    target_code: str | None,
) -> str:
    """Overpass query completing the seeds of an incomplete plan: more
    spellings, minor places, and the ``admin_centre`` of the target commune."""

    names_regex = "|".join(_escape_regex(name) for name in sorted(variants))
    places = "|".join((*PRIMARY_PLACE_TYPES, *MINOR_PLACE_TYPES))
    south, west, north, east = bbox
    query = (
        f"[out:json][timeout:{query_timeout}];"
        f'node["place"~"^({places})$"]["name"~"^({names_regex})$"]'
        f"({south},{west},{north},{east});out body;"
    )
    if target_code:
        query += (
            'relation["boundary"="administrative"]'
            f'["ref:INSEE"="{_escape_regex(target_code)}"]->.c;'
            '.c out body;node(r.c:"admin_centre");out body;'
        )
    return query


def _commune_geometry_sql(cleabs: str) -> str:
    """Return a single-row CRS84 geometry expression for an Admin Express commune."""

    return (
        "(SELECT CAST(t.geometrie AS GEOMETRY('OGC:CRS84')) FROM fc_communes t "
        f"WHERE t.cleabs = {sql_string(cleabs)})"
    )


def _partition_geometry_sql(plan: GroupPlan) -> str:
    """Geometry the Voronoi cells must tile: the new commune minus the
    reserved associated contours, as rule R4 does."""

    target = _commune_geometry_sql(str(plan.target_match["cleabs"]))  # type: ignore[index]
    if not plan.reserved:
        return target
    values = ", ".join(sql_string(value) for value in sorted(plan.reserved.values()))
    return (
        f"(SELECT ST_CollectionExtract(ST_Difference({target}, "
        "ST_Union_Agg(CAST(a.geometrie AS GEOMETRY('OGC:CRS84')))), 3) "
        f"FROM fc_associated a WHERE a.cleabs IN ({values}))"
    )


def _geometry_bbox(
    connection: duckdb.DuckDBPyConnection, geometry_sql: str
) -> tuple[float, float, float, float] | None:
    """Return the envelope of any single-row geometry expression.

    ``geometry_sql`` must evaluate to exactly one CRS84 geometry (a scalar
    subquery), so callers can pass an Admin Express commune or a resolved
    historical contour alike.
    """

    row = connection.execute(
        f"""
        SELECT
            ST_YMin(({geometry_sql})) AS south,
            ST_XMin(({geometry_sql})) AS west,
            ST_YMax(({geometry_sql})) AS north,
            ST_XMax(({geometry_sql})) AS east
        """
    ).fetchone()
    if row is None or any(value is None for value in row):
        return None
    return tuple(float(value) for value in row)  # type: ignore[return-value]


def _target_bbox(
    connection: duckdb.DuckDBPyConnection, cleabs: str
) -> tuple[float, float, float, float] | None:
    """Return the target-commune envelope as ``(south, west, north, east)``."""

    return _geometry_bbox(connection, _commune_geometry_sql(cleabs))


def _ensure_supplementary_tables(connection: duckdb.DuckDBPyConnection) -> None:
    """Create the tables only the supplementary request fills."""

    connection.execute(
        """
        CREATE TEMPORARY TABLE IF NOT EXISTS fc_minor_place_candidates (
            plan_id VARCHAR,
            source_key VARCHAR,
            node_id BIGINT,
            name VARCHAR,
            ref_insee VARCHAR,
            lon DOUBLE,
            lat DOUBLE,
            response_hash VARCHAR
        )
        """
    )
    connection.execute(
        """
        CREATE TEMPORARY TABLE IF NOT EXISTS fc_admin_centres (
            plan_id VARCHAR,
            node_id BIGINT,
            lon DOUBLE,
            lat DOUBLE,
            response_hash VARCHAR
        )
        """
    )


def _index_place_response(
    connection: duckdb.DuckDBPyConnection,
    request: PlaceSeedRequest,
    payload: dict[str, Any],
    response_hash: str,
) -> None:
    """Index the place nodes and ``admin_centre`` members of one response."""

    elements = payload.get("elements", [])
    centre_ids = {
        member.get("ref")
        for element in elements
        if element.get("type") == "relation"
        for member in element.get("members") or []
        if member.get("type") == "node" and member.get("role") == "admin_centre"
    }
    # A node can be returned twice by a response, or by both requests: a
    # duplicate must not look like an ambiguous homonym.
    seen = {
        (row[0], row[1])
        for row in connection.execute(
            "SELECT source_key, node_id FROM fc_place_candidates WHERE plan_id = ?",
            [request.plan_id],
        ).fetchall()
    }
    rows: dict[str, list[tuple[Any, ...]]] = {
        "fc_place_candidates": [],
        "fc_minor_place_candidates": [],
    }
    centres: dict[Any, tuple[Any, ...]] = {}
    for element in elements:
        if element.get("type") != "node":
            continue
        node_id, lon, lat = element.get("id"), element.get("lon"), element.get("lat")
        if lon is None or lat is None:
            continue
        if node_id in centre_ids:
            centres[node_id] = (request.plan_id, node_id, lon, lat, response_hash)
        tags = element.get("tags") or {}
        name = tags.get("name")
        if tags.get("place") in PRIMARY_PLACE_TYPES:
            table = "fc_place_candidates"
        elif tags.get("place") in MINOR_PLACE_TYPES:
            table = "fc_minor_place_candidates"
        else:
            continue
        if not name:
            continue
        normalized = normalize_label(str(name).replace("\u2019", "'"))
        for source in request.sources:
            if normalized != normalize_label(str(source.get("label") or "")):
                continue
            if (source["entity_key"], node_id) in seen:
                continue
            seen.add((source["entity_key"], node_id))
            rows[table].append(
                (
                    request.plan_id,
                    source["entity_key"],
                    node_id,
                    str(name),
                    tags.get("ref:INSEE"),
                    lon,
                    lat,
                    response_hash,
                )
            )
    for table, values in rows.items():
        if values:
            connection.executemany(
                f"INSERT INTO {table} VALUES (?, ?, ?, ?, ?, ?, ?, ?)", values
            )
    if centres:
        connection.executemany(
            "INSERT INTO fc_admin_centres VALUES (?, ?, ?, ?, ?)",
            list(centres.values()),
        )


def _acquire_place_candidates(
    connection: duckdb.DuckDBPyConnection,
    catalog: EntityCatalog,
    requests: list[PlaceSeedRequest],
    acquisition_config: AcquisitionConfig,
    *,
    raw_dir: Path,
    offline_raw_dir: Path | None,
    offline: bool,
    cache_first: bool,
    qlever_cache_first: bool = False,
    qlever_offline_raw_dir: Path | None = None,
    retry_failed_errors: bool = False,
    supplementary: bool = False,
) -> dict[str, str]:
    """Acquire and index OSM place nodes for the seed requests.

    With ``supplementary``, the responses complete the tables of a previous
    call: the requests are the plans it left without a full seed set.  The
    broader query is a separate request so the cached first-pass responses
    stay valid.

    One request per plan, restricted to the target envelope: each cache
    identity depends on a single request, so adding, removing or changing
    one request never invalidates the requests of the others, and a
    request-level failure blocks only its own case instead of a whole batch.

    Circuit breaker: an endpoint-level failure (Overpass unavailable *and* the
    QLever fallback unavailable or failing too) stops the remaining requests —
    they are reported as failures without any network attempt, so no manifest
    is written for them and the next run queries them afresh.  When the
    fallback serves a request, the run stays out of the Overpass endpoint for
    the remaining requests (the Overpass cache is still consulted first).
    """

    if not supplementary:
        for table in ("fc_place_candidates", "fc_minor_place_candidates"):
            connection.execute(
                f"""
                CREATE OR REPLACE TEMPORARY TABLE {table} (
                    plan_id VARCHAR,
                    source_key VARCHAR,
                    node_id BIGINT,
                    name VARCHAR,
                    ref_insee VARCHAR,
                    lon DOUBLE,
                    lat DOUBLE,
                    response_hash VARCHAR
                )
                """
            )
        connection.execute("DROP TABLE IF EXISTS fc_admin_centres")
    _ensure_supplementary_tables(connection)
    request_kind = "place_seed_supplement" if supplementary else "place_seed"
    raw_dir.mkdir(parents=True, exist_ok=True)
    config = acquisition_config.overpass
    qlever_config = (
        acquisition_config.qlever if acquisition_config.qlever.enabled else None
    )
    session = _new_session(config) if not offline else None
    errors: dict[str, str] = {}
    cog_version = stable_hash(source_file_hashes(catalog))
    resolved = 0
    skipped = 0
    overpass_degraded = False
    stop_reason: str | None = None
    stopped_at: int | None = None
    try:
        for position, request in enumerate(requests, start=1):
            names = sorted(
                {
                    str(source["label"])
                    for source in request.sources
                    if source.get("label")
                }
            )
            if request.target_geometry_sql is None or not names:
                # Without a target contour or place name, no seed can be
                # placed inside the target; the case stays unresolved
                # without querying Overpass.
                skipped += 1
                continue
            bbox = _geometry_bbox(connection, request.target_geometry_sql)
            if bbox is None:
                skipped += 1
                continue
            if supplementary:
                variants = set().union(
                    *(_supplementary_name_variants(name) for name in names)
                )
                query = _supplementary_place_query(
                    variants, config.query_timeout, bbox, request.target_code
                )
                # No plan identifier: step 09 and rule R4 ask the same
                # question under different plans and share the response.
                identities = [{"insee_code": request.target_code, "labels": names}]
                sparql = build_qlever_place_supplement_query(
                    variants,
                    (*PRIMARY_PLACE_TYPES, *MINOR_PLACE_TYPES),
                    request.target_code,
                )
            else:
                query = _place_query(names, config.query_timeout, bbox)
                identities = [
                    {
                        "plan_id": request.plan_id,
                        "labels": names,
                    }
                ]
                sparql = build_qlever_place_query(names)
            qlever_request = (
                QleverRequest(
                    kind=request_kind,
                    query=sparql,
                    bbox=bbox,
                )
                if qlever_config is not None
                else None
            )
            (
                payload,
                response_hash,
                error,
                endpoint_error,
                from_qlever,
            ) = _load_or_fetch_response(
                session=session,
                config=config,
                query=query,
                target_identities=identities,
                cog_version=cog_version,
                raw_dir=raw_dir,
                offline_raw_dir=offline_raw_dir,
                offline=offline,
                cache_first=cache_first,
                qlever_cache_first=qlever_cache_first,
                qlever_offline_raw_dir=qlever_offline_raw_dir,
                retry_failed_errors=retry_failed_errors,
                request_kind=request_kind,
                source="osm",
                qlever_config=qlever_config,
                qlever_request=qlever_request,
                overpass_degraded=overpass_degraded,
            )
            if from_qlever:
                overpass_degraded = True
            if payload is None:
                errors[request.plan_id] = error or "OSM place-node response unavailable"
                if endpoint_error:
                    stop_reason = error or "OSM endpoint unavailable"
                    stopped_at = position
                    logger.error(
                        "French commune place-seed acquisition stopped at plan "
                        "%d/%d: %s",
                        position,
                        len(requests),
                        stop_reason,
                    )
                    break
                continue
            resolved += 1
            _index_place_response(
                connection, request, payload, response_hash or "unknown"
            )
            if position % 50 == 0 or position == len(requests):
                logger.info(
                    "French commune Voronoi seed requests: %d/%d processed, "
                    "%d resolved, %d failed, %d skipped",
                    position,
                    len(requests),
                    resolved,
                    len(errors),
                    skipped,
                )
        if stop_reason is not None and stopped_at is not None:
            # Circuit breaker: the remaining requests were never attempted (no
            # manifest is written for them, so the next run retries them);
            # they are reported as failures without a network attempt.
            for remaining in requests[stopped_at:]:
                errors.setdefault(remaining.plan_id, stop_reason)
    finally:
        if session is not None:
            session.close()
    return errors


def _select_place_seed_for_target(
    connection: duckdb.DuckDBPyConnection,
    plan_id: str,
    entity_key: str,
    insee_code: Any,
    target_geometry_sql: str,
) -> dict[str, Any] | None:
    """Choose one unambiguous OSM node inside the target geometry.

    ``target_geometry_sql`` is a single-row CRS84 geometry expression, so the
    test serves an active Admin Express commune and a resolved historical
    contour alike.  A unique ``ref:INSEE`` match wins over homonymous nodes;
    minor places are considered only when no primary place matches; still
    ambiguous or empty selections return ``None``.
    """

    _ensure_supplementary_tables(connection)
    rows: list[dict[str, Any]] = []
    for table in ("fc_place_candidates", "fc_minor_place_candidates"):
        rows = fetch_dictionary_rows(
            connection,
            f"""
            SELECT
                n.*,
                ST_Intersects(
                    ({target_geometry_sql}),
                    ST_Point(n.lon, n.lat)
                ) AS inside
            FROM {table} n
            WHERE n.plan_id = {sql_string(plan_id)}
              AND n.source_key = {sql_string(entity_key)}
            """,
        )
        rows = [row for row in rows if row.get("inside") is True]
        if rows:
            break
    code_matches = [row for row in rows if row.get("ref_insee") == insee_code]
    if code_matches:
        rows = code_matches
    return rows[0] if len(rows) == 1 else None


def _select_place_seed(
    connection: duckdb.DuckDBPyConnection,
    plan: GroupPlan,
    source: dict[str, Any],
) -> dict[str, Any] | None:
    """Choose one unambiguous OSM node inside the new commune."""

    if plan.target_match is None:
        return None
    return _select_place_seed_for_target(
        connection,
        plan.group.plan_id,
        str(source["entity_key"]),
        source.get("insee_code"),
        _partition_geometry_sql(plan),
    )


def _insert_osm_seed(
    connection: duckdb.DuckDBPyConnection,
    plan_id: str,
    entity_key: str,
    node: dict[str, Any],
) -> None:
    connection.execute(
        f"""
        INSERT INTO fc_voronoi_seeds
        SELECT
            {sql_string(plan_id)},
            {sql_string(entity_key)},
            CAST(ST_Point(lon, lat) AS GEOMETRY('OGC:CRS84')),
            'osm_place',
            'node/' || CAST(node_id AS VARCHAR),
            response_hash
        FROM (
            SELECT * FROM fc_place_candidates
            UNION ALL
            SELECT * FROM fc_minor_place_candidates
        )
        WHERE plan_id = {sql_string(plan_id)}
          AND source_key = {sql_string(entity_key)}
          AND node_id = ?
        """,
        [node["node_id"]],
    )


def _insert_admin_centre_seed(
    connection: duckdb.DuckDBPyConnection,
    plan_id: str,
    source: dict[str, Any],
    target_code: str | None,
    target_geometry_sql: str,
) -> bool:
    """Seed the only unlocated predecessor with the target's ``admin_centre``.

    The caller guarantees that every other predecessor is located.  The
    predecessor must share the target's INSEE code: that code follows the
    seat of the merged commune, so the centre cannot belong to a sibling.
    The centre must be unique, inside the geometry to partition, and not
    already used as a sibling's seed.
    """

    if not target_code or source.get("insee_code") != target_code:
        return False
    _ensure_supplementary_tables(connection)
    nodes = connection.execute(
        f"""
        SELECT DISTINCT node_id, lon, lat, response_hash
        FROM fc_admin_centres
        WHERE plan_id = {sql_string(plan_id)}
          AND ST_Intersects(({target_geometry_sql}), ST_Point(lon, lat))
          AND 'node/' || CAST(node_id AS VARCHAR) NOT IN (
              SELECT seed_id FROM fc_voronoi_seeds
              WHERE plan_id = {sql_string(plan_id)}
          )
        """
    ).fetchall()
    if len(nodes) != 1:
        return False
    node_id, lon, lat, response_hash = nodes[0]
    connection.execute(
        """
        INSERT INTO fc_voronoi_seeds
        SELECT ?, ?, CAST(ST_Point(?, ?) AS GEOMETRY('OGC:CRS84')),
               'osm_admin_centre', ?, ?
        """,
        [plan_id, source["entity_key"], lon, lat, f"node/{node_id}", response_hash],
    )
    return True


def _insert_admin_seed(
    connection: duckdb.DuckDBPyConnection,
    plan: GroupPlan,
    source: dict[str, Any],
    cleabs: str,
    response_hash: str,
) -> None:
    connection.execute(
        f"""
        INSERT INTO fc_voronoi_seeds
        SELECT
            {sql_string(plan.group.plan_id)},
            {sql_string(source['entity_key'])},
            ST_PointOnSurface(CAST(a.geometrie AS GEOMETRY('OGC:CRS84'))),
            'adminexpress_point',
            a.cleabs,
            {sql_string(response_hash)}
        FROM fc_associated a
        WHERE a.cleabs = {sql_string(cleabs)}
        """
    )


def _prepare_voronoi_seeds(
    connection: duckdb.DuckDBPyConnection,
    plans: list[GroupPlan],
    associated_hash: str,
    acquisition_errors: dict[str, str],
    wikidata: WikidataPlaces | None = None,
    absorbed: Mapping[str, Collection[str]] | None = None,
    *,
    last_resort: bool = True,
) -> tuple[list[GroupPlan], list[dict[str, Any]]]:
    """Seed every old commune, or leave the plan unresolved."""

    connection.execute("DROP TABLE IF EXISTS fc_voronoi_seeds")
    connection.execute(
        """
        CREATE TEMPORARY TABLE fc_voronoi_seeds (
            plan_id VARCHAR,
            source_key VARCHAR,
            seed_geometry GEOMETRY('OGC:CRS84'),
            seed_source VARCHAR,
            seed_id VARCHAR,
            response_hash VARCHAR
        )
        """
    )
    ready: list[GroupPlan] = []
    report: list[dict[str, Any]] = []
    for plan in plans:
        if plan.target_match is None:
            report.append(
                {
                    "plan_id": plan.group.plan_id,
                    "event_uri": plan.group.event_uri,
                    "target_entity_key": plan.group.target_key,
                    "mode": "voronoi_unresolved",
                    "reason": plan.reason,
                    "candidates": 0,
                }
            )
            continue
        missing: list[dict[str, Any]] = []
        for source in plan.unknown_sources:
            node = _select_place_seed(connection, plan, source)
            if node is not None:
                _insert_osm_seed(
                    connection, plan.group.plan_id, str(source["entity_key"]), node
                )
                continue
            match = plan.matches.get(source["entity_key"])
            if match is not None:
                # An exact associated contour is a safer seed than an
                # ambiguous homonymous OSM node.
                _insert_admin_seed(
                    connection,
                    plan,
                    source,
                    str(match["cleabs"]),
                    associated_hash,
                )
                continue
            if last_resort and wikidata is not None and wikidata.insert_seed(
                connection,
                plan.group.plan_id,
                source,
                _partition_geometry_sql(plan),
            ):
                continue
            missing.append(source)
        if len(missing) == 1 and _insert_admin_centre_seed(
            connection,
            plan.group.plan_id,
            missing[0],
            plan.target.get("insee_code"),
            _partition_geometry_sql(plan),
        ):
            missing = []
        if missing:
            reason = "missing or ambiguous OSM place seeds for: " + ", ".join(
                str(source.get("label") or source["entity_key"]) for source in missing
            )
            if plan.group.plan_id in acquisition_errors:
                reason += "; " + acquisition_errors[plan.group.plan_id]
            report.append(
                {
                    "plan_id": plan.group.plan_id,
                    "event_uri": plan.group.event_uri,
                    "target_entity_key": plan.group.target_key,
                    "mode": "voronoi_incomplete",
                    "reason": reason,
                    "candidates": 0,
                }
            )
            continue
        if wikidata is not None and absorbed:
            wikidata.insert_absorbed_seeds(
                connection,
                plan.group.plan_id,
                plan.unknown_sources,
                absorbed,
                _partition_geometry_sql(plan),
            )
        ready.append(plan)
    return ready, report


def _acquire_and_prepare_seeds[Plan](
    requests: list[PlaceSeedRequest],
    *,
    acquire: Callable[..., dict[str, str]],
    prepare: Callable[..., tuple[list[Plan], list[dict[str, Any]]]],
) -> tuple[list[Plan], list[dict[str, Any]]]:
    """Seed the plans, retrying the incomplete ones with a broader request.

    A plan whose first request failed is not retried: the circuit breaker and
    the negative cache already decided that no network attempt is due.

    ``prepare`` uses the seats of Wikidata only in its ``last_resort`` call, so
    that a seat OSM locates never depends on them.
    """

    errors = acquire(requests)
    ready, report = prepare(errors, last_resort=False)
    incomplete = {
        row["plan_id"] for row in report if row["mode"] == "voronoi_incomplete"
    }
    if not incomplete:
        return ready, report
    retried = [
        request
        for request in requests
        if request.plan_id in incomplete and request.plan_id not in errors
    ]
    if retried:
        logger.info("Supplementary OSM place-seed requests: %d plans", len(retried))
        errors = {**errors, **acquire(retried, supplementary=True)}
    return prepare(errors, last_resort=True)


def _metric_crs_for_geometry(
    connection: duckdb.DuckDBPyConnection, geometry_sql: str
) -> str:
    """Return a UTM zone CRS for the centroid of any target geometry expression."""

    row = connection.execute(
        f"""
        SELECT
            ST_X(ST_Centroid(({geometry_sql}))),
            ST_Y(ST_Centroid(({geometry_sql})))
        """
    ).fetchone()
    if row is None or row[0] is None or row[1] is None:
        raise ValueError("The target contour has no centroid for a metric CRS")
    longitude, latitude = float(row[0]), float(row[1])
    zone = min(60, max(1, int((longitude + 180) // 6) + 1))
    return f"EPSG:{32600 + zone if latitude >= 0 else 32700 + zone}"


def _compute_voronoi_cells(
    connection: duckdb.DuckDBPyConnection,
    plan: GroupPlan,
    metric_crs: str,
) -> None:
    """Compute one polygonal cell per natural seed in a metric CRS."""

    _compute_voronoi_cells_for_target(
        connection,
        plan.group.plan_id,
        _partition_geometry_sql(plan),
        metric_crs,
    )


def _compute_voronoi_cells_for_target(
    connection: duckdb.DuckDBPyConnection,
    plan_id: str,
    target_geometry_sql: str,
    metric_crs: str,
    *,
    clip_margin_m: float | None = None,
) -> None:
    """Partition any single-row target geometry among the seeded entities.

    ``target_geometry_sql`` is a single-row CRS84 geometry expression, so the
    diagram is restricted to an active Admin Express commune (step 09) or to a
    resolved historical contour (recursive rule R4) alike.

    ``clip_margin_m`` optionally buffers the target in the metric CRS before
    the cells are clipped, for callers that need the partition to tile the
    target exactly.  ``ST_Transform`` moves vertices only, so a curved
    boundary (a parallel in UTM space) becomes a chord and cells clipped
    against it leave a hole along the target edge.  Clipping against the
    buffer instead keeps every cell boundary outside the target, so the final
    intersection with the exact CRS84 target is bounded by the target's own
    straight edges and by the Voronoi bisector shared by neighbouring cells:
    the cells then tile the target without projection artifacts.  The margin
    is ``clip_margin_m`` or 5% of the target diagonal, whichever is larger.
    """

    target_id = sql_string(plan_id)
    crs = sql_string(metric_crs)
    connection.execute(
        f"""
        CREATE OR REPLACE TEMPORARY TABLE fc_voronoi_target_m AS
        SELECT ST_Transform(
            ({target_geometry_sql}), 'OGC:CRS84', {crs}
        ) AS geom_m
        """
    )
    clip_source = "fc_voronoi_target_m"
    if clip_margin_m is not None:
        if clip_margin_m <= 0:
            raise ValueError("The Voronoi clip margin must be positive")
        connection.execute(
            f"""
            CREATE OR REPLACE TEMPORARY TABLE fc_voronoi_clip_m AS
            SELECT ST_Buffer(
                t.geom_m,
                GREATEST(
                    {clip_margin_m!r},
                    0.05 * sqrt(
                        power(ST_XMax(e.envelope) - ST_XMin(e.envelope), 2)
                        + power(ST_YMax(e.envelope) - ST_YMin(e.envelope), 2)
                    )
                )
            ) AS geom_m
            FROM fc_voronoi_target_m t
            CROSS JOIN (
                SELECT ST_Envelope(geom_m) AS envelope
                FROM fc_voronoi_target_m
            ) e
            """
        )
        clip_source = "fc_voronoi_clip_m"
    connection.execute(
        f"""
        CREATE OR REPLACE TEMPORARY TABLE fc_voronoi_seeds_m AS
        SELECT
            source_key,
            seed_source,
            seed_id,
            ST_Transform(seed_geometry, 'OGC:CRS84', {crs}) AS geom_m
        FROM fc_voronoi_seeds
        WHERE plan_id = {target_id}
        """
    )
    connection.execute(
        f"""
        CREATE OR REPLACE TEMPORARY TABLE fc_voronoi_diagram_seeds_m AS
        WITH target AS (
            SELECT ST_Envelope(geom_m) AS envelope
            FROM {clip_source}
        ),
        corners AS (
            SELECT 'anchor/0' AS anchor_id,
                   ST_Point(ST_XMin(envelope), ST_YMin(envelope)) AS geom_m
            FROM target
            UNION ALL
            SELECT 'anchor/1', ST_Point(ST_XMax(envelope), ST_YMin(envelope))
            FROM target
            UNION ALL
            SELECT 'anchor/2', ST_Point(ST_XMax(envelope), ST_YMax(envelope))
            FROM target
            UNION ALL
            SELECT 'anchor/3', ST_Point(ST_XMin(envelope), ST_YMax(envelope))
            FROM target
        ),
        assigned AS (
            SELECT
                c.anchor_id,
                c.geom_m,
                (
                    SELECT s.source_key
                    FROM fc_voronoi_seeds_m s
                    ORDER BY ST_Distance(c.geom_m, s.geom_m), s.source_key, s.seed_id
                    LIMIT 1
                ) AS source_key
            FROM corners c
        )
        SELECT * FROM fc_voronoi_seeds_m
        UNION ALL
        SELECT source_key, 'coverage_anchor', anchor_id, geom_m
        FROM assigned
        """
    )
    connection.execute(
        f"""
        CREATE OR REPLACE TEMPORARY TABLE fc_voronoi_cells_m AS
        WITH diagram AS (
            SELECT source_key, seed_source, seed_id, geom_m
            FROM fc_voronoi_diagram_seeds_m
            WHERE geom_m IS NOT NULL
        ),
        dumped AS (
            SELECT unnest(ST_Dump(d)).geom AS cell
            FROM (
                SELECT ST_VoronoiDiagram(ST_Collect(list(geom_m::GEOMETRY))) AS d
                FROM diagram
            )
        ),
        numbered AS (
            SELECT row_number() OVER () AS cid, cell FROM dumped
        ),
        matched AS (
            SELECT
                n.cid,
                s.source_key,
                s.seed_source,
                s.seed_id,
                row_number() OVER (
                    PARTITION BY n.cid
                    ORDER BY ST_Distance(n.cell, s.geom_m), s.source_key, s.seed_id
                ) AS rn
            FROM numbered n
            CROSS JOIN diagram s
        ),
        aggregated AS (
            SELECT
                m.source_key,
                ST_Union_Agg(n.cell) AS geom_m
            FROM matched m
            JOIN numbered n ON n.cid = m.cid
            WHERE m.rn = 1
            GROUP BY m.source_key
        ),
        natural_seeds AS (
            SELECT
                source_key,
                min(seed_source) AS seed_source,
                min(seed_id) AS seed_id
            FROM fc_voronoi_seeds_m
            WHERE geom_m IS NOT NULL
            GROUP BY source_key
        )
        SELECT
            a.source_key,
            s.seed_source,
            s.seed_id,
            ST_Intersection(a.geom_m, t.geom_m) AS geom_m
        FROM aggregated a
        JOIN natural_seeds s ON s.source_key = a.source_key
        CROSS JOIN {clip_source} t
        """
    )
    connection.execute(
        f"""
        CREATE OR REPLACE TEMPORARY TABLE fc_voronoi_cells AS
        SELECT
            {target_id} AS plan_id,
            source_key,
            seed_source,
            seed_id,
            ST_CollectionExtract(
                ST_Intersection(
                    ST_Transform(geom_m, {crs}, 'OGC:CRS84'),
                    ({target_geometry_sql})
                ),
                3
            ) AS geometry
        FROM fc_voronoi_cells_m
        """
    )


def _voronoi_quality_metrics(
    connection: duckdb.DuckDBPyConnection, target_geometry_sql: str
) -> dict[str, Any] | None:
    """Return coverage and overlap metrics of ``fc_voronoi_cells``.

    The cells of the plan just computed must cover the target geometry
    exactly and never overlap each other.  ``target_geometry_sql`` is a
    single-row CRS84 geometry expression, so the check serves an active
    Admin Express commune and a resolved historical contour alike.
    """

    rows = fetch_dictionary_rows(
        connection,
        f"""
        WITH target AS (
            SELECT ({target_geometry_sql}) AS geometry
        ),
        union_cells AS (
            SELECT ST_Union_Agg(geometry) AS geometry
            FROM fc_voronoi_cells
        ),
        metrics AS (
            SELECT
                ST_Area_Spheroid(t.geometry) AS target_area_m2,
                ST_Area_Spheroid(
                    ST_Difference(t.geometry, u.geometry)
                ) AS missing_area_m2,
                ST_Area_Spheroid(
                    ST_Difference(u.geometry, t.geometry)
                ) AS extra_area_m2,
                ST_Covers(t.geometry, u.geometry) AS exact_covered
            FROM target t
            CROSS JOIN union_cells u
        ),
        pairs AS (
            SELECT ST_Area_Spheroid(
                ST_Intersection(a.geometry, b.geometry)
            ) AS overlap_area_m2
            FROM fc_voronoi_cells a
            JOIN fc_voronoi_cells b ON a.source_key < b.source_key
        )
        SELECT
            m.*,
            (
                SELECT count(*)
                FROM pairs
                WHERE overlap_area_m2 > {VORONOI_OVERLAP_TOLERANCE_M2}
            ) AS overlapping_pairs,
            (SELECT max(overlap_area_m2) FROM pairs) AS max_overlap_area_m2
        FROM metrics m
        """,
    )
    return rows[0] if len(rows) == 1 else None


def _voronoi_coverage_ok(quality: dict[str, Any] | None) -> bool:
    """Whether the cells cover the target without holes or overlaps.

    The final CRS84 intersection can introduce tiny topology artifacts.
    Allow 1 m² or 20 parts per million of the target area, whichever is
    larger, but no meaningful hole.
    """

    if quality is None:
        return False
    if quality["exact_covered"] is True:
        return True
    if (
        quality["missing_area_m2"] is not None
        and quality["extra_area_m2"] is not None
        and quality["target_area_m2"] is not None
        and quality["target_area_m2"] > 0
    ):
        tolerance = max(
            VORONOI_AREA_TOLERANCE_M2,
            quality["target_area_m2"] * VORONOI_AREA_RELATIVE_TOLERANCE,
        )
        return (
            quality["missing_area_m2"] + quality["extra_area_m2"] <= tolerance
        )
    return False


def _insert_voronoi_candidates(
    connection: duckdb.DuckDBPyConnection,
    plans: list[GroupPlan],
    commune_path: Path,
    associated_path: Path,
    cadastre_plans: AbstractSet[str] = frozenset(),
) -> list[dict[str, Any]]:
    """Validate and write the cells of complete seed sets.

    The plans listed in ``cadastre_plans`` already own surveyed cells; the
    others are partitioned by a Voronoi diagram.  Both pass the same coverage
    and overlap validation.
    """

    commune_hash = file_hash(commune_path)
    associated_hash = file_hash(associated_path)
    report: list[dict[str, Any]] = []
    for plan in plans:
        before = _candidate_count(connection)
        try:
            if plan.group.plan_id in cadastre_plans:
                use_cadastre_cells(connection, plan.group.plan_id)
            else:
                metric_crs = _metric_crs_for_geometry(
                    connection, _partition_geometry_sql(plan)
                )
                _compute_voronoi_cells(connection, plan, metric_crs)
        except (duckdb.Error, ValueError) as error:
            report.append(
                {
                    "plan_id": plan.group.plan_id,
                    "event_uri": plan.group.event_uri,
                    "target_entity_key": plan.group.target_key,
                    "mode": "voronoi_invalid",
                    "reason": str(error),
                    "candidates": 0,
                }
            )
            continue
        cells = fetch_dictionary_rows(
            connection,
            f"""
            SELECT
                source_key,
                ST_IsValid(geometry) AS valid,
                ST_IsEmpty(geometry) AS empty,
                ST_GeometryType(geometry) AS geometry_type
            FROM fc_voronoi_cells
            WHERE plan_id = {sql_string(plan.group.plan_id)}
            """,
        )
        expected = {source["entity_key"] for source in plan.unknown_sources}
        valid = (
            {row["source_key"] for row in cells} == expected
            and len(cells) == len(expected)
            and all(
                row["valid"] is True
                and row["empty"] is False
                and row["geometry_type"] in ALLOWED_GEOMETRY_TYPES
                for row in cells
            )
        )
        if not valid:
            report.append(
                {
                    "plan_id": plan.group.plan_id,
                    "event_uri": plan.group.event_uri,
                    "target_entity_key": plan.group.target_key,
                    "mode": "voronoi_invalid",
                    "reason": "Voronoi produced missing, empty, or invalid cells",
                    "candidates": 0,
                }
            )
            continue
        try:
            quality = _voronoi_quality_metrics(
                connection, _partition_geometry_sql(plan)
            )
        except duckdb.Error as error:
            report.append(
                {
                    "plan_id": plan.group.plan_id,
                    "event_uri": plan.group.event_uri,
                    "target_entity_key": plan.group.target_key,
                    "mode": "voronoi_invalid",
                    "reason": f"Voronoi quality validation failed: {error}",
                    "candidates": 0,
                }
            )
            continue
        covered = _voronoi_coverage_ok(quality)
        overlaps_ok = quality is not None and (quality["overlapping_pairs"] or 0) == 0
        if not covered or not overlaps_ok:
            if quality is None:
                detail = "unavailable"
            else:
                missing = quality["missing_area_m2"]
                extra = quality["extra_area_m2"]
                missing_text = f"{missing:.6f}" if missing is not None else "unavailable"
                extra_text = f"{extra:.6f}" if extra is not None else "unavailable"
                detail = (
                    f"missing={missing_text} m², extra={extra_text} m², "
                    f"overlapping_pairs={quality['overlapping_pairs']}"
                )
            report.append(
                {
                    "plan_id": plan.group.plan_id,
                    "event_uri": plan.group.event_uri,
                    "target_entity_key": plan.group.target_key,
                    "mode": "voronoi_invalid",
                    "reason": f"Voronoi coverage/overlap validation failed ({detail})",
                    "candidates": 0,
                }
            )
            continue
        seed_rows = fetch_dictionary_rows(
            connection,
            f"""
            SELECT source_key, seed_source, seed_id, response_hash
            FROM fc_voronoi_seeds
            WHERE plan_id = {sql_string(plan.group.plan_id)}
            ORDER BY seed_source = {sql_string(WIKIDATA_ABSORBED_SEED_SOURCE)} DESC,
                     seed_id
            """,
        )
        # The own seat comes last, hence names the cell.
        seeds_by_source = {row["source_key"]: row for row in seed_rows}
        seed_hashes = sorted({str(row["response_hash"]) for row in seed_rows})
        snapshot = stable_hash(
            {
                "adminexpress_communes": commune_hash,
                "adminexpress_associated": associated_hash,
                "seeds": seed_hashes,
            }
        )
        for source in plan.unknown_sources:
            seed = seeds_by_source.get(source["entity_key"])
            if seed is None:
                continue
            # The cell is an assertion about the COG row, so it carries the
            # row's own period, like the R1-R4 candidates.  Without a start
            # date the period stays "current" and the case goes to review.
            period = _target_period(source)
            surveyed = seed["seed_source"] == CADASTRE_SEED_SOURCE
            _insert_candidate(
                connection,
                plan=plan,
                source=source,
                source_name="cadastre" if surveyed else "osm_voronoi",
                source_id=f"{'cadastre' if surveyed else 'voronoi'}:{plan.group.plan_id}:{source['entity_key']}:{seed['seed_id']}",
                match_method=(
                    CADASTRE_MATCH_METHOD if surveyed else "osm_voronoi_approx"
                ),
                derivation=(
                    "cadastre_section_prefix_partition"
                    if surveyed
                    else "osm_admin_centre_voronoi_with_coverage_anchors"
                    if seed["seed_source"] == "osm_admin_centre"
                    else "wikidata_place_voronoi_with_coverage_anchors"
                    if seed["seed_source"] == WIKIDATA_SEED_SOURCE
                    else "osm_place_voronoi_with_coverage_anchors"
                ),
                geometry_sql=f"""(
                    SELECT geometry FROM fc_voronoi_cells
                    WHERE plan_id = {sql_string(plan.group.plan_id)}
                      AND source_key = {sql_string(source['entity_key'])}
                )""",
                source_snapshot=snapshot,
                source_hash=snapshot,
                approximation=True,
                status="proposed",
                review_reason=(
                    "Cadastral sections grouped by former-commune prefix, clipped to the new Admin Express commune"
                    if surveyed
                    else "Voronoi approximation with bounding-box coverage anchors, clipped to the new Admin Express commune"
                ),
                match_score=CADASTRE_MATCH_SCORE if surveyed else 0.25,
                period=period or ("current", None, None),
            )
        after = _candidate_count(connection)
        report.append(
            {
                "plan_id": plan.group.plan_id,
                "event_uri": plan.group.event_uri,
                "target_entity_key": plan.group.target_key,
                "mode": (
                    "cadastre" if plan.group.plan_id in cadastre_plans else "voronoi"
                ),
                "reason": "Cadastral sections grouped by former-commune prefix; CRS84 coverage/overlap validated"
                if plan.group.plan_id in cadastre_plans
                else "Voronoi cells clipped to the new commune using OSM place seeds and bounding-box coverage anchors; CRS84 coverage/overlap validated",
                "candidates": after - before,
            }
        )
    return report


def build_french_commune_candidates(
    duckdb_connection: duckdb.DuckDBPyConnection,
    current_stored_data: InfoCurrentStoredData,
    output_dir: Path,
    *,
    acquisition_config: AcquisitionConfig | None = None,
    offline: bool = False,
    offline_raw_dir: Path | None = None,
    cache_first: bool = False,
    qlever_cache_first: bool = False,
    qlever_offline_raw_dir: Path | None = None,
    retry_failed_errors: bool = False,
    cadastre_sections: CadastreSections | None = None,
    wikidata_places: WikidataPlaces | None = None,
) -> Path:
    """Build historical French-commune candidates without using OHM.

    Admin Express associated contours and exact set differences are preferred.
    If they cannot determine every old contour, OSM place nodes are acquired
    (or read from the Overpass cache) and used as Voronoi seeds clipped to the
    new commune.  Four bounding-box corners are assigned to the nearest natural
    seed solely to make the diagram cover the complete commune; cells belonging
    to those anchors are merged back into that seed's cell.  Coverage and
    pairwise overlap are validated before export.  A validated cell carries the
    period of its COG row and is accepted automatically when it is the only
    usable candidate of the entity.

    With ``cadastre_sections``, a fusion whose predecessors are all identified
    by cadastral section prefixes gets these surveyed contours instead of
    Voronoi cells (see ``cadastre_contours``).  ``wikidata_places`` locates, by
    INSEE code, the predecessors OSM does not know by name and the communes a
    predecessor had already absorbed.
    """

    if qlever_cache_first and (
        acquisition_config is None or not acquisition_config.qlever.enabled
    ):
        raise ValueError(
            "--qlever-cache-first requires the QLever fallback to be enabled "
            "(qlever.enabled: true in the acquisition config)"
        )

    output_dir = Path(output_dir)
    output_dir.mkdir(parents=True, exist_ok=True)
    catalog = load_entity_catalog(
        duckdb_connection, current_stored_data, include_identities=False
    )
    create_entity_table(duckdb_connection, catalog)
    commune_path, associated_path = _create_input_tables(
        duckdb_connection, current_stored_data
    )
    create_candidate_table(duckdb_connection, FRENCH_COMMUNE_CANDIDATE_TABLE)
    groups = _fusion_groups(catalog)
    plans = _plan_groups(
        duckdb_connection, catalog, groups, commune_path, associated_path
    )
    fallback, report = _write_exact_candidates(
        duckdb_connection, plans, commune_path, associated_path
    )
    if wikidata_places is not None:
        wikidata_places.load(duckdb_connection)
    if fallback and acquisition_config is not None:
        absorbed = absorbed_communes(catalog)
        seed_requests = [
            PlaceSeedRequest(
                plan_id=plan.group.plan_id,
                target_geometry_sql=(
                    _commune_geometry_sql(str(plan.target_match["cleabs"]))
                    if plan.target_match is not None
                    else None
                ),
                sources=plan.sources,
                target_code=plan.target.get("insee_code"),
            )
            for plan in fallback
        ]
        ready, seed_report = _acquire_and_prepare_seeds(
            seed_requests,
            acquire=partial(
                _acquire_place_candidates,
                duckdb_connection,
                catalog,
                acquisition_config=acquisition_config,
                raw_dir=output_dir.parent / "08_processing" / "raw",
                offline_raw_dir=offline_raw_dir,
                offline=offline,
                cache_first=cache_first,
                qlever_cache_first=qlever_cache_first,
                qlever_offline_raw_dir=qlever_offline_raw_dir,
                retry_failed_errors=retry_failed_errors,
            ),
            prepare=lambda errors, *, last_resort: _prepare_voronoi_seeds(
                duckdb_connection,
                fallback,
                file_hash(associated_path),
                errors,
                wikidata_places,
                absorbed,
                last_resort=last_resort,
            ),
        )
        seedable = [plan for plan in fallback if plan.target_match is not None]
        surveyed = build_cadastre_partitions(
            duckdb_connection,
            cadastre_sections,
            CommuneLineage(catalog) if cadastre_sections is not None else None,
            [
                CadastrePlan(
                    plan.group.plan_id,
                    _partition_geometry_sql(plan),
                    plan.unknown_sources,
                )
                for plan in seedable
            ],
        )
        report.extend(row for row in seed_report if row["plan_id"] not in surveyed)
        located = {plan.group.plan_id for plan in ready} | surveyed
        report.extend(
            _insert_voronoi_candidates(
                duckdb_connection,
                [plan for plan in seedable if plan.group.plan_id in located],
                commune_path,
                associated_path,
                surveyed,
            )
        )
    else:
        for plan in fallback:
            report.append(
                {
                    "plan_id": plan.group.plan_id,
                    "event_uri": plan.group.event_uri,
                    "target_entity_key": plan.group.target_key,
                    "mode": "voronoi_required",
                    "reason": plan.reason,
                    "candidates": 0,
                }
            )
    output_path = write_candidate_parquet(
        duckdb_connection,
        output_dir / "contour_candidates_french_communes.parquet",
        FRENCH_COMMUNE_CANDIDATE_TABLE,
    )
    register_candidate_parquet(
        current_stored_data, FRENCH_COMMUNE_CANDIDATES_REGISTRY_KEY, output_path
    )
    plans_by_id = {plan.group.plan_id: plan for plan in plans}
    for row in report:
        row["candidates"] = _plan_candidate_count(
            duckdb_connection, plans_by_id[row["plan_id"]]
        )
    write_csv_atomic(
        output_dir / "french_commune_candidates_report.csv",
        ["plan_id", "event_uri", "target_entity_key", "mode", "reason", "candidates"],
        sorted(report, key=lambda row: row["plan_id"]),
    )
    logger.info(
        "French commune candidates: %d fusion groups, %d requiring Voronoi",
        len(groups),
        len(fallback),
    )
    return output_path
