"""Former-commune contours read from the prefixes of cadastral sections.

When a commune is absorbed, its cadastral sections usually keep a prefix equal
to the last three digits of its INSEE code; the sections of the seat keep
``000``.  The union of the sections sharing a prefix is therefore the surveyed
contour of the former commune, which is preferable to a Voronoi cell.

The prefix is a convention, not a guarantee: many communes merged before the
1970s were re-surveyed without prefix, and a few prefixes are wrong.  A fusion
is thus partitioned only when *every* unknown predecessor owns at least one
prefix, *every* significant prefix belongs to exactly one predecessor, the
sections tile the target almost exactly, and no located OSM place node falls in
a sibling's cell.  Otherwise the caller keeps its Voronoi fallback.
"""

from __future__ import annotations

import logging
import shutil
from collections import defaultdict
from collections.abc import Iterable, Mapping, Sequence
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import duckdb
import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

from ..acquisition.suppliers.cadastre import CadastreSupplierConfig
from ..contours.acquisition import write_response_manifest
from ..contours.deduction import _event_groups
from ..contours.entities import EntityCatalog
from ..contours.model import file_hash
from ..contours.store import sql_string

logger = logging.getLogger(__name__)

CADASTRE_SEED_SOURCE = "cadastre_section_prefix"
CADASTRE_MATCH_METHOD = "cadastre_section_prefix"
CADASTRE_DERIVED_MATCH_METHOD = "cog_cadastre_partition"
CADASTRE_MATCH_SCORE = 0.9

PIECES_TABLE = "fc_cadastre_pieces"
CELLS_TABLE = "fc_cadastre_cells"
SEAT_PREFIX = "000"

# Sections and Admin Express are digitized independently: their common border
# never matches exactly, but larger shares reveal a wrong attribution.
MAX_GAP_SHARE = 0.05
MAX_OVERLAP_SHARE = 0.01
# A prefix belongs to the partitioned area when most of it lies inside; the
# remainder of a neighbouring prefix is only digitization noise.
MIN_INSIDE_SHARE = 0.5
MAX_UNATTRIBUTED_SHARE = 0.01
# Successive distances (degrees, about 20 m to 2 km) at which each cell claims
# the slivers next to it.
SLIVER_BUFFERS = (0.0002, 0.001, 0.005, 0.02)


@dataclass(frozen=True)
class CadastrePlan:
    """One area to partition among predecessors (step 09 or rule R4)."""

    plan_id: str
    target_geometry_sql: str
    sources: tuple[Mapping[str, Any], ...]


class CommuneLineage:
    """Backward and forward closure of the qualified commune events."""

    def __init__(self, catalog: EntityCatalog) -> None:
        self._rows = {
            row["entity_key"]: row
            for row in catalog.rows
            if row.get("registry_key") == "insee_communes"
        }
        self._before: dict[str, set[str]] = defaultdict(set)
        self._after: dict[str, set[str]] = defaultdict(set)
        for event in _event_groups(catalog):
            for old, new in event.edges:
                if old in self._rows and new in self._rows:
                    self._before[new].add(old)
                    self._after[old].add(new)

    @staticmethod
    def _closure(key: str, graph: Mapping[str, set[str]]) -> set[str]:
        seen = {key}
        stack = [key]
        while stack:
            for other in graph.get(stack.pop(), ()):
                if other not in seen:
                    seen.add(other)
                    stack.append(other)
        return seen

    def prefixes(self, key: str) -> set[str]:
        """Prefixes that can designate a commune or one it absorbed before."""

        return {
            str(self._rows[item]["insee_code"])[-3:]
            for item in self._closure(key, self._before)
            if item in self._rows and self._rows[item].get("insee_code")
        }

    def active_codes(self, key: str) -> set[str]:
        """INSEE codes of the current communes holding the territory."""

        return {
            str(self._rows[item]["insee_code"])
            for item in self._closure(key, self._after)
            if item in self._rows
            and self._rows[item].get("insee_code")
            and not self._rows[item].get("end_date")
        }


class CadastreSections:
    """Cache-first access to the section files of the current communes.

    Lookup order: supplied directory, step raw directory, then the network
    unless ``offline``.  A missing file only leaves its plans to the fallback.
    """

    def __init__(
        self,
        config: CadastreSupplierConfig,
        raw_dir: Path,
        *,
        supplied_dir: Path | None = None,
        offline: bool = False,
    ) -> None:
        self._config = config
        self._raw_dir = Path(raw_dir)
        self._supplied_dir = supplied_dir
        self._offline = offline
        self._loaded: dict[str, str | None] = {}
        self._failures = 0

    def _filename(self, code: str) -> str:
        return f"cadastre-{self._config.snapshot}-{code}-sections.json.gz"

    def _manifest(self, name: str) -> str:
        return name.removesuffix(".json.gz") + ".manifest.json"

    def _url(self, code: str) -> str:
        department = code[:3] if code.startswith("97") else code[:2]
        return (
            f"{self._config.base_url}/{self._config.snapshot}/geojson/communes/"
            f"{department}/{code}/cadastre-{code}-sections.json.gz"
        )

    def _download(self, session: requests.Session, code: str) -> Path | None:
        if self._failures >= self._config.max_consecutive_failures:
            return None
        target = self._raw_dir / self._filename(code)
        url = self._url(code)
        try:
            response = session.get(
                url,
                headers={"User-Agent": self._config.user_agent},
                timeout=(self._config.connect_timeout, self._config.read_timeout),
            )
            if response.status_code == 404:
                logger.info("No cadastre section file for commune %s", code)
                self._failures = 0
                return None
            response.raise_for_status()
        except requests.exceptions.RequestException as error:
            self._failures += 1
            logger.warning("Cadastre sections of %s unavailable: %s", code, error)
            return None
        self._failures = 0
        partial = target.with_suffix(".part")
        partial.write_bytes(response.content)
        partial.replace(target)
        write_response_manifest(
            target.with_name(self._manifest(target.name)),
            source="cadastre",
            endpoint=self._config.base_url,
            canonical_request={"url": url},
            targets=[code],
            cog_version=None,
            raw_path=target,
            snapshot=self._config.snapshot,
        )
        return target

    def _local(self, code: str) -> Path | None:
        name = self._filename(code)
        target = self._raw_dir / name
        supplied = self._supplied_dir / name if self._supplied_dir else None
        if supplied is not None and supplied.is_file():
            if supplied.resolve() != target.resolve():
                shutil.copy2(supplied, target)
                manifest = supplied.with_name(self._manifest(name))
                if manifest.is_file():
                    shutil.copy2(manifest, target.with_name(manifest.name))
            return target
        return target if target.is_file() else None

    def load(
        self, connection: duckdb.DuckDBPyConnection, codes: Iterable[str]
    ) -> dict[str, str | None]:
        """Load the per-prefix unions; return the response hash per commune."""

        connection.execute(
            f"""
            CREATE TEMPORARY TABLE IF NOT EXISTS {PIECES_TABLE} (
                commune_code VARCHAR, prefix VARCHAR,
                geometry GEOMETRY('OGC:CRS84')
            )
            """
        )
        wanted = sorted(set(codes) - set(self._loaded))
        if wanted:
            self._raw_dir.mkdir(parents=True, exist_ok=True)
            paths = {code: self._local(code) for code in wanted}
            absent = [code for code, path in paths.items() if path is None]
            if absent and not self._offline:
                logger.info("Downloading %d cadastre section files", len(absent))
                adapter = HTTPAdapter(
                    max_retries=Retry(
                        total=self._config.max_retries,
                        backoff_factor=self._config.backoff_factor,
                        status_forcelist=[429, 500, 502, 503, 504],
                    ),
                    pool_maxsize=self._config.max_workers,
                )
                with requests.Session() as session:
                    session.mount("https://", adapter)
                    with ThreadPoolExecutor(self._config.max_workers) as pool:
                        paths.update(
                            zip(
                                absent,
                                pool.map(
                                    lambda code: self._download(session, code), absent
                                ),
                                strict=True,
                            )
                        )
            for code in wanted:
                self._loaded[code] = self._insert(connection, code, paths[code])
        return self._loaded

    @staticmethod
    def _insert(
        connection: duckdb.DuckDBPyConnection, code: str, path: Path | None
    ) -> str | None:
        if path is None:
            return None
        try:
            connection.execute(
                f"""
                INSERT INTO {PIECES_TABLE}
                SELECT ?, prefix, CAST(ST_CollectionExtract(
                    ST_Union_Agg(geometry), 3) AS GEOMETRY('OGC:CRS84'))
                FROM (
                    SELECT
                        feature->'properties'->>'prefixe' AS prefix,
                        ST_MakeValid(ST_GeomFromGeoJSON(feature->'geometry'))
                            AS geometry
                    FROM (
                        SELECT unnest(features) AS feature
                        FROM read_json(
                            {sql_string(str(path.resolve()))},
                            format = 'unstructured',
                            columns = {{features: 'JSON[]'}},
                            maximum_object_size = 200000000
                        )
                    )
                )
                WHERE prefix IS NOT NULL
                GROUP BY prefix
                """,
                [code],
            )
        except duckdb.Error as error:
            logger.warning("Unreadable cadastre sections for %s: %s", code, error)
            return None
        return file_hash(path)


def _scalar(connection: duckdb.DuckDBPyConnection, sql: str) -> float:
    row = connection.execute(sql).fetchone()
    return float(row[0]) if row is not None and row[0] is not None else 0.0


def _attribute(
    pieces: Sequence[tuple[str, float, float]],
    prefixes: Mapping[str, set[str]],
    area: float,
) -> dict[str, list[str]] | str:
    """Give each prefix to its only possible predecessor, or say why not.

    ``pieces`` holds ``(prefix, total area, area inside the target)``.
    """

    owned: dict[str, list[str]] = {key: [] for key in prefixes}
    for prefix, total, inside in pieces:
        if total <= 0 or inside < MIN_INSIDE_SHARE * total:
            continue
        owners = [key for key, values in prefixes.items() if prefix in values]
        if len(owners) == 1:
            owned[owners[0]].append(prefix)
        elif inside > MAX_UNATTRIBUTED_SHARE * area:
            return f"cadastral prefix {prefix} is not attributable to one predecessor"
    if any(not values for values in owned.values()):
        return "a predecessor has no cadastral prefix"
    return owned


def _partition(
    connection: duckdb.DuckDBPyConnection,
    plan: CadastrePlan,
    commune_code: str,
    prefixes: Mapping[str, set[str]],
) -> dict[str, list[str]] | str:
    """Write one cell per predecessor, or return the reason of the refusal."""

    connection.execute(
        f"""
        CREATE OR REPLACE TEMPORARY TABLE fc_cadastre_target AS
        SELECT ({plan.target_geometry_sql}) AS geometry
        """
    )
    area = _scalar(connection, "SELECT ST_Area(geometry) FROM fc_cadastre_target")
    if area <= 0:
        return "empty partition target"
    pieces = connection.execute(
        f"""
        SELECT p.prefix, ST_Area(p.geometry),
               ST_Area(ST_Intersection(p.geometry, t.geometry))
        FROM {PIECES_TABLE} p, fc_cadastre_target t
        WHERE p.commune_code = ?
        ORDER BY p.prefix
        """,
        [commune_code],
    ).fetchall()
    owned = _attribute(pieces, prefixes, area)
    if isinstance(owned, str):
        return owned

    connection.execute(
        """
        CREATE OR REPLACE TEMPORARY TABLE fc_cadastre_work (
            rank INTEGER, source_key VARCHAR,
            base GEOMETRY('OGC:CRS84'), geometry GEOMETRY('OGC:CRS84')
        )
        """
    )
    for rank, (key, values) in enumerate(sorted(owned.items())):
        listed = ", ".join(sql_string(value) for value in values)
        connection.execute(
            f"""
            INSERT INTO fc_cadastre_work
            SELECT ?, ?, geometry, geometry FROM (
                SELECT ST_CollectionExtract(ST_Intersection(
                    ST_Union_Agg(p.geometry), any_value(t.geometry)), 3) AS geometry
                FROM {PIECES_TABLE} p, fc_cadastre_target t
                WHERE p.commune_code = ? AND p.prefix IN ({listed})
            )
            """,
            [rank, key, commune_code],
        )
    total = _scalar(connection, "SELECT sum(ST_Area(base)) FROM fc_cadastre_work")
    union = _scalar(
        connection, "SELECT ST_Area(ST_Union_Agg(base)) FROM fc_cadastre_work"
    )
    if total - union > MAX_OVERLAP_SHARE * area:
        return "cadastral cells overlap"
    if area - union > MAX_GAP_SHARE * area:
        return f"cadastral sections leave {100 * (area - union) / area:.1f}% uncovered"

    # A located place node inside a sibling's cell contradicts the prefixes.
    # The admin_centre seeds are assumptions, hence not evidence.
    misplaced = connection.execute(
        """
        SELECT count(*) FROM fc_voronoi_seeds s
        JOIN fc_cadastre_work w ON w.source_key <> s.source_key
        WHERE s.plan_id = ? AND s.seed_source = 'osm_place'
          AND ST_Contains(w.base, s.seed_geometry)
        """,
        [plan.plan_id],
    ).fetchone()
    if misplaced is not None and misplaced[0]:
        return "an OSM place node contradicts the cadastral prefixes"

    ranks = range(len(owned))
    for rank in ranks:
        connection.execute(
            """
            UPDATE fc_cadastre_work SET geometry = ST_CollectionExtract(
                ST_Difference(geometry, (
                    SELECT coalesce(ST_Union_Agg(o.geometry),
                                    ST_GeomFromText('POLYGON EMPTY'))
                    FROM fc_cadastre_work o WHERE o.rank < ?)), 3)
            WHERE rank = ?
            """,
            [rank, rank],
        )
    connection.execute(
        """
        CREATE OR REPLACE TEMPORARY TABLE fc_cadastre_gap AS
        SELECT ST_Difference(t.geometry,
            (SELECT ST_Union_Agg(geometry) FROM fc_cadastre_work)) AS geometry
        FROM fc_cadastre_target t
        """
    )
    # The last pass gives whatever is left to the first cell: at this point it
    # can only be a remote sliver, already bounded by MAX_GAP_SHARE.
    for distance in (*SLIVER_BUFFERS, None):
        for rank in ranks:
            claim = (
                "g.geometry"
                if distance is None
                else f"ST_Intersection(g.geometry, ST_Buffer(w.base, {distance}))"
            )
            connection.execute(
                f"""
                UPDATE fc_cadastre_work w SET geometry = ST_CollectionExtract(
                    ST_Union(w.geometry, {claim}), 3)
                FROM fc_cadastre_gap g
                WHERE w.rank = ? AND NOT ST_IsEmpty(g.geometry)
                """,
                [rank],
            )
            connection.execute(
                """
                UPDATE fc_cadastre_gap SET geometry = ST_Difference(geometry,
                    (SELECT geometry FROM fc_cadastre_work WHERE rank = ?))
                """,
                [rank],
            )
    connection.execute(
        f"""
        INSERT INTO {CELLS_TABLE}
        SELECT ?, w.source_key, ST_CollectionExtract(
            ST_Intersection(w.geometry, t.geometry), 3)
        FROM fc_cadastre_work w, fc_cadastre_target t
        """,
        [plan.plan_id],
    )
    return owned


def build_cadastre_partitions(
    connection: duckdb.DuckDBPyConnection,
    sections: CadastreSections | None,
    lineage: CommuneLineage | None,
    plans: Sequence[CadastrePlan],
) -> set[str]:
    """Partition the plans the cadastre determines; return their identifiers.

    ``fc_voronoi_seeds`` must hold the located seeds of the plans.  For a
    solved plan they are replaced by one ``cadastre_section_prefix`` row per
    predecessor, which carries the provenance of the cell.
    """

    connection.execute(
        f"""
        CREATE OR REPLACE TEMPORARY TABLE {CELLS_TABLE} (
            plan_id VARCHAR, source_key VARCHAR, geometry GEOMETRY('OGC:CRS84')
        )
        """
    )
    if sections is None or lineage is None or not plans:
        return set()
    connection.execute("SET geometry_always_xy = true")
    commune_by_plan: dict[str, str] = {}
    for plan in plans:
        codes = [lineage.active_codes(str(row["entity_key"])) for row in plan.sources]
        common = set.union(*codes)
        if len(common) == 1:
            commune_by_plan[plan.plan_id] = common.pop()
    hashes = sections.load(connection, commune_by_plan.values())
    solved: set[str] = set()
    refusals: dict[str, int] = defaultdict(int)
    for plan in plans:
        code = commune_by_plan.get(plan.plan_id)
        response_hash = hashes.get(code) if code is not None else None
        if code is None or response_hash is None:
            refusals["no cadastre file"] += 1
            continue
        prefixes: dict[str, set[str]] = {}
        for row in plan.sources:
            key = str(row["entity_key"])
            prefixes[key] = lineage.prefixes(key)
            if code[-3:] in prefixes[key]:
                prefixes[key] = prefixes[key] | {SEAT_PREFIX}
        try:
            owned = _partition(connection, plan, code, prefixes)
        except duckdb.Error as error:
            owned = f"cadastral geometry error: {error}"
        if isinstance(owned, str):
            refusals[owned if len(owned) < 60 else owned[:60]] += 1
            logger.debug("Cadastre refused for %s: %s", plan.plan_id, owned)
            continue
        connection.execute(
            "DELETE FROM fc_voronoi_seeds WHERE plan_id = ?", [plan.plan_id]
        )
        connection.executemany(
            """
            INSERT INTO fc_voronoi_seeds
            SELECT ?, ?, NULL, ?, ?, ?
            """,
            [
                (
                    plan.plan_id,
                    key,
                    CADASTRE_SEED_SOURCE,
                    f"cadastre:{code}:{'+'.join(values)}",
                    response_hash,
                )
                for key, values in sorted(owned.items())
            ],
        )
        solved.add(plan.plan_id)
    logger.info(
        "Cadastre partitions: %d/%d plans solved; refusals: %s",
        len(solved),
        len(plans),
        dict(sorted(refusals.items(), key=lambda item: -item[1])[:6]),
    )
    return solved


def use_cadastre_cells(connection: duckdb.DuckDBPyConnection, plan_id: str) -> None:
    """Expose the cells of one solved plan like freshly computed Voronoi ones."""

    connection.execute(
        f"""
        CREATE OR REPLACE TEMPORARY TABLE fc_voronoi_cells AS
        SELECT plan_id, source_key, {sql_string(CADASTRE_SEED_SOURCE)} AS seed_source,
               CAST(NULL AS VARCHAR) AS seed_id, geometry
        FROM {CELLS_TABLE} WHERE plan_id = {sql_string(plan_id)}
        """
    )
