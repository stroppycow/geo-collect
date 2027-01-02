"""Former-commune seats located by INSEE code in Wikidata.

OpenStreetMap seeds are found by name: a renamed, homonymous or vanished seat
stays unlocated.  Wikidata keeps an item, with its INSEE code and coordinates,
for most suppressed communes.  A point is used only inside the area to
partition, which discards the codes reassigned to another commune.
"""

from __future__ import annotations

import csv
import logging
import math
import re
import shutil
from collections import defaultdict
from collections.abc import Collection, Iterable, Mapping
from pathlib import Path
from typing import Any

import duckdb
import requests

from ..acquisition.suppliers.wikidata import WikidataSupplierConfig
from ..contours.acquisition import write_response_manifest
from ..contours.model import file_hash
from .frugal_http import RemoteEndpointError, RemoteRequestError, post_with_policy

logger = logging.getLogger(__name__)

WIKIDATA_SEED_SOURCE = "wikidata_place"
WIKIDATA_ABSORBED_SEED_SOURCE = "wikidata_absorbed_place"
PLACES_TABLE = "wikidata_commune_places"
RESPONSE_NAME = "wikidata-communes.csv"
MANIFEST_NAME = "wikidata-communes.manifest.json"
# Items sharing a code (a commune and the one it became) describe one seat
# when they are this close.
SAME_SEAT_KM = 1.5

QUERY = (
    "PREFIX wdt: <http://www.wikidata.org/prop/direct/>\n"
    "SELECT ?code ?item ?point WHERE {\n"
    "  ?item wdt:P374 ?code ; wdt:P625 ?point .\n"
    "}"
)
_POINT = re.compile(r"POINT\s*\(\s*([-\d.eE]+)\s+([-\d.eE]+)\s*\)", re.IGNORECASE)

Place = tuple[str, float, float]


def _distance_km(left: Place, right: Place) -> float:
    dx = (left[1] - right[1]) * math.cos(math.radians((left[2] + right[2]) / 2))
    return 111.32 * math.hypot(dx, left[2] - right[2])


class WikidataPlaces:
    """Cache-first coordinates: supplied directory, step cache, then network."""

    def __init__(
        self,
        config: WikidataSupplierConfig,
        raw_dir: Path,
        *,
        supplied_dir: Path | None = None,
        offline: bool = False,
    ) -> None:
        self._config = config
        self._raw_dir = Path(raw_dir)
        self._supplied_dir = supplied_dir
        self._offline = offline
        self._places: dict[str, list[Place]] | None = None
        self.response_hash = ""

    def _local(self) -> Path | None:
        target = self._raw_dir / RESPONSE_NAME
        if self._supplied_dir is not None:
            supplied = self._supplied_dir / RESPONSE_NAME
            if supplied.is_file():
                if supplied.resolve() != target.resolve():
                    self._raw_dir.mkdir(parents=True, exist_ok=True)
                    shutil.copy2(supplied, target)
                    manifest = supplied.with_name(MANIFEST_NAME)
                    if manifest.is_file():
                        shutil.copy2(manifest, target.with_name(MANIFEST_NAME))
                return target
        return target if target.is_file() else None

    def _download(self) -> Path | None:
        config = self._config
        try:
            with requests.Session() as session:
                response = post_with_policy(
                    session=session,
                    url=config.endpoint_url,
                    data={"query": QUERY},
                    headers={"User-Agent": config.user_agent, "Accept": "text/csv"},
                    timeout=(config.connect_timeout, config.read_timeout),
                    source_name="Wikidata",
                    min_request_interval_seconds=config.min_request_interval_seconds,
                    rate_limit_wait_seconds=config.rate_limit_wait_seconds,
                    server_error_max_retries=config.max_retries,
                    backoff_factor=config.backoff_factor,
                )
        except (RemoteEndpointError, RemoteRequestError) as error:
            logger.warning("Wikidata commune coordinates unavailable: %s", error)
            return None
        rows = response.content.count(b"\n") - 1
        if rows < config.min_rows:
            logger.warning("Wikidata response ignored: only %d rows", rows)
            return None
        self._raw_dir.mkdir(parents=True, exist_ok=True)
        target = self._raw_dir / RESPONSE_NAME
        partial = target.with_suffix(".part")
        partial.write_bytes(response.content)
        partial.replace(target)
        write_response_manifest(
            target.with_name(MANIFEST_NAME),
            source="wikidata",
            endpoint=config.endpoint_url,
            canonical_request={"query": QUERY},
            targets=[],
            cog_version=None,
            raw_path=target,
            snapshot=None,
        )
        return target

    def load(self, connection: duckdb.DuckDBPyConnection) -> None:
        """Read the response once and expose it as ``wikidata_commune_places``."""

        if self._places is not None:
            return
        places: dict[str, set[Place]] = defaultdict(set)
        path = self._local()
        if path is None and not self._offline:
            path = self._download()
        if path is not None:
            with path.open(encoding="utf-8", newline="") as stream:
                for row in csv.DictReader(stream):
                    point = _POINT.search(row.get("point") or "")
                    code = (row.get("code") or "").strip().zfill(5)
                    if point is not None and len(code) == 5:
                        item = (row.get("item") or "").rsplit("/", 1)[-1]
                        places[code].add(
                            (item, float(point.group(1)), float(point.group(2)))
                        )
            self.response_hash = file_hash(path)
        # An absorbed commune sometimes carries a copy of the coordinates of the
        # merged one: a shared point belongs to the oldest item only.
        owner: dict[tuple[float, float], tuple[int, str]] = {}
        for items in places.values():
            for item, lon, lat in items:
                rank = (len(item), item)
                owner[lon, lat] = min(owner.get((lon, lat), rank), rank)
        owned = {
            code: {place for place in items if owner[place[1:]][1] == place[0]}
            for code, items in places.items()
        }
        self._places = {
            # Another item of the same code at the same point changes nothing.
            code: sorted(items, key=lambda place: (len(place[0]), place))
            for code, items in owned.items()
            if items
        }
        logger.info("Wikidata: coordinates for %d INSEE codes", len(self._places))
        connection.execute(
            f"CREATE OR REPLACE TEMPORARY TABLE {PLACES_TABLE} "
            "(code VARCHAR, item VARCHAR, lon DOUBLE, lat DOUBLE)"
        )
        values = [
            (code, *place) for code, items in self._places.items() for place in items
        ]
        if values:
            codes, items, lons, lats = (list(column) for column in zip(*values, strict=True))
            connection.execute(
                f"INSERT INTO {PLACES_TABLE} "
                "SELECT unnest(?::VARCHAR[]), unnest(?::VARCHAR[]), "
                "unnest(?::DOUBLE[]), unnest(?::DOUBLE[])",
                [codes, items, lons, lats],
            )

    def locate(
        self, connection: duckdb.DuckDBPyConnection, code: Any, area_sql: str
    ) -> Place | None:
        """Return the only seat of ``code`` inside the area, if there is one."""

        self.load(connection)
        inside = [
            place
            for place in (self._places or {}).get(str(code), [])
            if (
                found := connection.execute(
                    f"SELECT ST_Intersects(({area_sql}), ST_Point(?, ?))",
                    [place[1], place[2]],
                ).fetchone()
            )
            is not None
            and found[0] is True
        ]
        if not inside or any(
            _distance_km(inside[0], other) > SAME_SEAT_KM for other in inside[1:]
        ):
            return None
        return inside[0]

    def insert_seed(
        self,
        connection: duckdb.DuckDBPyConnection,
        plan_id: str,
        source: Mapping[str, Any],
        area_sql: str,
        *,
        code: str | None = None,
    ) -> bool:
        """Seed ``source`` at its own seat, or at the one of ``code``."""

        place = self.locate(connection, code or source.get("insee_code"), area_sql)
        if place is None:
            return False
        connection.execute(
            """
            INSERT INTO fc_voronoi_seeds
            SELECT ?, ?, CAST(ST_Point(?, ?) AS GEOMETRY('OGC:CRS84')), ?, ?, ?
            """,
            [
                plan_id,
                str(source["entity_key"]),
                place[1],
                place[2],
                WIKIDATA_ABSORBED_SEED_SOURCE if code else WIKIDATA_SEED_SOURCE,
                f"wikidata/{place[0]}",
                self.response_hash,
            ],
        )
        return True

    def insert_absorbed_seeds(
        self,
        connection: duckdb.DuckDBPyConnection,
        plan_id: str,
        sources: Iterable[Mapping[str, Any]],
        absorbed: Mapping[str, Collection[str]],
        area_sql: str,
    ) -> None:
        """Add the seats of the communes each source had already absorbed.

        With its own seat alone, a merged commune would get a cell around it
        and lose the villages it had absorbed to its neighbours.
        """

        rows = list(sources)
        claims: dict[str, list[Mapping[str, Any]]] = defaultdict(list)
        for source in rows:
            for code in absorbed.get(str(source["entity_key"]), ()):
                claims[code].append(source)
        own = {str(source.get("insee_code")) for source in rows}
        for code, owners in sorted(claims.items()):
            if len(owners) == 1 and code not in own:
                self.insert_seed(connection, plan_id, owners[0], area_sql, code=code)
