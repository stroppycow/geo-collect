"""Cache-first QLever lookups (``--qlever-cache-first``).

Covers ``_load_or_fetch_response`` with ``qlever_cache_first``: the Overpass
cache stays first, a current cached QLever response is served without any
network access (the provided offline cache is copied into the step cache, the
step cache is served as-is), a miss follows the usual Overpass pipeline, and
a cache hit never degrades the run.  Plus the ``acquire_osm_candidates`` and
``build_french_commune_candidates`` wiring and the CLI/main flag validations.
"""

from __future__ import annotations

import json
import tempfile
import unittest
from pathlib import Path
from typing import Any
from unittest.mock import patch

import duckdb

from rnipp_geo_data_collector.acquisition.config import AcquisitionConfig
from rnipp_geo_data_collector.acquisition.suppliers.overpass.config import (
    OverpassSupplierConfig,
)
from rnipp_geo_data_collector.acquisition.suppliers.qlever.config import (
    QleverSupplierConfig,
)
from rnipp_geo_data_collector.contours.acquisition import (
    cache_paths,
    request_identity,
    write_json_response,
    write_response_manifest,
)
from rnipp_geo_data_collector.contours.entities import (
    load_entity_catalog,
    source_file_hashes,
)
from rnipp_geo_data_collector.contours.model import stable_hash
from rnipp_geo_data_collector.main import (
    _parse_offline_sources,
    _resolve_qlever_offline_raw_dir,
    collect_geo_data,
)
from rnipp_geo_data_collector.metadata import InfoCurrentStoredData
from rnipp_geo_data_collector.processings.french_commune_candidates import (
    build_french_commune_candidates,
)
from rnipp_geo_data_collector.processings.osm_candidates import (
    _load_or_fetch_response,
    _missing_active_targets,
    _target_identity,
    acquire_osm_candidates,
)
from rnipp_geo_data_collector.processings.qlever_fallback import (
    QleverRequest,
    build_qlever_place_query,
    build_qlever_ref_insee_query,
    convert_boundary_response,
    qlever_canonical_request,
)
from tests.test_contour_pipeline import make_registry, row
from tests.test_qlever_fallback import (
    NODE_URI,
    RELATION_URI,
    boundary_row,
    literal,
    sparql_result,
    uri,
)

OVERPASS_QUERY = "[out:json][timeout:300];ref-insee-query;"
PLACE_QUERY = "[out:json][timeout:300];place-query;"
QLEVER_SPARQL = sparql_result([boundary_row(RELATION_URI, insee="01001")])
QLEVER_PAYLOAD = convert_boundary_response(QLEVER_SPARQL)
RETRIEVED_AT = "2026-12-28T12:00:00+00:00"
PLACE_BBOX = (48.0, 1.0, 49.0, 3.0)
OTHER_BBOX = (47.0, 0.0, 48.0, 1.0)


def manifests_in(directory: Path) -> list[dict[str, Any]]:
    return [
        json.loads(path.read_text(encoding="utf-8"))
        for path in sorted(directory.glob("*.manifest.json"))
    ]


class QleverCacheFirstLoadTests(unittest.TestCase):
    """``_load_or_fetch_response`` with ``qlever_cache_first``."""

    def setUp(self) -> None:
        self.temporary = tempfile.TemporaryDirectory()
        self.root = Path(self.temporary.name)
        self.raw_dir = self.root / "raw"
        self.offline_dir = self.root / "offline"
        self.overpass_config = OverpassSupplierConfig(error_retry_after_seconds=3600.0)
        self.qlever_config = QleverSupplierConfig()
        self.targets = [
            {
                "entity_key": "01001#commune",
                "entity_uri": "uri/01001",
                "insee_code": "01001",
                "cog_row_hash": "rowhash",
            }
        ]
        self.qlever_request = QleverRequest(
            kind="ref:insee", query=build_qlever_ref_insee_query(["01001"])
        )

    def tearDown(self) -> None:
        self.temporary.cleanup()

    def load(self, **overrides: Any) -> tuple[Any, ...]:
        kwargs: dict[str, Any] = {
            "session": object(),
            "config": self.overpass_config,
            "query": OVERPASS_QUERY,
            "target_identities": self.targets,
            "cog_version": "cog-v1",
            "raw_dir": self.raw_dir,
            "offline_raw_dir": None,
            "offline": False,
            "cache_first": False,
            "request_kind": "ref:insee",
            "qlever_config": self.qlever_config,
            "qlever_request": self.qlever_request,
        }
        kwargs.update(overrides)
        return _load_or_fetch_response(**kwargs)

    def write_qlever_cache(
        self,
        directory: Path,
        *,
        request: QleverRequest | None = None,
        document: dict[str, Any] | None = None,
        cog_version: str = "cog-v1",
        targets: list[dict[str, Any]] | None = None,
    ) -> tuple[Path, Path]:
        request = self.qlever_request if request is None else request
        document = QLEVER_SPARQL if document is None else document
        targets = self.targets if targets is None else targets
        canonical = qlever_canonical_request(request)
        identities = request_identity(
            source="osm",
            endpoint=self.qlever_config.endpoint_url,
            request=canonical,
            targets=targets,
            cog_version=cog_version,
        )
        raw_path, manifest_path = cache_paths(directory, identities["request_hash"])
        write_json_response(raw_path, document, retrieved_at=RETRIEVED_AT)
        write_response_manifest(
            manifest_path,
            source="osm",
            endpoint=self.qlever_config.endpoint_url,
            canonical_request=canonical,
            targets=targets,
            cog_version=cog_version,
            raw_path=raw_path,
            retrieved_at=RETRIEVED_AT,
        )
        return raw_path, manifest_path

    def write_overpass_cache(
        self, directory: Path, payload: dict[str, Any]
    ) -> tuple[Path, Path]:
        canonical = {"kind": "ref:insee", "query": OVERPASS_QUERY}
        identities = request_identity(
            source="osm",
            endpoint=self.overpass_config.endpoint_url,
            request=canonical,
            targets=self.targets,
            cog_version="cog-v1",
        )
        raw_path, manifest_path = cache_paths(directory, identities["request_hash"])
        write_json_response(raw_path, payload, retrieved_at=RETRIEVED_AT)
        write_response_manifest(
            manifest_path,
            source="osm",
            endpoint=self.overpass_config.endpoint_url,
            canonical_request=canonical,
            targets=self.targets,
            cog_version="cog-v1",
            raw_path=raw_path,
            retrieved_at=RETRIEVED_AT,
        )
        return raw_path, manifest_path

    def write_overpass_error(self, directory: Path, error: str) -> None:
        canonical = {"kind": "ref:insee", "query": OVERPASS_QUERY}
        identities = request_identity(
            source="osm",
            endpoint=self.overpass_config.endpoint_url,
            request=canonical,
            targets=self.targets,
            cog_version="cog-v1",
        )
        raw_path, manifest_path = cache_paths(directory, identities["request_hash"])
        write_response_manifest(
            manifest_path,
            source="osm",
            endpoint=self.overpass_config.endpoint_url,
            canonical_request=canonical,
            targets=self.targets,
            cog_version="cog-v1",
            raw_path=raw_path,
            error=error,
        )

    def test_step_cache_hit_is_served_without_network(self) -> None:
        self.write_qlever_cache(self.raw_dir)
        with (
            patch(
                "rnipp_geo_data_collector.processings.osm_candidates.run_overpass_query",
                side_effect=AssertionError("a cache hit must not query Overpass"),
            ),
            patch(
                "rnipp_geo_data_collector.processings.osm_candidates.run_qlever_query",
                side_effect=AssertionError("a cache hit must not query QLever"),
            ),
        ):
            payload, response_hash, error, endpoint_error, from_qlever = self.load(
                qlever_cache_first=True
            )
        self.assertEqual(payload, QLEVER_PAYLOAD)
        self.assertIsNotNone(response_hash)
        self.assertIsNone(error)
        self.assertFalse(endpoint_error)
        # A cache hit says nothing about the Overpass endpoint health: the
        # run is not degraded by it.
        self.assertFalse(from_qlever)

    def test_supplied_offline_cache_is_copied_into_the_step_cache(self) -> None:
        provided_raw, _provided_manifest = self.write_qlever_cache(self.offline_dir)
        with (
            patch(
                "rnipp_geo_data_collector.processings.osm_candidates.run_overpass_query",
                side_effect=AssertionError("a cache hit must not query Overpass"),
            ),
            patch(
                "rnipp_geo_data_collector.processings.osm_candidates.run_qlever_query",
                side_effect=AssertionError("a cache hit must not query QLever"),
            ),
        ):
            payload, response_hash, error, _endpoint_error, from_qlever = self.load(
                qlever_cache_first=True, offline_raw_dir=self.offline_dir
            )
        self.assertEqual(payload, QLEVER_PAYLOAD)
        self.assertIsNotNone(response_hash)
        self.assertIsNone(error)
        self.assertFalse(from_qlever)
        # The genuine SPARQL document and a rebuilt manifest (QLever
        # provenance, original retrieval time) landed in the step cache.
        step_raw = self.raw_dir / provided_raw.name
        self.assertTrue(step_raw.is_file())
        self.assertEqual(
            json.loads(step_raw.read_text(encoding="utf-8")), QLEVER_SPARQL
        )
        manifests = manifests_in(self.raw_dir)
        self.assertEqual(len(manifests), 1)
        self.assertEqual(manifests[0]["endpoint"], self.qlever_config.endpoint_url)
        self.assertEqual(manifests[0]["canonical_request"]["kind"], "ref:insee")
        self.assertEqual(manifests[0]["retrieved_at"], RETRIEVED_AT)
        self.assertIsNone(manifests[0]["error"])

    def test_separate_qlever_directory_is_copied_into_the_step_cache(self) -> None:
        # The cache command exports QLever responses under <dir>/qlever/,
        # apart from the Overpass ones.
        overpass_dir = self.offline_dir / "overpass"
        qlever_dir = self.offline_dir / "qlever"
        overpass_dir.mkdir(parents=True)
        qlever_dir.mkdir(parents=True)
        provided_raw, _provided_manifest = self.write_qlever_cache(qlever_dir)
        with (
            patch(
                "rnipp_geo_data_collector.processings.osm_candidates.run_overpass_query",
                side_effect=AssertionError("a cache hit must not query Overpass"),
            ),
            patch(
                "rnipp_geo_data_collector.processings.osm_candidates.run_qlever_query",
                side_effect=AssertionError("a cache hit must not query QLever"),
            ),
        ):
            payload, response_hash, error, _endpoint_error, from_qlever = self.load(
                qlever_cache_first=True,
                offline_raw_dir=overpass_dir,
                qlever_offline_raw_dir=qlever_dir,
            )
        self.assertEqual(payload, QLEVER_PAYLOAD)
        self.assertIsNotNone(response_hash)
        self.assertIsNone(error)
        self.assertFalse(from_qlever)
        step_raw = self.raw_dir / provided_raw.name
        self.assertTrue(step_raw.is_file())
        self.assertEqual(
            json.loads(step_raw.read_text(encoding="utf-8")), QLEVER_SPARQL
        )
        manifests = manifests_in(self.raw_dir)
        self.assertEqual(len(manifests), 1)
        self.assertEqual(manifests[0]["provider"], "qlever")
        self.assertEqual(manifests[0]["endpoint"], self.qlever_config.endpoint_url)

    def test_overpass_cache_wins_over_the_provided_qlever_cache(self) -> None:
        overpass_payload = {"elements": [{"type": "relation", "id": 7, "tags": {}}]}
        self.write_overpass_cache(self.offline_dir, overpass_payload)
        self.write_qlever_cache(self.raw_dir)
        with (
            patch(
                "rnipp_geo_data_collector.processings.osm_candidates.run_overpass_query",
                side_effect=AssertionError("a cache hit must not query Overpass"),
            ),
            patch(
                "rnipp_geo_data_collector.processings.osm_candidates.run_qlever_query",
                side_effect=AssertionError("a cache hit must not query QLever"),
            ),
        ):
            payload, _hash, error, _endpoint_error, from_qlever = self.load(
                qlever_cache_first=True, offline_raw_dir=self.offline_dir
            )
        self.assertEqual(payload, overpass_payload)
        self.assertIsNone(error)
        self.assertFalse(from_qlever)

    def test_step_cache_overpass_response_also_wins(self) -> None:
        overpass_payload = {"elements": []}
        self.write_overpass_cache(self.raw_dir, overpass_payload)
        self.write_qlever_cache(self.offline_dir)
        with (
            patch(
                "rnipp_geo_data_collector.processings.osm_candidates.run_overpass_query",
                side_effect=AssertionError("a cache hit must not query Overpass"),
            ),
            patch(
                "rnipp_geo_data_collector.processings.osm_candidates.run_qlever_query",
                side_effect=AssertionError("a cache hit must not query QLever"),
            ),
        ):
            payload, _hash, error, _endpoint_error, _from_qlever = self.load(
                qlever_cache_first=True, offline_raw_dir=self.offline_dir
            )
        self.assertEqual(payload, overpass_payload)
        self.assertIsNone(error)

    def test_miss_follows_the_usual_overpass_pipeline(self) -> None:
        overpass_payload = {
            "elements": [{"type": "node", "id": 1, "lon": 0.0, "lat": 0.0}]
        }
        with (
            patch(
                "rnipp_geo_data_collector.processings.osm_candidates.run_overpass_query",
                return_value=overpass_payload,
            ) as overpass,
            patch(
                "rnipp_geo_data_collector.processings.osm_candidates.run_qlever_query",
                side_effect=AssertionError("a healthy Overpass must not fall back"),
            ),
        ):
            payload, _hash, error, endpoint_error, from_qlever = self.load(
                qlever_cache_first=True
            )
        overpass.assert_called_once()
        self.assertEqual(payload, overpass_payload)
        self.assertIsNone(error)
        self.assertFalse(endpoint_error)
        self.assertFalse(from_qlever)

    def test_stale_qlever_identity_is_ignored(self) -> None:
        # The cache entry was written for another COG version: it is not a
        # current response, the usual pipeline runs.
        self.write_qlever_cache(self.offline_dir, cog_version="cog-v0")
        overpass_payload = {"elements": []}
        with (
            patch(
                "rnipp_geo_data_collector.processings.osm_candidates.run_overpass_query",
                return_value=overpass_payload,
            ) as overpass,
            patch(
                "rnipp_geo_data_collector.processings.osm_candidates.run_qlever_query",
                side_effect=AssertionError("a healthy Overpass must not fall back"),
            ),
        ):
            payload, _hash, _error, _endpoint_error, _from_qlever = self.load(
                qlever_cache_first=True, offline_raw_dir=self.offline_dir
            )
        overpass.assert_called_once()
        self.assertEqual(payload, overpass_payload)

    def test_corrupt_qlever_bytes_are_ignored(self) -> None:
        raw_path, _manifest = self.write_qlever_cache(self.raw_dir)
        raw_path.write_text("{ corrupted", encoding="utf-8")
        overpass_payload = {"elements": []}
        with (
            patch(
                "rnipp_geo_data_collector.processings.osm_candidates.run_overpass_query",
                return_value=overpass_payload,
            ) as overpass,
            patch(
                "rnipp_geo_data_collector.processings.osm_candidates.run_qlever_query",
                side_effect=AssertionError("a healthy Overpass must not fall back"),
            ),
        ):
            payload, _hash, _error, _endpoint_error, _from_qlever = self.load(
                qlever_cache_first=True
            )
        overpass.assert_called_once()
        self.assertEqual(payload, overpass_payload)

    def test_valid_qlever_response_beats_a_fresh_overpass_error(self) -> None:
        self.write_overpass_error(
            self.raw_dir, "HTTP 400 from Overpass: Bad Request"
        )
        self.write_qlever_cache(self.raw_dir)
        with (
            patch(
                "rnipp_geo_data_collector.processings.osm_candidates.run_overpass_query",
                side_effect=AssertionError("the cached QLever response must win"),
            ),
            patch(
                "rnipp_geo_data_collector.processings.osm_candidates.run_qlever_query",
                side_effect=AssertionError("a cache hit must not query QLever"),
            ),
        ):
            payload, _hash, error, endpoint_error, from_qlever = self.load(
                qlever_cache_first=True
            )
        self.assertEqual(payload, QLEVER_PAYLOAD)
        self.assertIsNone(error)
        self.assertFalse(endpoint_error)
        self.assertFalse(from_qlever)
        # Without the flag, the same setup reuses the recorded Overpass error.
        with (
            patch(
                "rnipp_geo_data_collector.processings.osm_candidates.run_overpass_query",
                side_effect=AssertionError("the negative cache must suppress it"),
            ),
            patch(
                "rnipp_geo_data_collector.processings.osm_candidates.run_qlever_query",
                side_effect=AssertionError("the negative cache must suppress it"),
            ),
        ):
            payload, _hash, error, endpoint_error, from_qlever = self.load(
                qlever_cache_first=False
            )
        self.assertIsNone(payload)
        self.assertEqual(error, "HTTP 400 from Overpass: Bad Request")
        self.assertFalse(endpoint_error)
        self.assertFalse(from_qlever)

    def test_flag_off_never_consults_the_qlever_cache(self) -> None:
        self.write_qlever_cache(self.offline_dir)
        self.write_qlever_cache(self.raw_dir)
        overpass_payload = {"elements": []}
        with (
            patch(
                "rnipp_geo_data_collector.processings.osm_candidates.run_overpass_query",
                return_value=overpass_payload,
            ) as overpass,
            patch(
                "rnipp_geo_data_collector.processings.osm_candidates.run_qlever_query",
                side_effect=AssertionError("without the flag, no QLever lookup"),
            ),
        ):
            payload, _hash, _error, _endpoint_error, _from_qlever = self.load(
                qlever_cache_first=False, offline_raw_dir=self.offline_dir
            )
        overpass.assert_called_once()
        self.assertEqual(payload, overpass_payload)

    def test_place_seed_cache_first_uses_the_bbox_identity(self) -> None:
        place_request = QleverRequest(
            kind="place_seed",
            query=build_qlever_place_query(["Alpha"]),
            bbox=PLACE_BBOX,
        )
        document = sparql_result(
            [
                {
                    "node": uri(NODE_URI),
                    "name": literal("Alpha"),
                    "place": literal("town"),
                    "wkt": literal("POINT(2.0 48.5)"),
                }
            ]
        )
        expected = {
            "elements": [
                {
                    "type": "node",
                    "id": 555729285,
                    "lon": 2.0,
                    "lat": 48.5,
                    "tags": {"name": "Alpha", "place": "town"},
                }
            ]
        }
        self.write_qlever_cache(
            self.raw_dir, request=place_request, document=document
        )
        with (
            patch(
                "rnipp_geo_data_collector.processings.osm_candidates.run_overpass_query",
                side_effect=AssertionError("a cache hit must not query Overpass"),
            ),
            patch(
                "rnipp_geo_data_collector.processings.osm_candidates.run_qlever_query",
                side_effect=AssertionError("a cache hit must not query QLever"),
            ),
        ):
            payload, _hash, error, _endpoint_error, from_qlever = self.load(
                qlever_cache_first=True,
                query=PLACE_QUERY,
                request_kind="place_seed",
                qlever_request=place_request,
            )
        self.assertEqual(payload, expected)
        self.assertIsNone(error)
        self.assertFalse(from_qlever)

    def test_place_seed_cache_written_for_another_bbox_is_not_served(self) -> None:
        cached_request = QleverRequest(
            kind="place_seed",
            query=build_qlever_place_query(["Alpha"]),
            bbox=PLACE_BBOX,
        )
        requested = QleverRequest(
            kind="place_seed",
            query=build_qlever_place_query(["Alpha"]),
            bbox=OTHER_BBOX,
        )
        self.write_qlever_cache(
            self.raw_dir,
            request=cached_request,
            document=sparql_result([]),
        )
        overpass_payload = {"elements": []}
        with (
            patch(
                "rnipp_geo_data_collector.processings.osm_candidates.run_overpass_query",
                return_value=overpass_payload,
            ) as overpass,
            patch(
                "rnipp_geo_data_collector.processings.osm_candidates.run_qlever_query",
                side_effect=AssertionError("a healthy Overpass must not fall back"),
            ),
        ):
            payload, _hash, _error, _endpoint_error, _from_qlever = self.load(
                qlever_cache_first=True,
                query=PLACE_QUERY,
                request_kind="place_seed",
                qlever_request=requested,
            )
        overpass.assert_called_once()
        self.assertEqual(payload, overpass_payload)


class CacheFirstAcquisitionTests(unittest.TestCase):
    """``--qlever-cache-first`` end to end at the ``acquire_osm_candidates``
    level: a cached group is served without Overpass and without degrading
    the rest of the run."""

    def setUp(self) -> None:
        self.temporary = tempfile.TemporaryDirectory()
        self.root = Path(self.temporary.name)
        self.connection = duckdb.connect()
        try:
            self.connection.load_extension("spatial")
        except duckdb.Error as error:
            self.connection.close()
            self.temporary.cleanup()
            self.skipTest(f"DuckDB spatial extension unavailable: {error}")
        self.connection.execute("SET geometry_always_xy = true")
        self.registry = make_registry(
            self.root,
            self.connection,
            commune_rows=[
                row("uri/a", "01001", "2020-01-01"),
                row("uri/b", "02002", "2020-01-01"),
            ],
            missing_uris={"uri/a", "uri/b"},
        )
        self.qlever_config = QleverSupplierConfig()

    def tearDown(self) -> None:
        self.connection.close()
        self.temporary.cleanup()

    def cache_ref_insee_group(self, raw_dir: Path, code: str) -> None:
        """Write the QLever cache entry of the ref:INSEE group carrying
        ``code``, exactly as ``acquire_osm_candidates`` would look it up."""
        catalog = load_entity_catalog(
            self.connection, self.registry, include_identities=False
        )
        cog_version = stable_hash(source_file_hashes(catalog))
        targets = _missing_active_targets(self.connection, catalog)
        group = sorted(
            (target for target in targets if target["insee_code"] == code),
            key=lambda target: target["entity_key"],
        )
        codes = sorted({target["insee_code"] for target in group})
        canonical = qlever_canonical_request(
            QleverRequest(kind="ref:insee", query=build_qlever_ref_insee_query(codes))
        )
        identities = request_identity(
            source="osm",
            endpoint=self.qlever_config.endpoint_url,
            request=canonical,
            targets=[_target_identity(target) for target in group],
            cog_version=cog_version,
        )
        raw_path, manifest_path = cache_paths(raw_dir, identities["request_hash"])
        document = sparql_result([boundary_row(RELATION_URI, insee=code)])
        write_json_response(raw_path, document, retrieved_at=RETRIEVED_AT)
        write_response_manifest(
            manifest_path,
            source="osm",
            endpoint=self.qlever_config.endpoint_url,
            canonical_request=canonical,
            targets=[_target_identity(target) for target in group],
            cog_version=cog_version,
            raw_path=raw_path,
            retrieved_at=RETRIEVED_AT,
        )

    def test_cached_qlever_response_skips_overpass_without_degrading_the_run(
        self,
    ) -> None:
        raw_dir = self.root / "08_processing" / "raw"
        self.cache_ref_insee_group(raw_dir, "01001")
        config = AcquisitionConfig(qlever=QleverSupplierConfig(enabled=True))
        with (
            patch(
                "rnipp_geo_data_collector.processings.osm_candidates.run_overpass_query",
                return_value={"elements": []},
            ) as overpass,
            patch(
                "rnipp_geo_data_collector.processings.osm_candidates.run_qlever_query",
                side_effect=AssertionError(
                    "the cached QLever response must not query the network"
                ),
            ),
        ):
            acquire_osm_candidates(
                self.connection,
                config,
                self.registry,
                self.root / "08_processing",
                qlever_cache_first=True,
            )
        # The "01001" group was served from the QLever cache; the remaining
        # requests still queried Overpass (the cache hit did not degrade the
        # run), and no QLever network query happened.
        queries = [call.args[2] for call in overpass.call_args_list]
        self.assertTrue(queries)
        self.assertFalse(any("01001" in query for query in queries))
        self.assertTrue(any("02002" in query for query in queries))
        candidates = self.connection.execute(
            "SELECT entity_uri, source_id, status, geometry IS NOT NULL "
            "FROM osm_candidates ORDER BY entity_uri"
        ).fetchall()
        by_uri = {item[0]: item for item in candidates}
        self.assertEqual(by_uri["uri/a"][1], "relation/142240")
        self.assertEqual(by_uri["uri/a"][2], "proposed")
        self.assertTrue(by_uri["uri/a"][3])
        self.assertEqual(by_uri["uri/b"][2], "incomplete")
        qlever_manifests = [
            manifest
            for manifest in manifests_in(raw_dir)
            if manifest["endpoint"] == self.qlever_config.endpoint_url
        ]
        self.assertEqual(len(qlever_manifests), 1)
        self.assertIsNone(qlever_manifests[0]["error"])

    def test_qlever_cache_first_requires_qlever_enabled(self) -> None:
        config = AcquisitionConfig(qlever=QleverSupplierConfig(enabled=False))
        with self.assertRaises(ValueError) as context:
            acquire_osm_candidates(
                self.connection,
                config,
                self.registry,
                self.root / "08_disabled",
                qlever_cache_first=True,
            )
        self.assertIn("qlever.enabled", str(context.exception))
        # The check runs before any filesystem side effect.
        self.assertFalse((self.root / "08_disabled").exists())

    def test_french_commune_cache_first_requires_qlever_enabled(self) -> None:
        config = AcquisitionConfig(qlever=QleverSupplierConfig(enabled=False))
        connection = duckdb.connect()
        try:
            with self.assertRaises(ValueError) as context:
                build_french_commune_candidates(
                    connection,
                    InfoCurrentStoredData(),
                    self.root / "09_disabled",
                    acquisition_config=config,
                    qlever_cache_first=True,
                )
        finally:
            connection.close()
        self.assertIn("qlever.enabled", str(context.exception))
        self.assertFalse((self.root / "09_disabled").exists())


class MainFlagValidationTests(unittest.TestCase):
    """CLI/main validations of ``--qlever-cache-first``."""

    def test_qlever_cache_first_requires_an_offline_data_directory(self) -> None:
        with self.assertRaises(ValueError) as context:
            collect_geo_data(qlever_cache_first=True, loglevel="ERROR", log_stdout=False)
        self.assertIn("--offline-data-directory", str(context.exception))

    def test_offline_data_directory_without_any_flag_is_still_rejected(self) -> None:
        with (
            tempfile.TemporaryDirectory() as temporary,
            self.assertRaises(ValueError) as context,
        ):
            collect_geo_data(
                offline_data_directory=temporary,
                loglevel="ERROR",
                log_stdout=False,
            )
        self.assertIn("--offline-data-directory requires", str(context.exception))

    def test_qlever_cache_first_contradicts_an_offline_overpass_source(self) -> None:
        with self.assertRaises(ValueError) as context:
            _parse_offline_sources(
                offline=False,
                offline_sources="insee,overpass",
                qlever_cache_first=True,
            )
        self.assertIn("--qlever-cache-first", str(context.exception))

    def test_qlever_cache_first_leaves_other_sources_offline(self) -> None:
        sources = _parse_offline_sources(
            offline=False,
            offline_sources="insee,laposte",
            qlever_cache_first=True,
        )
        self.assertEqual(sources, {"insee", "laposte"})

    def test_offline_still_selects_every_source_with_qlever_cache_first(
        self,
    ) -> None:
        sources = _parse_offline_sources(
            offline=True, offline_sources=None, qlever_cache_first=True
        )
        self.assertIn("overpass", sources)


class QleverOfflineResolutionTests(unittest.TestCase):
    """``_resolve_qlever_offline_raw_dir`` layout precedence."""

    def setUp(self) -> None:
        self.temporary = tempfile.TemporaryDirectory()
        self.root = Path(self.temporary.name)

    def tearDown(self) -> None:
        self.temporary.cleanup()

    def test_canonical_qlever_directory_takes_precedence(self) -> None:
        qlever_dir = self.root / "qlever"
        pipeline_raw = self.root / "08_processing" / "raw"
        qlever_dir.mkdir()
        pipeline_raw.mkdir(parents=True)
        self.assertEqual(
            _resolve_qlever_offline_raw_dir(self.root),
            qlever_dir,
        )

    def test_pipeline_layout_used_without_canonical_directory(self) -> None:
        pipeline_raw = self.root / "08_processing" / "raw"
        pipeline_raw.mkdir(parents=True)
        self.assertEqual(
            _resolve_qlever_offline_raw_dir(self.root),
            pipeline_raw,
        )

    def test_legacy_overpass_directory_fallback(self) -> None:
        overpass_dir = self.root / "overpass"
        overpass_dir.mkdir()
        self.assertEqual(
            _resolve_qlever_offline_raw_dir(self.root, overpass_dir),
            overpass_dir,
        )

    def test_missing_directories_fall_back_to_the_canonical_path(self) -> None:
        self.assertEqual(
            _resolve_qlever_offline_raw_dir(self.root),
            self.root / "qlever",
        )


if __name__ == "__main__":
    unittest.main()