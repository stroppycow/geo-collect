"""Resilience scenarios of the OSM acquisition (frugal policy + QLever fallback).

Covers the circuit breaker and the fallback switching of
``_load_or_fetch_response`` and ``acquire_osm_candidates``: endpoint-level
failures are never negatively cached, request-level errors are, an empty
Overpass response is a valid response, and once the fallback takes over the
run stays out of the Overpass endpoint.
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
from rnipp_geo_data_collector.processings.frugal_http import (
    RemoteEndpointError,
    RemoteRequestError,
)
from rnipp_geo_data_collector.processings.osm_candidates import (
    _load_or_fetch_response,
    acquire_osm_candidates,
)
from rnipp_geo_data_collector.processings.qlever_fallback import (
    QleverRequest,
    build_qlever_ref_insee_query,
    convert_boundary_response,
)
from tests.test_contour_pipeline import make_registry, row
from tests.test_qlever_fallback import (
    POLYGON_WKT,
    RELATION_URI,
    boundary_row,
    sparql_result,
)

OVERPASS_QUERY = "[out:json][timeout:300];ref-insee-query;"
QLEVER_SPARQL = sparql_result([boundary_row(RELATION_URI, insee="01001")])
QLEVER_PAYLOAD = convert_boundary_response(QLEVER_SPARQL)


def manifests_in(directory: Path) -> list[dict[str, Any]]:
    return [
        json.loads(path.read_text(encoding="utf-8"))
        for path in sorted(directory.glob("*.manifest.json"))
    ]


def raw_files_in(directory: Path) -> list[Path]:
    return [
        path
        for path in sorted(directory.iterdir())
        if not path.name.endswith(".manifest.json")
    ]


class LoadOrFetchResilienceTests(unittest.TestCase):
    def setUp(self) -> None:
        self.temporary = tempfile.TemporaryDirectory()
        self.root = Path(self.temporary.name)
        self.raw_dir = self.root / "raw"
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

    def test_endpoint_failure_switches_to_the_fallback_without_negative_cache(
        self,
    ) -> None:
        with (
            patch(
                "rnipp_geo_data_collector.processings.osm_candidates.run_overpass_query",
                side_effect=RemoteEndpointError("HTTP 503 from Overpass"),
            ) as overpass,
            patch(
                "rnipp_geo_data_collector.processings.osm_candidates.run_qlever_query",
                return_value=QLEVER_SPARQL,
            ) as qlever,
        ):
            payload, response_hash, error, endpoint_error, from_qlever = self.load()
        overpass.assert_called_once()
        qlever.assert_called_once()
        self.assertEqual(payload, QLEVER_PAYLOAD)
        self.assertIsNotNone(response_hash)
        self.assertIsNone(error)
        self.assertFalse(endpoint_error)
        self.assertTrue(from_qlever)
        # A single manifest, stamped with the QLever provenance; the raw file
        # is the genuine SPARQL JSON document.
        manifests = manifests_in(self.raw_dir)
        self.assertEqual(len(manifests), 1)
        self.assertEqual(manifests[0]["endpoint"], self.qlever_config.endpoint_url)
        self.assertEqual(manifests[0]["canonical_request"]["kind"], "ref:insee")
        self.assertIsNone(manifests[0]["error"])
        raw_files = raw_files_in(self.raw_dir)
        self.assertEqual(len(raw_files), 1)
        self.assertEqual(
            json.loads(raw_files[0].read_text(encoding="utf-8")), QLEVER_SPARQL
        )

    def test_endpoint_failure_without_fallback_stops_without_any_manifest(
        self,
    ) -> None:
        with patch(
            "rnipp_geo_data_collector.processings.osm_candidates.run_overpass_query",
            side_effect=RemoteEndpointError("connection refused"),
        ):
            result = self.load(qlever_config=None, qlever_request=None)
        self.assertEqual(result, (None, None, "connection refused", True, False))
        self.assertFalse(self.raw_dir.exists() and any(self.raw_dir.iterdir()))

    def test_fallback_failure_stops_with_both_messages(self) -> None:
        with (
            patch(
                "rnipp_geo_data_collector.processings.osm_candidates.run_overpass_query",
                side_effect=RemoteEndpointError("overpass down"),
            ),
            patch(
                "rnipp_geo_data_collector.processings.osm_candidates.run_qlever_query",
                side_effect=RemoteEndpointError("qlever down"),
            ),
        ):
            payload, _hash, error, endpoint_error, from_qlever = self.load()
        self.assertIsNone(payload)
        self.assertFalse(from_qlever)
        self.assertTrue(endpoint_error)
        assert error is not None
        self.assertIn("overpass down", error)
        self.assertIn("qlever down", error)
        self.assertEqual(manifests_in(self.raw_dir), [])

    def test_request_error_is_negatively_cached_and_never_falls_back(self) -> None:
        message = "HTTP 400 from Overpass: Bad Request"
        with (
            patch(
                "rnipp_geo_data_collector.processings.osm_candidates.run_overpass_query",
                side_effect=RemoteRequestError(message),
            ),
            patch(
                "rnipp_geo_data_collector.processings.osm_candidates.run_qlever_query",
                side_effect=AssertionError("a 400 must not trigger the fallback"),
            ),
        ):
            payload, _hash, error, endpoint_error, from_qlever = self.load()
        self.assertIsNone(payload)
        self.assertFalse(from_qlever)
        self.assertFalse(endpoint_error)
        self.assertEqual(error, message)
        manifests = manifests_in(self.raw_dir)
        self.assertEqual(len(manifests), 1)
        self.assertEqual(manifests[0]["error"], message)
        self.assertIsInstance(manifests[0]["attempted_at"], str)
        self.assertIsNone(manifests[0]["response_hash"])

        # The next call reuses the recorded error: no network at all.
        with (
            patch(
                "rnipp_geo_data_collector.processings.osm_candidates.run_overpass_query",
                side_effect=AssertionError("negative cache attempted a request"),
            ),
            patch(
                "rnipp_geo_data_collector.processings.osm_candidates.run_qlever_query",
                side_effect=AssertionError("negative cache attempted a request"),
            ),
        ):
            payload, _hash, error, endpoint_error, from_qlever = self.load()
        self.assertIsNone(payload)
        self.assertEqual(error, message)
        self.assertFalse(endpoint_error)

    def test_empty_overpass_response_is_a_valid_response_without_fallback(
        self,
    ) -> None:
        with (
            patch(
                "rnipp_geo_data_collector.processings.osm_candidates.run_overpass_query",
                return_value={"elements": []},
            ),
            patch(
                "rnipp_geo_data_collector.processings.osm_candidates.run_qlever_query",
                side_effect=AssertionError("an empty response must not switch"),
            ),
        ):
            payload, _hash, error, endpoint_error, from_qlever = self.load()
        self.assertEqual(payload, {"elements": []})
        self.assertIsNone(error)
        self.assertFalse(endpoint_error)
        self.assertFalse(from_qlever)
        manifests = manifests_in(self.raw_dir)
        self.assertEqual(len(manifests), 1)
        self.assertIsNone(manifests[0]["error"])

    def test_degraded_mode_reuses_the_cached_fallback_without_network(self) -> None:
        with (
            patch(
                "rnipp_geo_data_collector.processings.osm_candidates.run_overpass_query",
                side_effect=RemoteEndpointError("HTTP 503 from Overpass"),
            ),
            patch(
                "rnipp_geo_data_collector.processings.osm_candidates.run_qlever_query",
                return_value=QLEVER_SPARQL,
            ),
        ):
            self.load()
        # Second run, degraded: neither endpoint is contacted again.
        with (
            patch(
                "rnipp_geo_data_collector.processings.osm_candidates.run_overpass_query",
                side_effect=AssertionError("degraded mode must skip Overpass"),
            ),
            patch(
                "rnipp_geo_data_collector.processings.osm_candidates.run_qlever_query",
                side_effect=AssertionError("degraded mode must reuse the cache"),
            ),
        ):
            payload, _hash, error, endpoint_error, from_qlever = self.load(
                overpass_degraded=True
            )
        self.assertEqual(payload, QLEVER_PAYLOAD)
        self.assertIsNone(error)
        self.assertFalse(endpoint_error)
        self.assertTrue(from_qlever)

    def test_degraded_mode_queries_the_fallback_when_no_cache_exists(self) -> None:
        with (
            patch(
                "rnipp_geo_data_collector.processings.osm_candidates.run_overpass_query",
                side_effect=AssertionError("degraded mode must skip Overpass"),
            ),
            patch(
                "rnipp_geo_data_collector.processings.osm_candidates.run_qlever_query",
                return_value=QLEVER_SPARQL,
            ) as qlever,
        ):
            payload, _hash, _error, _endpoint_error, from_qlever = self.load(
                overpass_degraded=True
            )
        qlever.assert_called_once()
        self.assertEqual(payload, QLEVER_PAYLOAD)
        self.assertTrue(from_qlever)

    def test_a_healthy_overpass_never_consults_the_fallback_cache(self) -> None:
        with (
            patch(
                "rnipp_geo_data_collector.processings.osm_candidates.run_overpass_query",
                side_effect=RemoteEndpointError("HTTP 503 from Overpass"),
            ),
            patch(
                "rnipp_geo_data_collector.processings.osm_candidates.run_qlever_query",
                return_value=QLEVER_SPARQL,
            ),
        ):
            self.load()
        overpass_payload = {"elements": [{"type": "node", "id": 1, "lon": 0.0, "lat": 0.0}]}
        with (
            patch(
                "rnipp_geo_data_collector.processings.osm_candidates.run_overpass_query",
                return_value=overpass_payload,
            ),
            patch(
                "rnipp_geo_data_collector.processings.osm_candidates.run_qlever_query",
                side_effect=AssertionError("a healthy Overpass must not fall back"),
            ),
        ):
            payload, _hash, error, endpoint_error, from_qlever = self.load()
        self.assertEqual(payload, overpass_payload)
        self.assertIsNone(error)
        self.assertFalse(endpoint_error)
        self.assertFalse(from_qlever)


class AcquisitionCircuitBreakerTests(unittest.TestCase):
    """Circuit breaker and fallback at the ``acquire_osm_candidates`` level."""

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

    def tearDown(self) -> None:
        self.connection.close()
        self.temporary.cleanup()

    def candidate_rows(self) -> list[tuple[Any, ...]]:
        return self.connection.execute(
            "SELECT entity_uri, source_id, status, geometry IS NOT NULL, review_reason "
            "FROM osm_candidates ORDER BY entity_uri"
        ).fetchall()

    def test_endpoint_failure_without_fallback_stops_the_batch(self) -> None:
        config = AcquisitionConfig(qlever=QleverSupplierConfig(enabled=False))
        with patch(
            "rnipp_geo_data_collector.processings.osm_candidates.run_overpass_query",
            side_effect=RemoteEndpointError("HTTP 503 from Overpass"),
        ) as overpass:
            acquire_osm_candidates(
                self.connection,
                config,
                self.registry,
                self.root / "08_processing",
            )
        # One prefix group was attempted; the second group and the later
        # passes were not (circuit breaker).
        self.assertEqual(overpass.call_count, 1)
        candidates = self.candidate_rows()
        self.assertEqual([item[0] for item in candidates], ["uri/a", "uri/b"])
        for entity_uri, source_id, status, has_geometry, reason in candidates:
            self.assertIsNone(source_id)
            self.assertEqual(status, "incomplete")
            self.assertFalse(has_geometry)
            self.assertIn("HTTP 503", str(reason))
        # No manifest was written, not even for the attempted request: an
        # endpoint failure says nothing about the request identity.
        self.assertEqual(manifests_in(self.root / "08_processing" / "raw"), [])

    def test_fallback_serves_the_batch_and_degrades_overpass(self) -> None:
        def fake_qlever(session: Any, config: Any, query: str) -> dict[str, Any]:
            if '"01001"' in query:
                return sparql_result(
                    [boundary_row("https://www.openstreetmap.org/relation/142240", insee="01001")]
                )
            if '"02002"' in query:
                return sparql_result(
                    [boundary_row("https://www.openstreetmap.org/relation/142241", insee="02002")]
                )
            raise AssertionError(f"unexpected QLever query: {query}")

        config = AcquisitionConfig(qlever=QleverSupplierConfig(enabled=True))
        with (
            patch(
                "rnipp_geo_data_collector.processings.osm_candidates.run_overpass_query",
                side_effect=RemoteEndpointError("HTTP 503 from Overpass"),
            ) as overpass,
            patch(
                "rnipp_geo_data_collector.processings.osm_candidates.run_qlever_query",
                side_effect=fake_qlever,
            ) as qlever,
        ):
            acquire_osm_candidates(
                self.connection,
                config,
                self.registry,
                self.root / "08_processing",
            )
        # Overpass was attempted once, then the run stayed out of it; both
        # prefix groups were served by the fallback.
        self.assertEqual(overpass.call_count, 1)
        self.assertEqual(qlever.call_count, 2)
        candidates = self.candidate_rows()
        self.assertEqual([item[0] for item in candidates], ["uri/a", "uri/b"])
        self.assertEqual([item[1] for item in candidates], ["relation/142240", "relation/142241"])
        for _entity_uri, _source_id, status, has_geometry, reason in candidates:
            self.assertEqual(status, "proposed")
            self.assertTrue(has_geometry)
            self.assertIsNone(reason)
        geometries = self.connection.execute(
            "SELECT ST_Equals(geometry, ST_GeomFromText("
            f"'{POLYGON_WKT}')) FROM osm_candidates ORDER BY entity_uri"
        ).fetchall()
        self.assertEqual([item[0] for item in geometries], [True, True])
        manifests = manifests_in(self.root / "08_processing" / "raw")
        self.assertEqual(len(manifests), 2)
        for manifest in manifests:
            self.assertEqual(manifest["endpoint"], config.qlever.endpoint_url)
            self.assertIsNone(manifest["error"])

    def test_fallback_failure_stops_the_batch_without_manifests(self) -> None:
        config = AcquisitionConfig(qlever=QleverSupplierConfig(enabled=True))
        with (
            patch(
                "rnipp_geo_data_collector.processings.osm_candidates.run_overpass_query",
                side_effect=RemoteEndpointError("overpass down"),
            ) as overpass,
            patch(
                "rnipp_geo_data_collector.processings.osm_candidates.run_qlever_query",
                side_effect=RemoteEndpointError("qlever down"),
            ) as qlever,
        ):
            acquire_osm_candidates(
                self.connection,
                config,
                self.registry,
                self.root / "08_processing",
            )
        self.assertEqual(overpass.call_count, 1)
        self.assertEqual(qlever.call_count, 1)
        candidates = self.candidate_rows()
        self.assertEqual([item[0] for item in candidates], ["uri/a", "uri/b"])
        for _entity_uri, _source_id, status, _has_geometry, reason in candidates:
            self.assertEqual(status, "incomplete")
            self.assertIn("overpass down", str(reason))
            self.assertIn("qlever down", str(reason))
        self.assertEqual(manifests_in(self.root / "08_processing" / "raw"), [])


if __name__ == "__main__":
    unittest.main()
