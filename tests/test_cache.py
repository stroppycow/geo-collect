from __future__ import annotations

import json
import tempfile
import unittest
from pathlib import Path

from rnipp_geo_data_collector.cache import _collect_raw_files, cache_raw_data


def _write_manifest(
    raw_dir: Path,
    request_hash: str,
    *,
    error: str | None = None,
    response_file: str | None = None,
) -> None:
    """Write a response manifest with the fields of ``write_response_manifest``."""
    manifest = {
        "schema_version": 1,
        "source": "osm",
        "endpoint": "https://overpass.example/api",
        "request_hash": request_hash,
        "canonical_request": "[out:json];out body;",
        "targets": [{"plan_id": request_hash, "labels": ["Test"]}],
        "targets_hash": "0" * 64,
        "cog_version": "cog-test",
        "cog_version_hash": "1" * 64,
        "snapshot": None,
        "retrieved_at": None,
        "response_hash": None if error is not None else "2" * 64,
        "response_file": response_file,
        "error": error,
    }
    (raw_dir / f"{request_hash}.manifest.json").write_text(
        json.dumps(manifest), encoding="utf-8"
    )


def _write_valid_pair(raw_dir: Path, request_hash: str) -> None:
    """Write a successful acquisition: raw response + current manifest."""
    (raw_dir / f"{request_hash}.json").write_text(
        '{"version": 0.6, "elements": []}', encoding="utf-8"
    )
    _write_manifest(raw_dir, request_hash, response_file=f"{request_hash}.json")


def _exported_files(root: Path) -> list[str]:
    return sorted(
        path.relative_to(root).as_posix() for path in root.rglob("*") if path.is_file()
    )


class CacheRawDataTests(unittest.TestCase):
    """``cache_raw_data`` exports the successful acquisitions only."""

    def setUp(self) -> None:
        self._temporary_directory = tempfile.TemporaryDirectory()
        self.addCleanup(self._temporary_directory.cleanup)
        root = Path(self._temporary_directory.name)
        self.working_directory = root / "output"
        self.destination = root / "cache-destination"

    def test_failed_acquisitions_are_excluded_from_the_export(self) -> None:
        overpass_raw = self.working_directory / "08_processing" / "raw"
        insee_raw = self.working_directory / "01_processing" / "raw"
        insee_raw.mkdir(parents=True)
        overpass_raw.mkdir(parents=True)
        (insee_raw / "communes.csv").write_text("code;nom\n", encoding="utf-8")

        # Successful acquisition: exported with its manifest.
        _write_valid_pair(overpass_raw, "a" * 64)
        # Failed acquisition without a raw response: manifest excluded.
        _write_manifest(overpass_raw, "b" * 64, error="Response ended prematurely")
        # Failed acquisition with a stale raw response: both excluded.
        stale_raw = "c" * 64
        (overpass_raw / f"{stale_raw}.json").write_text(
            '{"stale": true}', encoding="utf-8"
        )
        _write_manifest(
            overpass_raw,
            stale_raw,
            error="Request error while querying Overpass: Response ended prematurely",
            response_file=f"{stale_raw}.json",
        )

        with self.assertLogs("rnipp_geo_data_collector.cache", level="INFO") as logs:
            cache_raw_data(
                working_directory=self.working_directory,
                destination=str(self.destination),
                force=True,
                log_stdout=False,
            )

        self.assertEqual(
            _exported_files(self.destination),
            [
                "insee/communes.csv",
                f"overpass/{'a' * 64}.json",
                f"overpass/{'a' * 64}.manifest.json",
            ],
        )
        self.assertTrue(
            any(
                "excluding 3 failed acquisition file(s)" in line
                for line in logs.output
            )
        )
        # The working directory is left untouched.
        self.assertTrue((overpass_raw / f"{'b' * 64}.manifest.json").is_file())
        self.assertTrue((overpass_raw / f"{stale_raw}.json").is_file())

    def test_source_with_only_failed_acquisitions_is_skipped(self) -> None:
        overpass_raw = self.working_directory / "08_processing" / "raw"
        insee_raw = self.working_directory / "01_processing" / "raw"
        insee_raw.mkdir(parents=True)
        overpass_raw.mkdir(parents=True)
        (insee_raw / "communes.csv").write_text("code;nom\n", encoding="utf-8")
        _write_manifest(overpass_raw, "b" * 64, error="boom")

        cache_raw_data(
            working_directory=self.working_directory,
            destination=str(self.destination),
            force=True,
            log_stdout=False,
        )

        self.assertTrue((self.destination / "insee" / "communes.csv").is_file())
        self.assertFalse((self.destination / "overpass").exists())

    def test_all_failed_acquisitions_fails_and_keeps_the_destination(self) -> None:
        overpass_raw = self.working_directory / "08_processing" / "raw"
        overpass_raw.mkdir(parents=True)
        _write_manifest(overpass_raw, "b" * 64, error="boom")
        self.destination.mkdir(parents=True)
        (self.destination / "old.txt").write_text("keep me", encoding="utf-8")

        with self.assertRaises(RuntimeError):
            cache_raw_data(
                working_directory=self.working_directory,
                destination=str(self.destination),
                force=True,
                log_stdout=False,
            )

        # Collection happens before the destination is cleared.
        self.assertEqual(
            (self.destination / "old.txt").read_text(encoding="utf-8"), "keep me"
        )
        self.assertFalse((self.destination / "overpass").exists())

    def test_manifests_without_error_and_unparseable_json_are_kept(self) -> None:
        overpass_raw = self.working_directory / "08_processing" / "raw"
        overpass_raw.mkdir(parents=True)
        legacy_hash = "d" * 64
        # Null error (successful manifest) and an unparseable manifest are kept.
        (overpass_raw / f"{legacy_hash}.json").write_text("{}", encoding="utf-8")
        (overpass_raw / f"{legacy_hash}.manifest.json").write_text(
            json.dumps(
                {
                    "source": "osm",
                    "error": None,
                    "response_file": f"{legacy_hash}.json",
                }
            ),
            encoding="utf-8",
        )
        (overpass_raw / f"{'e' * 64}.manifest.json").write_text(
            "{not json", encoding="utf-8"
        )

        cache_raw_data(
            working_directory=self.working_directory,
            destination=str(self.destination),
            force=True,
            log_stdout=False,
        )

        self.assertEqual(
            _exported_files(self.destination),
            [
                f"overpass/{legacy_hash}.json",
                f"overpass/{legacy_hash}.manifest.json",
                f"overpass/{'e' * 64}.manifest.json",
            ],
        )

    def test_collect_raw_files_returns_canonical_relative_paths(self) -> None:
        ohm_raw = self.working_directory / "09_processing" / "raw"
        ohm_raw.mkdir(parents=True)
        _write_valid_pair(ohm_raw, "f" * 64)

        collected = _collect_raw_files(self.working_directory)

        self.assertEqual(
            sorted(relative for _, relative in collected),
            [
                f"openhistoricalmap/{'f' * 64}.json",
                f"openhistoricalmap/{'f' * 64}.manifest.json",
            ],
        )


if __name__ == "__main__":
    unittest.main()