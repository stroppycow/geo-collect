import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from rnipp_geo_data_collector.acquisition.suppliers.geoboundaries.config import (
    DEFAULT_GEOBOUNDARIES_SNAPSHOT_TEMPLATE,
    GeoBoundariesSupplierConfig,
)
from rnipp_geo_data_collector.acquisition.suppliers.geoboundaries.requests import (
    OutputPathsRequestGeoBoundaries,
    RequestGeoBoundaries,
)


class _FakeResponse:
    status_code = 200

    def __enter__(self):
        return self

    def __exit__(self, *args):
        return None

    def iter_content(self, chunk_size):
        yield b'{"type":"FeatureCollection","features":[]}\n'


class _FakeSession:
    def __init__(self):
        self.calls = []

    def get(self, **kwargs):
        self.calls.append(kwargs)
        return _FakeResponse()


class GeoBoundariesRequestTests(unittest.TestCase):
    def test_pinned_snapshot_url_is_used_without_current_api(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            session = _FakeSession()
            config = GeoBoundariesSupplierConfig(
                download_url_template=DEFAULT_GEOBOUNDARIES_SNAPSHOT_TEMPLATE,
                license="ODbL-test",
            )
            request = RequestGeoBoundaries(
                output_paths=OutputPathsRequestGeoBoundaries(
                    raw_entities=root / "raw.geojson",
                    cleaned_entities=root / "clean.parquet",
                ),
                iso3="MAR",
                level="ADM0",
                acquisition_config=config,
            )
            with patch(
                "rnipp_geo_data_collector.acquisition.suppliers.geoboundaries.requests._new_session",
                return_value=session,
            ):
                request.send()

            expected_url = DEFAULT_GEOBOUNDARIES_SNAPSHOT_TEMPLATE.format(
                iso3="MAR", level="ADM0"
            )
            self.assertEqual(session.calls[0]["url"], expected_url)
            self.assertEqual(len(session.calls), 1)
            self.assertEqual(request.boundary_id, expected_url.split("/snapshots/", 1)[1].split("/", 1)[0])
            self.assertEqual(request.snapshot_url, expected_url)
            self.assertEqual(request.license, "ODbL-test")
            self.assertIsNotNone(request.retrieved_at)
            self.assertTrue(request.output_paths.raw_entities.is_file())


if __name__ == "__main__":
    unittest.main()
