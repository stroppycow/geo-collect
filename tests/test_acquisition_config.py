"""Configuration precedence of ``AcquisitionConfig``.

Documented precedence (last wins): code defaults < YAML file < environment
variables (``GEOCOLLECT_`` prefix, ``__`` nested separator).
"""

from __future__ import annotations

import os
import tempfile
import unittest
from pathlib import Path
from unittest import mock

from rnipp_geo_data_collector.acquisition.config import AcquisitionConfig


class AcquisitionConfigTests(unittest.TestCase):
    def test_code_defaults(self) -> None:
        config = AcquisitionConfig()
        self.assertEqual(config.overpass.max_retries, 2)
        self.assertEqual(config.overpass.min_request_interval_seconds, 1.0)
        self.assertTrue(config.qlever.enabled)
        self.assertEqual(
            config.qlever.endpoint_url, "https://qlever.dev/api/osm-planet"
        )

    def test_yaml_file_values_are_applied(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            path = Path(temporary) / "config.yaml"
            path.write_text(
                "overpass:\n  max_retries: 7\nqlever:\n  enabled: false\n",
                encoding="utf-8",
            )
            config = AcquisitionConfig.from_file(path)
        self.assertEqual(config.overpass.max_retries, 7)
        self.assertFalse(config.qlever.enabled)
        # Keys absent from the file keep their code defaults.
        self.assertEqual(config.overpass.min_request_interval_seconds, 1.0)

    def test_env_vars_override_the_file_per_key(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            path = Path(temporary) / "config.yaml"
            path.write_text(
                "overpass:\n"
                "  endpoint_url: \"https://overpass.example.invalid/api\"\n"
                "  max_retries: 7\n",
                encoding="utf-8",
            )
            env = {
                "GEOCOLLECT_OVERPASS__MAX_RETRIES": "1",
                "GEOCOLLECT_QLEVER__ENABLED": "false",
            }
            with mock.patch.dict(os.environ, env, clear=False):
                config = AcquisitionConfig.from_file(path)
        # The environment wins over the file…
        self.assertEqual(config.overpass.max_retries, 1)
        # …but only the key it sets: the rest of the section is kept.
        self.assertEqual(
            config.overpass.endpoint_url, "https://overpass.example.invalid/api"
        )
        # The qlever section has no YAML counterpart here: the environment
        # variable overrides the code default.
        self.assertFalse(config.qlever.enabled)

    def test_env_vars_apply_without_a_file(self) -> None:
        with mock.patch.dict(
            os.environ, {"GEOCOLLECT_INSEE__MAX_RETRIES": "3"}, clear=False
        ):
            config = AcquisitionConfig()
        self.assertEqual(config.insee.max_retries, 3)

    def test_invalid_env_value_fails_with_an_explicit_message(self) -> None:
        with mock.patch.dict(
            os.environ, {"GEOCOLLECT_OVERPASS__MAX_RETRIES": "abc"}, clear=False
        ), self.assertRaises(ValueError) as context:
            AcquisitionConfig()
        self.assertIn("max_retries", str(context.exception))


if __name__ == "__main__":
    unittest.main()
