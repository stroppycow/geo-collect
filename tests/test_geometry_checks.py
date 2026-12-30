from __future__ import annotations

import json
import tempfile
import unittest
from pathlib import Path

import duckdb

from rnipp_geo_data_collector.cache import _collect_raw_files, cache_raw_data
from rnipp_geo_data_collector.contours.geometry_checks import (
    CHECKS_TABLE,
    ensure_geometry_checks,
    preload_geometry_check_cache,
    save_geometry_check_cache,
)
from rnipp_geo_data_collector.contours.model import make_candidate
from rnipp_geo_data_collector.contours.resolution import (
    load_candidate_info,
    validate_candidate_geometries,
)
from rnipp_geo_data_collector.contours.store import (
    canonicalize_candidate_table,
    create_candidate_table,
    insert_candidates,
)

VALID = "POLYGON((0 0,1 0,1 1,0 1,0 0))"
OTHER = "POLYGON((2 2,3 2,3 3,2 3,2 2))"
EMPTY = "POLYGON EMPTY"
DEGENERATE = "POLYGON((0 0,0 0,0 0,0 0))"


def candidate(
    source_id: str, geometry: str | None, **extra: object
) -> dict[str, object]:
    row: dict[str, object] = {
        "entity_uri": f"uri/{source_id}",
        "source": "test",
        "source_id": source_id,
        "geometry": geometry,
    }
    row.update(extra)
    return make_candidate(row)


def sample_candidates() -> list[dict[str, object]]:
    return [
        candidate("1", VALID),
        candidate("2", VALID),  # same geometry as source 1: one check serves both
        candidate("3", OTHER),
        candidate("4", None),  # no geometry at all
        candidate("5", EMPTY),
        candidate("6", DEGENERATE),
    ]


def connect() -> duckdb.DuckDBPyConnection:
    connection = duckdb.connect()
    connection.load_extension("spatial")
    return connection


def build_candidates(
    connection: duckdb.DuckDBPyConnection,
    candidates: list[dict[str, object]] | None = None,
) -> None:
    create_candidate_table(connection, "contour_candidates")
    insert_candidates(
        connection, candidates if candidates is not None else sample_candidates()
    )


def table_rows(connection: duckdb.DuckDBPyConnection) -> list[tuple]:
    return connection.execute(
        """
        SELECT candidate_id, entity_uri, source_id, status, geometry_hash,
               candidate_hash, approximation, derivation, review_reason
        FROM contour_candidates
        ORDER BY candidate_id
        """
    ).fetchall()


class EnsureGeometryChecksTests(unittest.TestCase):
    def test_checks_are_computed_once_per_distinct_geometry(self) -> None:
        connection = connect()
        build_candidates(connection)
        canonicalize_candidate_table(connection)
        ensure_geometry_checks(connection)
        # Four distinct geometries (VALID, OTHER, EMPTY, DEGENERATE); the
        # NULL-geometry candidate contributes no check.
        self.assertEqual(
            connection.execute(f"SELECT count(*) FROM {CHECKS_TABLE}").fetchone()[0],
            4,
        )
        first = connection.execute(
            f"SELECT * FROM {CHECKS_TABLE} ORDER BY geometry_hash"
        ).fetchall()
        ensure_geometry_checks(connection)  # warm: nothing missing
        self.assertEqual(
            connection.execute(
                f"SELECT * FROM {CHECKS_TABLE} ORDER BY geometry_hash"
            ).fetchall(),
            first,
        )
        checks = {
            row[0]: row
            for row in connection.execute(f"SELECT * FROM {CHECKS_TABLE}").fetchall()
        }
        empty_hash = connection.execute(
            """
            SELECT geometry_hash FROM contour_candidates
            WHERE source_id = '5'
            """
        ).fetchone()[0]
        self.assertTrue(checks[empty_hash][1])  # is_valid
        self.assertTrue(checks[empty_hash][2])  # is_empty
        self.assertEqual(checks[empty_hash][3], "OGC:CRS84")
        self.assertEqual(checks[empty_hash][4], "POLYGON")

    def test_new_geometries_are_added_without_touching_cached_ones(self) -> None:
        connection = connect()
        build_candidates(connection)
        canonicalize_candidate_table(connection)
        ensure_geometry_checks(connection)
        before = connection.execute(
            f"SELECT * FROM {CHECKS_TABLE} ORDER BY geometry_hash"
        ).fetchall()
        insert_candidates(connection, [candidate("7", "POLYGON((9 9,9 10,10 10,9 9))")])
        ensure_geometry_checks(connection)
        after = connection.execute(
            f"SELECT * FROM {CHECKS_TABLE} ORDER BY geometry_hash"
        ).fetchall()
        self.assertEqual(len(after), len(before) + 1)
        self.assertTrue(set(before).issubset(set(after)))


class ValidateCandidateGeometriesTests(unittest.TestCase):
    def test_matches_the_direct_spatial_checks(self) -> None:
        connection = connect()
        build_candidates(connection)
        canonicalize_candidate_table(connection)
        before = connection.execute(
            """
            SELECT candidate_id, status, review_reason,
                   geometry IS NOT NULL
                     AND (NOT ST_IsValid(geometry) OR ST_IsEmpty(geometry)) AS bad
            FROM contour_candidates
            """
        ).fetchall()
        validate_candidate_geometries(connection)
        got = connection.execute(
            "SELECT candidate_id, status, review_reason FROM contour_candidates ORDER BY candidate_id"
        ).fetchall()
        expected = sorted(
            (
                candidate_id,
                "invalid" if bad else status,
                (
                    "invalid or empty OGC geometry"
                    if review_reason is None
                    else f"{review_reason}; invalid or empty OGC geometry"
                ),
            )
            if bad
            else (candidate_id, status, review_reason)
            for candidate_id, status, review_reason, bad in before
        )
        self.assertEqual(got, expected)
        invalid = {row[0] for row in got if row[1] == "invalid"}
        invalid_sources = {
            row[0]
            for row in connection.execute(
                "SELECT source_id FROM contour_candidates WHERE status = 'invalid'"
            ).fetchall()
        }
        self.assertEqual(invalid_sources, {"5", "6"})
        self.assertEqual(len(invalid), 2)

    def test_repeated_calls_keep_the_historical_reason_appending(self) -> None:
        connection = connect()
        build_candidates(connection)
        canonicalize_candidate_table(connection)
        validate_candidate_geometries(connection)
        validate_candidate_geometries(connection)
        reason = connection.execute(
            """
            SELECT review_reason FROM contour_candidates WHERE source_id = '5'
            """
        ).fetchone()[0]
        self.assertEqual(reason.count("invalid or empty OGC geometry"), 2)

    def test_rows_without_geometry_hash_fall_back_to_direct_checks(self) -> None:
        connection = connect()
        build_candidates(connection)
        # No canonicalization yet: every geometry hash is NULL and the
        # validation must fall back to ST_IsValid/ST_IsEmpty.
        validate_candidate_geometries(connection)
        invalid = connection.execute(
            "SELECT source_id FROM contour_candidates WHERE status = 'invalid' ORDER BY source_id"
        ).fetchall()
        self.assertEqual([row[0] for row in invalid], ["5", "6"])


class LoadCandidateInfoTests(unittest.TestCase):
    def test_matches_per_row_spatial_computation(self) -> None:
        connection = connect()
        build_candidates(connection)
        canonicalize_candidate_table(connection)
        info = load_candidate_info(connection)
        expected = connection.execute(
            """
            SELECT candidate_id,
                   geometry IS NOT NULL AS geometry_present,
                   CASE WHEN geometry IS NULL THEN NULL ELSE ST_IsValid(geometry) END AS geometry_valid,
                   CASE WHEN geometry IS NULL THEN NULL ELSE ST_IsEmpty(geometry) END AS geometry_empty,
                   CASE WHEN geometry IS NULL THEN NULL ELSE ST_CRS(geometry) END AS crs,
                   CASE WHEN geometry IS NULL THEN NULL ELSE ST_GeometryType(geometry) END AS geometry_type
            FROM contour_candidates ORDER BY candidate_id
            """
        ).fetchall()
        got = [
            (
                row["candidate_id"],
                row["geometry_present"],
                row["geometry_valid"],
                row["geometry_empty"],
                row["crs"],
                row["geometry_type"],
            )
            for row in info
        ]
        self.assertEqual(got, expected)
        no_geometry = next(row for row in info if row["source_id"] == "4")
        self.assertFalse(no_geometry["geometry_present"])
        self.assertIsNone(no_geometry["geometry_valid"])
        self.assertIsNone(no_geometry["crs"])

    def test_matches_before_canonicalization_too(self) -> None:
        connection = connect()
        build_candidates(connection)
        # Rows without a geometry hash take the direct-check fallback.
        info = load_candidate_info(connection)
        expected = connection.execute(
            """
            SELECT candidate_id,
                   CASE WHEN geometry IS NULL THEN NULL ELSE ST_IsValid(geometry) END,
                   CASE WHEN geometry IS NULL THEN NULL ELSE ST_GeometryType(geometry) END
            FROM contour_candidates ORDER BY candidate_id
            """
        ).fetchall()
        got = [
            (row["candidate_id"], row["geometry_valid"], row["geometry_type"])
            for row in info
        ]
        self.assertEqual(got, expected)


class IncrementalCanonicalizationTests(unittest.TestCase):
    def test_second_pass_is_a_no_op(self) -> None:
        connection = connect()
        build_candidates(connection)
        canonicalize_candidate_table(connection)
        before = table_rows(connection)
        canonicalize_candidate_table(connection)
        self.assertEqual(table_rows(connection), before)

    def test_matches_a_full_recomputation_after_in_place_changes(self) -> None:
        incremental = connect()
        build_candidates(incremental)
        canonicalize_candidate_table(incremental)
        # Historical deductions rewrite `derivation` in place, then add rows.
        incremental.execute(
            "UPDATE contour_candidates SET derivation = 'graph' WHERE source_id = '1'"
        )
        insert_candidates(
            incremental,
            [candidate("7", OTHER, derivation="graph"), candidate("8", None)],
        )
        canonicalize_candidate_table(incremental)
        canonicalize_candidate_table(incremental)  # warm no-op

        reference = connect()
        build_candidates(reference)
        reference.execute(
            "UPDATE contour_candidates SET derivation = 'graph' WHERE source_id = '1'"
        )
        insert_candidates(
            reference,
            [candidate("7", OTHER, derivation="graph"), candidate("8", None)],
        )
        canonicalize_candidate_table(reference)
        canonicalize_candidate_table(reference)
        self.assertEqual(table_rows(incremental), table_rows(reference))
        # The derivation change rebinds the identity of source 1.
        source_one = [row for row in table_rows(incremental) if row[2] == "1"]
        self.assertEqual(len(source_one), 1)
        self.assertEqual(source_one[0][7], "graph")

    def test_status_and_review_reason_changes_do_not_rebind_identities(self) -> None:
        connection = connect()
        build_candidates(connection)
        canonicalize_candidate_table(connection)
        before = {row[0]: row for row in table_rows(connection)}
        connection.execute(
            "UPDATE contour_candidates SET status = 'needs_review', review_reason = 'held' "
            "WHERE source_id = '3'"
        )
        canonicalize_candidate_table(connection)
        after = {row[0]: row for row in table_rows(connection)}
        row_id = next(key for key, row in before.items() if row[2] == "3")
        self.assertEqual(before[row_id][0], after[row_id][0])  # candidate_id
        self.assertEqual(before[row_id][5], after[row_id][5])  # candidate_hash
        self.assertEqual(after[row_id][3], "needs_review")  # status preserved
        self.assertEqual(after[row_id][8], "held")  # review_reason preserved

    def test_sql_inserted_identities_are_recomputed(self) -> None:
        connection = connect()
        build_candidates(connection)
        canonicalize_candidate_table(connection)
        connection.execute(
            """
            INSERT INTO contour_candidates (candidate_id, entity_uri, source, source_id, status,
                                            geometry, geometry_hash, candidate_hash, approximation)
            VALUES ('garbage-id', 'uri/g', 'test', '9', 'needs_review',
                    ST_GeomFromText('POLYGON((7 7,8 7,8 8,7 8,7 7))'), NULL, 'garbage-hash', true)
            """
        )
        canonicalize_candidate_table(connection)
        row = connection.execute(
            "SELECT candidate_id, candidate_hash, geometry_hash, status, approximation "
            "FROM contour_candidates WHERE source_id = '9'"
        ).fetchone()
        self.assertNotEqual(row[0], "garbage-id")
        self.assertNotEqual(row[1], "garbage-hash")
        self.assertIsNotNone(row[2])  # geometry hash recomputed
        self.assertEqual(row[3], "needs_review")
        self.assertTrue(row[4])

    def test_exact_duplicates_are_removed(self) -> None:
        connection = connect()
        build_candidates(connection)
        insert_candidates(connection, [candidate("1", VALID)])  # exact duplicate
        canonicalize_candidate_table(connection)
        self.assertEqual(
            connection.execute("SELECT count(*) FROM contour_candidates").fetchone()[0],
            len(sample_candidates()),
        )

    def test_default_bindings_are_filled_on_later_passes(self) -> None:
        connection = connect()
        build_candidates(connection)
        canonicalize_candidate_table(connection)
        # A raw SQL row missing the defaults must still be completed.
        connection.execute(
            """
            INSERT INTO contour_candidates (entity_uri, source, source_id, geometry)
            VALUES ('uri/x', 'test', '10', ST_GeomFromText('POLYGON((4 4,5 4,5 5,4 5,4 4))'))
            """
        )
        canonicalize_candidate_table(connection)
        row = connection.execute(
            "SELECT status, approximation, candidate_id, candidate_hash FROM contour_candidates "
            "WHERE source_id = '10'"
        ).fetchone()
        self.assertEqual(row[0], "proposed")
        self.assertFalse(row[1])
        self.assertIsNotNone(row[2])
        self.assertIsNotNone(row[3])

    def test_create_candidate_table_drops_the_bookkeeping_table(self) -> None:
        connection = connect()
        build_candidates(connection)
        canonicalize_candidate_table(connection)
        self.assertTrue(
            connection.execute(
                "SELECT count(*) FROM duckdb_tables() WHERE table_name = 'contour_candidates_canonical_seen'"
            ).fetchone()[0]
        )
        create_candidate_table(connection, "contour_candidates")
        self.assertFalse(
            connection.execute(
                "SELECT count(*) FROM duckdb_tables() WHERE table_name = 'contour_candidates_canonical_seen'"
            ).fetchone()[0]
        )


class GeometryCheckCachePersistenceTests(unittest.TestCase):
    def test_save_and_preload_round_trip(self) -> None:
        source = connect()
        build_candidates(source)
        canonicalize_candidate_table(source)
        validate_candidate_geometries(source)
        expected = source.execute(
            "SELECT candidate_id, status, review_reason FROM contour_candidates ORDER BY candidate_id"
        ).fetchall()
        with tempfile.TemporaryDirectory() as root:
            directory = Path(root) / "derived" / "contours" / "geometry_checks"
            self.assertIsNotNone(save_geometry_check_cache(source, directory))
            self.assertTrue((directory / "manifest.json").is_file())
            self.assertTrue((directory / "geometry_checks.parquet").is_file())

            restored = connect()
            build_candidates(restored)
            canonicalize_candidate_table(restored)
            count = preload_geometry_check_cache(restored, directory)
            self.assertEqual(count, 4)
            ensure_geometry_checks(restored)  # every hash is already cached
            self.assertEqual(
                restored.execute(f"SELECT count(*) FROM {CHECKS_TABLE}").fetchone()[0],
                4,
            )
            validate_candidate_geometries(restored)
            got = restored.execute(
                "SELECT candidate_id, status, review_reason FROM contour_candidates ORDER BY candidate_id"
            ).fetchall()
            self.assertEqual(got, expected)

    def test_untrusted_caches_are_ignored_and_never_raise(self) -> None:
        source = connect()
        build_candidates(source)
        canonicalize_candidate_table(source)
        validate_candidate_geometries(source)
        with tempfile.TemporaryDirectory() as root:
            directory = Path(root) / "derived" / "contours" / "geometry_checks"
            save_geometry_check_cache(source, directory)
            manifest_path = directory / "manifest.json"
            manifest = json.loads(manifest_path.read_text(encoding="utf-8"))

            # A cache from another spatial build is ignored.
            other_version = dict(manifest, spatial_extension_version="another-version")
            manifest_path.write_text(json.dumps(other_version), encoding="utf-8")
            self.assertIsNone(preload_geometry_check_cache(connect(), directory))

            # A truncated/corrupt Parquet fails the manifest hash check.
            manifest_path.write_text(json.dumps(manifest), encoding="utf-8")
            (directory / "geometry_checks.parquet").write_bytes(b"not a parquet file")
            self.assertIsNone(preload_geometry_check_cache(connect(), directory))

            # An unreadable manifest is ignored.
            manifest_path.write_text("{not json", encoding="utf-8")
            self.assertIsNone(preload_geometry_check_cache(connect(), directory))

            # Another cache kind is ignored.
            manifest_path.write_text(
                json.dumps(dict(manifest, cache_kind="something_else")),
                encoding="utf-8",
            )
            self.assertIsNone(preload_geometry_check_cache(connect(), directory))

            # A missing directory is not an error.
            self.assertIsNone(
                preload_geometry_check_cache(connect(), Path(root) / "missing")
            )
            self.assertIsNone(preload_geometry_check_cache(connect(), None))

            # The recomputation still produces the full checks.
            recomputed = connect()
            build_candidates(recomputed)
            canonicalize_candidate_table(recomputed)
            validate_candidate_geometries(recomputed)
            self.assertEqual(
                recomputed.execute(f"SELECT count(*) FROM {CHECKS_TABLE}").fetchone()[
                    0
                ],
                4,
            )

    def test_export_without_checks_writes_nothing(self) -> None:
        connection = connect()
        with tempfile.TemporaryDirectory() as root:
            directory = Path(root) / "derived"
            self.assertIsNone(save_geometry_check_cache(connection, directory))
            self.assertFalse(directory.exists())


class DerivedCacheExportTests(unittest.TestCase):
    """The ``cache`` command exports ``_derived_cache/`` under ``derived/``."""

    def test_derived_files_are_routed_under_derived(self) -> None:
        with tempfile.TemporaryDirectory() as root:
            working = Path(root) / "output"
            raw = working / "01_processing" / "raw"
            raw.mkdir(parents=True)
            (raw / "data.json").write_text("{}", encoding="utf-8")
            derived = working / "_derived_cache" / "contours" / "geometry_checks"
            derived.mkdir(parents=True)
            (derived / "manifest.json").write_text("{}", encoding="utf-8")
            (derived / "geometry_checks.parquet").write_bytes(b"bytes")

            files = _collect_raw_files(working)
            relatives = sorted(relative for _, relative in files)
            self.assertIn("insee/data.json", relatives)
            self.assertIn("derived/contours/geometry_checks/manifest.json", relatives)
            self.assertIn(
                "derived/contours/geometry_checks/geometry_checks.parquet", relatives
            )

    def test_cache_raw_data_exports_raw_and_derived_together(self) -> None:
        with tempfile.TemporaryDirectory() as root:
            working = Path(root) / "output"
            raw = working / "01_processing" / "raw"
            raw.mkdir(parents=True)
            (raw / "data.json").write_text("{}", encoding="utf-8")
            derived = working / "_derived_cache" / "contours" / "geometry_checks"
            derived.mkdir(parents=True)
            (derived / "manifest.json").write_text("{}", encoding="utf-8")
            destination = Path(root) / "cache"
            cache_raw_data(working, str(destination), force=True, log_stdout=False)
            self.assertTrue((destination / "insee" / "data.json").is_file())
            self.assertTrue(
                (
                    destination
                    / "derived"
                    / "contours"
                    / "geometry_checks"
                    / "manifest.json"
                ).is_file()
            )

    def test_working_directory_without_derived_cache_is_unchanged(self) -> None:
        with tempfile.TemporaryDirectory() as root:
            working = Path(root) / "output"
            raw = working / "01_processing" / "raw"
            raw.mkdir(parents=True)
            (raw / "data.json").write_text("{}", encoding="utf-8")
            files = _collect_raw_files(working)
            self.assertEqual([relative for _, relative in files], ["insee/data.json"])


if __name__ == "__main__":  # pragma: no cover
    unittest.main()
