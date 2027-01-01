"""Curated partitions of steps 14-15: reused decisions, parts and unions."""

import csv
import json
import tempfile
import unittest
from pathlib import Path
from typing import Any

from rnipp_geo_data_collector.contours.resolution import _ingest_partition
from rnipp_geo_data_collector.contours.store import create_candidate_table
from rnipp_geo_data_collector.contours.validation import read_validated_entities
from rnipp_geo_data_collector.metadata import (
    GeometryColumnDataType,
    GeoParquetFileMetadata,
    InfoCurrentStoredData,
    StringColumnDataType,
)
from rnipp_geo_data_collector.processings import (
    foreign_territories_geometries as foreign,
)
from rnipp_geo_data_collector.processings import former_colonies_geometries as former
from tests.test_blocked_contour_rules import _Base, _box
from tests.test_deductions import FULL, known_candidate, row

COLUMNS = [StringColumnDataType(name="insee_code"), GeometryColumnDataType(name="geometry")]
BOWTIE = [[[0, 0], [2, 2], [2, 0], [0, 2], [0, 0]]]


class ValidatedPartitionTests(_Base):
    def test_past_validation_wins_over_review_grade_candidates(self) -> None:
        entity = row("annam", "98502", "1943-01-01", "1954-07-20", entity_type="pays")
        for status, accepted in (("validated", True), ("needs_review", False)):
            with self.subTest(status):
                found = self._resolve(
                    [entity],
                    [
                        known_candidate(
                            entity, FULL, "p", match_method="partition_validated", status=status
                        ),
                        known_candidate(
                            entity, _box(0, 1.2), "ohm", match_method="ohm_name_fuzzy"
                        ),
                    ],
                )
                self.assertEqual("annam" in found, accepted)

    def test_only_validee_decisions_count(self) -> None:
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder) / "review.json"
            self.assertEqual(read_validated_entities(path), set())
            path.write_text("{", encoding="utf-8")
            self.assertEqual(read_validated_entities(path), set())
            path.write_text(
                json.dumps(
                    {
                        "entites": {
                            "98502|1943-01-01": {"decision": "validee"},
                            "99506|1962-01-01": {"decision": "rejetee"},
                        }
                    }
                ),
                encoding="utf-8",
            )
            self.assertEqual(read_validated_entities(path), {"98502|1943-01-01"})


class CuratedStepTests(_Base):
    def setUp(self) -> None:
        super().setUp()
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.root = Path(folder.name)
        self.curated = self.root / "curated"
        self.curated.mkdir()
        self.stored = InfoCurrentStoredData()

    def _store(self, key: str, select: str) -> None:
        path = self.root / f"{key}.parquet"
        self.connection.execute(f"COPY ({select}) TO '{path}' (FORMAT PARQUET)")
        self.stored.add_data(key, GeoParquetFileMetadata(path, COLUMNS))

    def _spec(self, rows: list[dict[str, Any]], review: str, validated: list[str]) -> None:
        fields = ["insee_code", "label", "start_date", "end_date", "famille", "territoire", "builder", "iso3", "formes", "asset", "parametres", "geometry_source", "confiance", "needs_review", "notes"]
        with (self.curated / "entites.csv").open("w", encoding="utf-8", newline="") as f:
            writer: csv.DictWriter[str] = csv.DictWriter(f, fields)
            writer.writeheader()
            for item in rows:
                item["parametres"] = json.dumps(item.get("parametres", {}))
                writer.writerow(item)
        decisions = {key: {"decision": "validee"} for key in validated}
        (self.curated / review).write_text(json.dumps({"entites": decisions}), encoding="utf-8")

    def _rows(self, key: str) -> dict[str, tuple[Any, ...]]:
        path = self.stored.get_data(key).path
        return {
            code: tuple(rest)
            for code, *rest in self.connection.execute(
                "SELECT insee_code, validated, ST_IsValid(geometry), "
                f"round(ST_Area(geometry), 6) FROM read_parquet('{path}')"
            ).fetchall()
        }

    def test_foreign_parts_repair_and_decisions(self) -> None:
        self._store(
            "geoboundaries_esp_adm0",
            "SELECT 'ESP' AS shape_iso, ST_GeomFromText("
            "'MULTIPOLYGON(((0 0,9 0,9 9,0 9,0 0)),((20 0,21 0,21 1,20 1,20 0)))') AS geometry",
        )
        feature = {
            "type": "Feature",
            "properties": {"cle": "vn"},
            "geometry": {"type": "Polygon", "coordinates": BOWTIE},
        }
        (self.curated / foreign.CSHAPES_SPANS_FILENAME).write_text(
            json.dumps({"type": "FeatureCollection", "features": [feature]}),
            encoding="utf-8",
        )
        common = {"start_date": "1954-07-20", "end_date": "1976-07-02", "famille": "pays"}
        self._spec(
            [
                {
                    **common, "insee_code": "99313", "builder": "geoboundaries_adm0",
                    "iso3": "ESP", "parametres": {"emprises": [[19, -1, 22, 2]]},
                },
                {
                    **common, "insee_code": "99244", "builder": "cshapes_span",
                    "asset": foreign.CSHAPES_SPANS_FILENAME, "parametres": {"cshapes_cle": "vn"},
                },
            ],
            foreign.REVIEW_FILENAME,
            ["99244|1954-07-20"],
        )
        foreign.foreign_territories_geometries(
            self.connection, self.stored, self.root / "15", self.curated
        )
        self.assertEqual(
            self._rows(foreign.FOREIGN_TERRITORIES_REGISTRY_KEY),
            {"99313": (False, True, 1.0), "99244": (True, True, 2.0)},
        )

    def test_overseas_union_of_current_contours(self) -> None:
        def chain(rows: str) -> str:
            return (
                "SELECT code AS insee_code, sd::DATE AS start_date, ed::DATE AS end_date, "
                f"ST_GeomFromText(wkt) AS geometry FROM (VALUES {rows}) t(code, sd, ed, wkt)"
            )

        self._store(
            "insee_collectivites_outremer",
            chain(
                "('98702','1943-01-01','1946-03-21',NULL),"
                "('98601','1943-01-01','1946-03-21',NULL),"
                f"('977','2007-02-23',NULL,'{_box(1, 2)}')"
            ),
        )
        self._store(
            "insee_departements", chain(f"('971','2007-02-23',NULL,'{_box(0, 1)}')")
        )
        self._store("insee_communes", chain("('98735','1943-01-01',NULL,NULL)"))
        self._store(
            "contour_candidates_osm",
            "SELECT '98714' AS source_entity_key, 'communes' AS entity_type, "
            "'insee_code_exact' AS match_method, 'h' AS geometry_hash, "
            f"ST_GeomFromText('{_box(5, 6)}') AS geometry",
        )
        common = {
            "start_date": "1943-01-01", "end_date": "1946-03-21",
            "famille": "ameriques", "builder": "chain_union",
        }
        self._spec(
            [
                {
                    **common, "insee_code": "98702",
                    "parametres": {
                        "pieces": {
                            "insee_departements": ["971"],
                            "insee_collectivites_outremer": ["977"],
                        }
                    },
                },
                # A missing piece must not produce a truncated contour.
                {
                    **common, "insee_code": "98601",
                    "parametres": {"pieces": {"insee_communes": ["98714", "98799"]}},
                },
            ],
            former.REVIEW_FILENAME,
            [],
        )
        former.former_colonies_geometries(
            self.connection, self.stored, self.root / "14", self.curated
        )
        self.assertEqual(
            self._rows(former.FORMER_COLONIES_REGISTRY_KEY), {"98702": (False, True, 2.0)}
        )

    def test_partition_status_at_ingestion(self) -> None:
        entity = row("annam", "98502", "1943-01-01", "1954-07-20",
                     entity_type="collectivites_outremer")
        entity["registry_key"] = "insee_collectivites_outremer"
        self._resolve([entity], [])
        for extra, expected in ((", true AS validated", "validated"), ("", "needs_review")):
            with self.subTest(expected):
                path = self.root / f"{expected}.parquet"
                self.connection.execute(
                    "COPY (SELECT '98502' AS insee_code, DATE '1943-01-01' AS start_date, "
                    "DATE '1954-07-20' AS end_date, 'x' AS geometry_source, "
                    f"true AS needs_review, 'n' AS notes{extra}, "
                    f"ST_GeomFromText('{FULL}') AS geometry) TO '{path}' (FORMAT PARQUET)"
                )
                create_candidate_table(self.connection)
                _ingest_partition(
                    self.connection, registry_key="former_colonies_1943_2007", path=path,
                    target_keys=("insee_collectivites_outremer",),
                )
                self.assertEqual(
                    self.connection.execute("SELECT status FROM contour_candidates").fetchall(),
                    [(expected,)],
                )


class CuratedSpecTests(unittest.TestCase):
    def test_committed_specs_are_consistent(self) -> None:
        directory = former.DEFAULT_REPO_ROOT / former.CURATED_DIR_RELPATH
        unions = [e for e in former._read_entities(directory) if e.builder == "chain_union"]
        polynesia = [
            code
            for entity in unions
            if entity.insee_code in {f"9860{n}" for n in range(1, 7)}
            for code in entity.parametres["pieces"]["insee_communes"]
        ]
        # The six districts share the 48 communes without overlap.
        self.assertEqual(sorted(polynesia), [str(code) for code in range(98711, 98759)])

        directory = foreign.DEFAULT_REPO_ROOT / foreign.CURATED_DIR_RELPATH
        asset = json.loads(
            (directory / foreign.OHM_RELATIONS_FILENAME).read_text(encoding="utf-8")
        )
        keys = {item["properties"]["cog_key"] for item in asset["features"]}
        used = {
            e.cog_key
            for e in foreign._read_entities(directory)
            if e.builder in {"ohm_relation", "osm_relation"}
        }
        self.assertEqual(keys, used)


if __name__ == "__main__":
    unittest.main()
