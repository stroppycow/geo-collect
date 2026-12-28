import csv
import tempfile
import unittest
from pathlib import Path

import duckdb

from rnipp_geo_data_collector.contours.model import file_hash
from rnipp_geo_data_collector.metadata import (
    DateColumnDataType,
    GeoCSVFileMetadata,
    InfoCurrentStoredData,
    IntegerColumnDataType,
    StringColumnDataType,
)
from rnipp_geo_data_collector.processings.postal_codes_merge import merge_postal_codes

COG_FIELDS = [
    "uri",
    "insee_code",
    "label",
    "article_code",
    "parent_uri",
    "start_event_uri",
    "end_event_uri",
    "start_date",
    "end_date",
    "parent_uri_count",
    "start_date_count",
    "end_date_count",
]
COMMUNE_FIELDS = COG_FIELDS + ["location_typology"]
LAPOSTE_FIELDS = [
    "insee_code",
    "name",
    "postal_code",
    "delivery_label",
    "associated_name",
]


def cog_row(
    uri: str,
    code: str,
    label: str,
    start: str,
    end: str | None,
    *,
    start_event: str = "",
    end_event: str = "",
) -> dict[str, str | None]:
    return {
        "uri": uri,
        "insee_code": code,
        "label": label,
        "article_code": "0",
        "parent_uri": "",
        "start_event_uri": start_event,
        "end_event_uri": end_event,
        "start_date": start,
        "end_date": end,
        "parent_uri_count": "0",
        "start_date_count": "1",
        "end_date_count": "1" if end else "0",
        "location_typology": "france_metropolitaine",
    }


class PostalCodesMergeDeterminismTests(unittest.TestCase):
    def setUp(self) -> None:
        self.temporary = tempfile.TemporaryDirectory()
        self.root = Path(self.temporary.name)
        self.connection = duckdb.connect()
        self.connection.execute("SET threads=1")

    def tearDown(self) -> None:
        self.connection.close()
        self.temporary.cleanup()

    def _write_csv(
        self, path: Path, fields: list[str], rows: list[dict[str, str | None]]
    ) -> None:
        path.parent.mkdir(parents=True, exist_ok=True)
        with path.open("w", encoding="utf-8", newline="") as stream:
            writer = csv.DictWriter(stream, fieldnames=fields)
            writer.writeheader()
            writer.writerows(rows)

    def _metadata(self, path: Path, fields: list[str]) -> GeoCSVFileMetadata:
        columns = []
        for name in fields:
            if name in {"start_date", "end_date"}:
                columns.append(DateColumnDataType(name, "%Y-%m-%d"))
            elif name.endswith("_count"):
                columns.append(IntegerColumnDataType(name))
            else:
                columns.append(StringColumnDataType(name))
        return GeoCSVFileMetadata(path, True, ",", "utf-8", columns)

    def _registry(self, name: str, reverse: bool) -> InfoCurrentStoredData:
        directory = self.root / name
        communes = [
            cog_row(
                "http://id.insee.fr/geo/commune/a",
                "A",
                "Alpha",
                "1943-01-01",
                "1973-01-01",
                end_event="event/fusion",
            ),
            cog_row(
                "http://id.insee.fr/geo/commune/b",
                "B",
                "Beta",
                "1943-01-01",
                "1973-01-01",
                end_event="event/fusion",
            ),
            cog_row(
                "http://id.insee.fr/geo/commune/new",
                "N",
                "New",
                "1973-01-01",
                None,
                start_event="event/fusion",
            ),
            cog_row(
                "http://id.insee.fr/geo/commune/isolated",
                "I",
                "Isolated",
                "1943-01-01",
                None,
            ),
        ]
        arrondissements = [
            cog_row(
                "http://id.insee.fr/geo/arrondissementMunicipal/arr",
                "ARR",
                "Arrondissement",
                "1973-01-01",
                None,
            )
        ]
        if reverse:
            communes.reverse()
            arrondissements.reverse()
        commune_path = directory / "communes.csv"
        arrondissement_path = directory / "arrondissements_municipaux.csv"
        laposte_path = directory / "laposte.csv"
        self._write_csv(commune_path, COMMUNE_FIELDS, communes)
        self._write_csv(
            arrondissement_path,
            COG_FIELDS,
            [{key: value for key, value in row.items() if key != "location_typology"} for row in arrondissements],
        )
        self._write_csv(laposte_path, LAPOSTE_FIELDS, [])
        registry = InfoCurrentStoredData()
        registry.add_data(
            "insee_communes", self._metadata(commune_path, COMMUNE_FIELDS)
        )
        registry.add_data(
            "insee_arrondissements_municipaux",
            self._metadata(arrondissement_path, COG_FIELDS),
        )
        registry.add_data(
            "laposte_hexasmal", self._metadata(laposte_path, LAPOSTE_FIELDS)
        )
        return registry

    def test_reordered_inputs_produce_identical_enriched_files(self) -> None:
        outputs = []
        for name, reverse in (("first", False), ("second", True)):
            output = self.root / f"output-{name}"
            merge_postal_codes(self.connection, self._registry(name, reverse), output)
            outputs.append(output)

        for filename in ("communes.csv", "arrondissements_municipaux.csv"):
            self.assertEqual(
                file_hash(outputs[0] / filename),
                file_hash(outputs[1] / filename),
                filename,
            )

        with (outputs[0] / "communes.csv").open(encoding="utf-8", newline="") as stream:
            rows = list(csv.DictReader(stream))
        self.assertEqual([row["uri"] for row in rows], sorted(row["uri"] for row in rows))
        self.assertEqual(len({row["cluster_id"] for row in rows}), 2)


if __name__ == "__main__":
    unittest.main()
