from __future__ import annotations

import tempfile
import unittest
from pathlib import Path
from typing import Any

from rnipp_geo_data_collector.annotation.categories import classify_entity
from rnipp_geo_data_collector.annotation.server import AnnotationApplication


def make_entity(
    registry_key: str,
    uri: str,
    *,
    code: str = "75001",
    label: str = "Entité",
    location: str | None = None,
    end_date: str | None = None,
) -> dict[str, Any]:
    return {
        "entity_key": f"{registry_key}|{uri}",
        "entity_type": registry_key,
        "uri": uri,
        "insee_code": code,
        "label": label,
        "start_date": "1943-01-01",
        "end_date": end_date,
        "location_typology": location,
        "iso3": "",
    }


def make_item(item_id: str, entity: dict[str, Any]) -> dict[str, Any]:
    candidate_id = f"candidate-{item_id}"
    candidate_hash = f"hash-{item_id}"
    return {
        "item_id": item_id,
        "entity_key": entity["entity_key"],
        "entity_uri": entity["uri"],
        "cog_row_hash": f"row-{item_id}",
        "candidate_id": candidate_id,
        "candidate_hash": candidate_hash,
        "can_accept": True,
        "candidate": {
            "candidate_id": candidate_id,
            "candidate_hash": candidate_hash,
            "entity_key": entity["entity_key"],
            "entity_uri": entity["uri"],
            "cog_row_hash": f"row-{item_id}",
            "source": "test",
            "source_id": f"source-{item_id}",
            "source_period": "current",
            "source_snapshot": "snapshot",
            "source_hash": "source-hash",
            "geometry_hash": f"geometry-{item_id}",
            "geometry_present": True,
            "geometry_valid": True,
            "crs": "OGC:CRS84",
            "geometry_type": "POINT",
            "status": "proposed",
            "approximation": False,
            "derivation": "exact",
            "match_method": "exact",
            "geometry": {"type": "Point", "coordinates": [2, 48]},
        },
        "entity": entity,
        "alertes": [],
        "reasons": [],
        "proposals": [],
    }


class CategoryClassificationTests(unittest.TestCase):
    def test_commune_locations_and_historical_flag(self) -> None:
        metropolitan = make_entity(
            "insee_communes", "uri/metro", location="france_metropolitaine"
        )
        self.assertEqual(classify_entity(metropolitan)["category"], "communes_metro")
        self.assertFalse(classify_entity(metropolitan)["historical"])

        historical = dict(metropolitan, end_date="1973-01-01")
        self.assertEqual(classify_entity(historical)["category"], "communes_metro")
        self.assertTrue(classify_entity(historical)["historical"])

        for location, expected in (
            ("guadeloupe", "communes_dom"),
            ("martinique", "communes_dom"),
            ("guyane", "communes_dom"),
            ("reunion", "communes_dom"),
            ("polynesie_française", "communes_com"),
            ("nouvelle_caledonie", "communes_com"),
            ("saint_martin", "communes_com"),
        ):
            with self.subTest(location=location):
                entity = make_entity(
                    "insee_communes", f"uri/{location}", location=location
                )
                self.assertEqual(classify_entity(entity)["category"], expected)

        for location in ("maroc", "tunisie", "algerie"):
            with self.subTest(location=location):
                entity = make_entity(
                    "insee_communes",
                    f"uri/{location}",
                    location=location,
                    end_date="1956-01-01",
                )
                self.assertEqual(
                    classify_entity(entity)["category"],
                    "anciennes_communes_maghreb",
                )

        old_mayotte = make_entity(
            "insee_communes", "uri/old-mayotte", code="98501", location="mayotte", end_date="2007-02-23"
        )
        current_mayotte = make_entity(
            "insee_communes", "uri/mayotte", code="97606", location="mayotte"
        )
        self.assertEqual(classify_entity(old_mayotte)["category"], "communes_dom")
        self.assertEqual(classify_entity(current_mayotte)["category"], "communes_com")

    def test_registry_and_former_colony_categories(self) -> None:
        expected = {
            "insee_arrondissements_municipaux": "arrondissements_municipaux",
            "insee_departements": "departements",
            "insee_districts": "districts",
            "insee_circonscriptions": "circonscriptions",
            "insee_pays": "pays",
            "insee_territoire": "territoires_etrangers",
        }
        for registry_key, category in expected.items():
            with self.subTest(registry_key=registry_key):
                entity = make_entity(registry_key, f"uri/{registry_key}")
                self.assertEqual(classify_entity(entity)["category"], category)

        current = make_entity("insee_collectivites_outremer", "uri/current-com")
        historical = make_entity(
            "insee_collectivites_outremer", "uri/old-com", end_date="1960-01-01"
        )
        self.assertEqual(classify_entity(current)["category"], "collectivites_outremer")
        self.assertEqual(classify_entity(historical)["category"], "anciennes_colonies")


class CategoryNavigationTests(unittest.TestCase):
    def test_category_filter_and_live_counts(self) -> None:
        entities = [
            make_entity(
                "insee_communes", "uri/metro", location="france_metropolitaine"
            ),
            make_entity(
                "insee_communes",
                "uri/maghreb",
                location="maroc",
                end_date="1956-01-01",
            ),
            make_entity(
                "insee_collectivites_outremer",
                "uri/old-com",
                end_date="1960-01-01",
            ),
            make_entity("insee_pays", "uri/country"),
        ]
        items = [make_item(entity["uri"].split("/")[-1], entity) for entity in entities]
        with tempfile.TemporaryDirectory() as temporary:
            application = AnnotationApplication(
                {"items": items, "counts": {}},
                review_file=Path(temporary) / "review.json",
                reviewer="alice",
            )
            payload = application.case(category="anciennes_communes_maghreb")
            self.assertEqual(payload["case"]["proposals"][0]["item_id"], "maghreb")
            self.assertEqual(payload["navigation"]["total"], 1)
            self.assertEqual(payload["case"]["category"], "anciennes_communes_maghreb")
            self.assertEqual(payload["filters"]["category"], "anciennes_communes_maghreb")
            self.assertFalse(payload["navigation"]["outside_filters"])

            outside = application.case(
                "metro", category="anciennes_communes_maghreb"
            )
            self.assertEqual(outside["case"]["proposals"][0]["item_id"], "metro")
            self.assertTrue(outside["navigation"]["outside_filters"])
            self.assertEqual(outside["navigation"]["total"], 1)
            self.assertIsNone(outside["navigation"]["previous_case_id"])
            self.assertIsNone(outside["navigation"]["next_case_id"])

            summaries = {
                summary["id"]: summary for summary in payload["categories"]
            }
            self.assertEqual(summaries["communes_metro"]["items"], 1)
            self.assertEqual(summaries["communes_metro"]["undecided"], 1)
            self.assertEqual(summaries["anciennes_colonies"]["items"], 1)
            self.assertEqual(summaries["pays"]["entities"], 1)

            application.decide("maghreb", decision="reject", note="source à revoir")
            updated = {
                summary["id"]: summary
                for summary in application.categories()["categories"]
            }
            self.assertEqual(updated["anciennes_communes_maghreb"]["rejected"], 1)
            self.assertEqual(updated["anciennes_communes_maghreb"]["undecided"], 0)

            with self.assertRaisesRegex(ValueError, "Catégorie"):
                application.case(category="unknown-category")


if __name__ == "__main__":
    unittest.main()
