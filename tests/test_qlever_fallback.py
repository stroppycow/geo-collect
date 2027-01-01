"""Tests of the QLever fallback source (processings/qlever_fallback.py)."""

from __future__ import annotations

import unittest
from typing import Any

from rnipp_geo_data_collector.acquisition.suppliers.qlever.config import (
    QleverSupplierConfig,
)
from rnipp_geo_data_collector.processings.frugal_http import (
    RemoteEndpointError,
    RemoteRequestError,
)
from rnipp_geo_data_collector.processings.osm_candidates import (
    _qlever_assembly_result,
    assemble_relation_candidate,
    assemble_way_candidate,
)
from rnipp_geo_data_collector.processings.qlever_fallback import (
    QleverRequest,
    build_qlever_element_query,
    build_qlever_name_query,
    build_qlever_place_query,
    build_qlever_place_supplement_query,
    build_qlever_ref_insee_query,
    convert_boundary_response,
    convert_place_response,
    convert_qlever_response,
    qlever_canonical_request,
    run_qlever_query,
)

RELATION_URI = "https://www.openstreetmap.org/relation/142240"
NODE_URI = "https://www.openstreetmap.org/node/555729285"
WAY_URI = "https://www.openstreetmap.org/way/177945817"
POLYGON_WKT = "POLYGON((0 0,1 0,1 1,0 1,0 0))"


def uri(value: str) -> dict[str, str]:
    return {"type": "uri", "value": value}


def literal(value: Any, datatype: str | None = None) -> dict[str, Any]:
    binding: dict[str, Any] = {"type": "literal", "value": value}
    if datatype is not None:
        binding["datatype"] = datatype
    return binding


def sparql_result(bindings: list[dict[str, Any]]) -> dict[str, Any]:
    return {"head": {"vars": []}, "results": {"bindings": bindings}}


def boundary_row(
    element_uri: str,
    *,
    name: str = "L'Abergement-Clémenciat",
    insee: str = "01001",
    admin_level: Any = 8,
    complete: Any = True,
    wkt: str | None = POLYGON_WKT,
) -> dict[str, Any]:
    row: dict[str, Any] = {
        "elem": uri(element_uri),
        "name": literal(name),
        "insee": literal(insee),
        "boundary": literal("administrative"),
        "admin_level": literal(admin_level, "http://www.w3.org/2001/XMLSchema#int"),
        "type": literal("boundary"),
    }
    if complete is not None:
        row["complete"] = literal(
            complete, "http://www.w3.org/2001/XMLSchema#boolean"
        )
    if wkt is not None:
        row["wkt"] = literal(wkt, "http://www.opengis.net/ont/geosparql#wktLiteral")
    return row


class QueryBuilderTests(unittest.TestCase):
    def test_ref_insee_query_lists_the_codes_and_selects_tags(self) -> None:
        query = build_qlever_ref_insee_query(["75056", "01001"])
        self.assertIn('VALUES ?insee { "01001" "75056" }', query)
        self.assertIn("osmkey:ref:INSEE ?insee", query)
        self.assertIn("PREFIX osmkey:", query)
        self.assertIn("geo:hasGeometry/geo:asWKT", query)
        self.assertIn("osm2rdf:hasCompleteGeometry", query)

    def test_name_query_restricts_to_administrative_boundaries(self) -> None:
        query = build_qlever_name_query(["Abaucourt"])
        self.assertIn('osmkey:boundary "administrative"', query)
        self.assertIn("VALUES ?name {", query)

    def test_element_query_targets_the_class_of_the_element(self) -> None:
        way_query = build_qlever_element_query("way", 177945817)
        self.assertIn(f"VALUES ?elem {{ <{WAY_URI}> }}", way_query)
        self.assertIn("a <https://www.openstreetmap.org/way>", way_query)
        relation_query = build_qlever_element_query("relation", 142240)
        self.assertIn("a <https://www.openstreetmap.org/relation>", relation_query)

    def test_place_query_filters_place_values_and_node_class(self) -> None:
        query = build_qlever_place_query(["Alpha"])
        self.assertIn("osmkey:place ?place", query)
        self.assertIn("a <https://www.openstreetmap.org/node>", query)
        self.assertIn('FILTER(?place IN ("city", "town", "village", "hamlet", "quarter"))', query)

    def test_place_query_binds_the_node_geometry(self) -> None:
        # Regression: an unbound ?wkt makes every row come back without
        # coordinates, and convert_place_response then drops the whole
        # place-seed response (Sailly-Achâtel Voronoi seeds).
        query = build_qlever_place_query(["Sailly", "Achâtel"])
        self.assertIn("OPTIONAL { ?node geo:hasGeometry/geo:asWKT ?wkt }", query)
        self.assertIn("SELECT ?node ?name ?place ?insee ?wkt", query)

    def test_place_supplement_query_and_conversion(self) -> None:
        query = build_qlever_place_supplement_query(
            {"Berny sur Noye"}, ("hamlet", "locality"), "80010"
        )
        self.assertIn('VALUES ?name { "Berny sur Noye" }', query)
        self.assertIn('?rel osmkey:ref:INSEE "80010"', query)
        self.assertIn('osmrel:member_role "admin_centre"', query)
        self.assertNotIn(
            "UNION",
            build_qlever_place_supplement_query({"A"}, ("hamlet",), None),
        )
        node = "https://www.openstreetmap.org/node/26697531"
        payload = convert_qlever_response(
            QleverRequest(
                kind="place_seed_supplement", query=query, bbox=(49.0, 2.0, 50.0, 3.0)
            ),
            {
                "results": {
                    "bindings": [
                        {
                            "rel": {
                                "type": "uri",
                                "value": "https://www.openstreetmap.org/relation/7",
                            },
                            "node": {"type": "uri", "value": node},
                            "name": {"type": "literal", "value": "Ailly-sur-Noye"},
                            "place": {"type": "literal", "value": "village"},
                            "wkt": {
                                "type": "literal",
                                "value": "POINT(2.3645669 49.7580993)",
                            },
                        }
                    ]
                }
            },
        )
        self.assertEqual(
            [element["type"] for element in payload["elements"]],
            ["node", "relation"],
        )
        self.assertEqual(
            payload["elements"][1]["members"],
            [{"type": "node", "ref": 26697531, "role": "admin_centre"}],
        )

    def test_string_literals_are_escaped(self) -> None:
        query = build_qlever_ref_insee_query(['01"001\\'])
        self.assertIn('"01\\"001\\\\"', query)

    def test_canonical_request_includes_the_bbox_of_place_seeds(self) -> None:
        without = QleverRequest(kind="ref:insee", query="Q")
        self.assertEqual(
            qlever_canonical_request(without), {"kind": "ref:insee", "query": "Q"}
        )
        with_bbox = QleverRequest(
            kind="place_seed", query="Q", bbox=(1.0, 2.0, 3.0, 4.0)
        )
        self.assertEqual(
            qlever_canonical_request(with_bbox),
            {"kind": "place_seed", "query": "Q", "bbox": [1.0, 2.0, 3.0, 4.0]},
        )


class BoundaryConversionTests(unittest.TestCase):
    def test_relation_tags_and_complete_geometry_are_converted(self) -> None:
        payload = convert_boundary_response(
            sparql_result([boundary_row(RELATION_URI)])
        )
        self.assertEqual(
            payload,
            {
                "elements": [
                    {
                        "type": "relation",
                        "id": 142240,
                        "tags": {
                            "name": "L'Abergement-Clémenciat",
                            "ref:INSEE": "01001",
                            "boundary": "administrative",
                            "admin_level": "8",
                            "type": "boundary",
                        },
                        "qlever_geometry": {"wkt": POLYGON_WKT, "complete": True},
                    }
                ]
            },
        )

    def test_insee_tag_is_mapped_to_ref_insee(self) -> None:
        payload = convert_boundary_response(
            sparql_result([boundary_row(RELATION_URI, insee="75056")])
        )
        self.assertEqual(payload["elements"][0]["tags"]["ref:INSEE"], "75056")

    def test_rows_of_other_element_types_are_filtered_out(self) -> None:
        payload = convert_boundary_response(
            sparql_result([boundary_row(NODE_URI), boundary_row(WAY_URI)])
        )
        self.assertEqual(payload, {"elements": []})
        ways = convert_boundary_response(
            sparql_result([boundary_row(WAY_URI)]), element_type="way"
        )
        self.assertEqual(ways["elements"][0]["type"], "way")
        self.assertEqual(ways["elements"][0]["id"], 177945817)

    def test_relation_without_the_completeness_flag_is_incomplete(self) -> None:
        payload = convert_boundary_response(
            sparql_result([boundary_row(RELATION_URI, complete=None)])
        )
        self.assertFalse(payload["elements"][0]["qlever_geometry"]["complete"])

    def test_relation_flagged_incomplete_is_kept_as_incomplete(self) -> None:
        payload = convert_boundary_response(
            sparql_result([boundary_row(RELATION_URI, complete=False)])
        )
        self.assertFalse(payload["elements"][0]["qlever_geometry"]["complete"])

    def test_way_geometry_is_complete_without_a_flag(self) -> None:
        payload = convert_boundary_response(
            sparql_result([boundary_row(WAY_URI, complete=None)]),
            element_type="way",
        )
        self.assertTrue(payload["elements"][0]["qlever_geometry"]["complete"])

    def test_rows_of_one_element_are_merged(self) -> None:
        first = boundary_row(RELATION_URI, name="First", wkt=POLYGON_WKT)
        second = boundary_row(RELATION_URI, name="Second", wkt="POLYGON((9 9,9 9,9 9,9 9))")
        del second["complete"]
        payload = convert_boundary_response(sparql_result([first, second]))
        element = payload["elements"][0]
        # The first WKT row wins; the missing completeness flag of the second
        # row does not erase the explicit flag of the first.
        self.assertEqual(element["qlever_geometry"], {"wkt": POLYGON_WKT, "complete": True})
        self.assertEqual(element["tags"]["name"], "Second")


class PlaceConversionTests(unittest.TestCase):
    def row(self, node_uri: str, point: str, *, name: str = "Alpha") -> dict[str, Any]:
        row: dict[str, Any] = {
            "node": uri(node_uri),
            "name": literal(name),
            "place": literal("town"),
            "wkt": literal(point),
        }
        return row

    def test_point_becomes_lon_lat_and_tags(self) -> None:
        payload = convert_place_response(
            sparql_result([self.row(NODE_URI, "POINT(2.345 48.897)")])
        )
        self.assertEqual(
            payload,
            {
                "elements": [
                    {
                        "type": "node",
                        "id": 555729285,
                        "lon": 2.345,
                        "lat": 48.897,
                        "tags": {"name": "Alpha", "place": "town"},
                    }
                ]
            },
        )

    def test_bbox_filters_points_outside_the_envelope(self) -> None:
        inside = self.row(NODE_URI, "POINT(2.0 48.5)")
        outside = self.row(
            "https://www.openstreetmap.org/node/2", "POINT(10.0 48.5)"
        )
        payload = convert_place_response(
            sparql_result([inside, outside]), bbox=(48.0, 1.0, 49.0, 3.0)
        )
        self.assertEqual(len(payload["elements"]), 1)
        self.assertEqual(payload["elements"][0]["id"], 555729285)

    def test_non_point_geometries_and_non_nodes_are_skipped(self) -> None:
        payload = convert_place_response(
            sparql_result(
                [
                    self.row(NODE_URI, POLYGON_WKT),
                    {
                        "node": uri(WAY_URI),
                        "name": literal("Alpha"),
                        "place": literal("town"),
                        "wkt": literal("POINT(1.0 2.0)"),
                    },
                    {"node": uri(NODE_URI), "name": literal("Alpha")},
                ]
            )
        )
        self.assertEqual(payload, {"elements": []})


class RunQueryTests(unittest.TestCase):
    def setUp(self) -> None:
        self.config = QleverSupplierConfig(
            min_request_interval_seconds=0.0,
            rate_limit_wait_seconds=0.0,
            max_retries=0,
        )

    class Session:
        def __init__(self, response: Any) -> None:
            self.response = response
            self.calls: list[dict[str, Any]] = []

        def post(self, **kwargs: Any) -> Any:
            self.calls.append(kwargs)
            return self.response

    class Response:
        """Minimal stand-in for ``requests.Response`` (post_with_policy
        contract: status_code, headers, text, json())."""

        def __init__(self, payload: Any, *, valid_json: bool = True) -> None:
            self.payload = payload
            self.valid_json = valid_json
            self.text = "body"
            self.status_code = 200
            self.headers: dict[str, str] = {}

        def json(self) -> Any:
            if not self.valid_json:
                raise ValueError("not JSON")
            return self.payload

    def test_sparql_results_are_returned_as_is(self) -> None:
        parsed = sparql_result([boundary_row(RELATION_URI)])
        session = self.Session(self.Response(parsed))
        self.assertEqual(
            run_qlever_query(session, self.config, "QUERY"), parsed  # type: ignore[arg-type]
        )
        self.assertEqual(session.calls[0]["data"], {"query": "QUERY"})

    def test_sparql_error_document_is_a_request_error(self) -> None:
        session = self.Session(
            self.Response({"status": "ERROR", "exception": "Syntax error"})
        )
        with self.assertRaises(RemoteRequestError):
            run_qlever_query(session, self.config, "QUERY")  # type: ignore[arg-type]

    def test_non_json_response_is_an_endpoint_error(self) -> None:
        session = self.Session(self.Response(None, valid_json=False))
        with self.assertRaises(RemoteEndpointError):
            run_qlever_query(session, self.config, "QUERY")  # type: ignore[arg-type]

    def test_response_without_bindings_is_an_endpoint_error(self) -> None:
        session = self.Session(self.Response({"head": {"vars": []}}))
        with self.assertRaises(RemoteEndpointError):
            run_qlever_query(session, self.config, "QUERY")  # type: ignore[arg-type]


class AssemblyTests(unittest.TestCase):
    def test_complete_polygon_is_exported(self) -> None:
        result = _qlever_assembly_result({"wkt": POLYGON_WKT, "complete": True})
        self.assertEqual(result.wkt, POLYGON_WKT)
        self.assertEqual(result.issues, ())

    def test_incomplete_geometry_stays_in_review(self) -> None:
        result = _qlever_assembly_result({"wkt": POLYGON_WKT, "complete": False})
        self.assertIsNone(result.wkt)
        self.assertIn("not flagged complete", result.issues[0])

    def test_missing_geometry_and_non_polygon_wkt_are_issues(self) -> None:
        self.assertIn("no geometry", _qlever_assembly_result({"complete": True}).issues[0])
        point = _qlever_assembly_result(
            {"wkt": "POINT(2 48)", "complete": True}
        )
        self.assertIsNone(point.wkt)
        self.assertIn("not polygonal", point.issues[0])

    def test_relation_short_circuits_on_qlever_geometry(self) -> None:
        relation = {
            "type": "relation",
            "id": 142240,
            "tags": {},
            "qlever_geometry": {"wkt": POLYGON_WKT, "complete": True},
        }
        result = assemble_relation_candidate(relation, {}, {})
        self.assertEqual(result.wkt, POLYGON_WKT)

    def test_way_candidate_uses_the_qlever_geometry(self) -> None:
        payload = {"elements": [{"type": "way", "id": 177945817, "tags": {}, "qlever_geometry": {"wkt": POLYGON_WKT, "complete": True}}]}
        result = assemble_way_candidate(payload, "way", 177945817)
        self.assertEqual(result.wkt, POLYGON_WKT)

    def test_convert_dispatch_matches_the_request_kind(self) -> None:
        place = convert_qlever_response(
            QleverRequest(kind="place_seed", query="Q", bbox=(48.0, 1.0, 49.0, 3.0)),
            sparql_result(
                [
                    {
                        "node": uri(NODE_URI),
                        "name": literal("Alpha"),
                        "place": literal("town"),
                        "wkt": literal("POINT(2.0 48.5)"),
                    }
                ]
            ),
        )
        self.assertEqual(len(place["elements"]), 1)
        boundary = convert_qlever_response(
            QleverRequest(kind="element", query="Q", element_type="way"),
            sparql_result([boundary_row(WAY_URI)]),
        )
        self.assertEqual(boundary["elements"][0]["type"], "way")


if __name__ == "__main__":
    unittest.main()
