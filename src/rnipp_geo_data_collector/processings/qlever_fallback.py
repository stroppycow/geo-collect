"""QLever fallback source for the OSM acquisition steps.

When the Overpass endpoint is unavailable (endpoint-level failure only —
see :mod:`rnipp_geo_data_collector.processings.frugal_http`), the step 08 /
09 OSM acquisitions can switch to the public QLever SPARQL endpoint serving
the osm2rdf OSM planet (``https://qlever.dev/api/osm-planet`` behind the
``https://osm.qlever.dev/osm-planet`` UI).

QLever does not speak the Overpass protocol: it returns SPARQL JSON results
and — the essential difference — *pre-assembled* geometries (WKT) instead of
relation members / member ways / node coordinates.  This module therefore
provides, per acquisition request kind, a SPARQL query equivalent to the
Overpass one and a converter turning the SPARQL JSON results into the
Overpass-style payload the rest of the pipeline consumes (``elements`` with
``type``/``id``/``tags``/``lon``/``lat``).  Relation and way elements carry
their geometry under the ``qlever_geometry`` key (``wkt`` + ``complete``
flag) because no members are available to assemble client-side.

Known fidelity gaps versus Overpass (documented, accepted for a fallback):

- the planet dump is weekly (up to ~2 weeks of staleness);
- only the tags the acquisition logic reads are fetched (``name``,
  ``boundary``, ``admin_level``, ``type``, ``place``, ``ref:INSEE``) instead
  of the full tag set;
- a relation whose geometry osm2rdf does not flag complete (or which has no
  geometry at all) becomes an *incomplete* candidate instead of being
  silently exported.
"""

from __future__ import annotations

import logging
import re
from dataclasses import dataclass
from typing import Any

import requests

from ..acquisition.suppliers.qlever.config import QleverSupplierConfig
from .frugal_http import RemoteEndpointError, RemoteRequestError, post_with_policy
from .osm_geometry_merge import _name_query_variants

logger = logging.getLogger(__name__)

_OSM_KEY_PREFIX = "https://www.openstreetmap.org/wiki/Key:"
_OSM_NODE_CLASS = "https://www.openstreetmap.org/node"
_OSM_WAY_CLASS = "https://www.openstreetmap.org/way"
_OSM_RELATION_CLASS = "https://www.openstreetmap.org/relation"
_OSM_ELEMENT_URI_RE = re.compile(
    r"https://www\.openstreetmap\.org/(node|way|relation)/(\d+)$"
)
_POINT_RE = re.compile(
    r"^\s*POINT\s*\(\s*"
    r"(-?\d+(?:\.\d+)?(?:[eE][+-]?\d+)?)\s+"
    r"(-?\d+(?:\.\d+)?(?:[eE][+-]?\d+)?)\s*\)\s*$",
    re.IGNORECASE,
)

_SPARQL_PREFIXES = """\
PREFIX osmkey: <https://www.openstreetmap.org/wiki/Key:>
PREFIX geo: <http://www.opengis.net/ont/geosparql#>
PREFIX osm2rdf: <https://osm2rdf.cs.uni-freiburg.de/rdf#>"""

# Tag columns every boundary/element query selects; the converter maps them
# to Overpass tag names (``insee`` -> ``ref:INSEE``).
_TAG_COLUMNS: tuple[tuple[str, str], ...] = (
    ("name", "name"),
    ("boundary", "boundary"),
    ("admin_level", "admin_level"),
    ("type", "type"),
    ("place", "place"),
    ("insee", "ref:INSEE"),
)

_TAG_OPTIONALS = "\n".join(
    f"  OPTIONAL {{ ?elem osmkey:{key} ?{column} }}" for column, key in _TAG_COLUMNS
)
# ``admin_level`` and ``hasCompleteGeometry`` are not plain Key: tags: they
# are selected through their own predicates.
_EXTRA_OPTIONALS = """\
  OPTIONAL { ?elem osm2rdf:hasCompleteGeometry ?complete }
  OPTIONAL { ?elem geo:hasGeometry/geo:asWKT ?wkt }"""

_ELEMENT_QUERY_TAIL = f"""SELECT ?elem ?name ?boundary ?admin_level ?type ?place ?insee ?complete ?wkt WHERE {{
{{ANCHOR}}
{_TAG_OPTIONALS}
{_EXTRA_OPTIONALS}
}}"""


@dataclass(frozen=True)
class QleverRequest:
    """One fallback request: the SPARQL query plus the identity details the
    cache needs beyond the query text.

    ``kind`` mirrors the Overpass request kind (``ref:insee``, ``name``,
    ``element``, ``place_seed``, ``place_seed_supplement``).  ``element_type`` is the curated element
    type (``way``/``relation``) for ``kind == "element"``; ``bbox`` is the
    ``(south, west, north, east)`` envelope for the place-seed kinds
    (the SPARQL query is bbox-free, the filter is applied client-side on the
    POINT WKT).
    """

    kind: str
    query: str
    element_type: str | None = None
    bbox: tuple[float, float, float, float] | None = None


def qlever_canonical_request(request: QleverRequest) -> dict[str, Any]:
    """Canonical request document of the cache identity (query + bbox)."""
    canonical: dict[str, Any] = {"kind": request.kind, "query": request.query}
    if request.bbox is not None:
        canonical["bbox"] = list(request.bbox)
    return canonical


def _sparql_string_literal(value: str) -> str:
    """Escape a string as a SPARQL quoted literal (ECHAR production)."""
    escaped = (
        value.replace("\\", "\\\\")
        .replace('"', '\\"')
        .replace("\n", "\\n")
        .replace("\r", "\\r")
        .replace("\t", "\\t")
    )
    return f'"{escaped}"'


def _sparql_values_list(values: set[str] | list[str]) -> str:
    return " ".join(_sparql_string_literal(value) for value in sorted(values))


def _build_element_query(anchor: str) -> str:
    return (
        f"{_SPARQL_PREFIXES}\n"
        + _ELEMENT_QUERY_TAIL.replace("{ANCHOR}", anchor)
    )


def build_qlever_ref_insee_query(codes: list[str]) -> str:
    """SPARQL equivalent of :func:`build_overpass_query`: the elements
    carrying ``ref:INSEE`` exactly equal to one of the given codes."""
    anchor = (
        f"VALUES ?insee {{ {_sparql_values_list(set(codes))} }}\n"
        "  ?elem osmkey:ref:INSEE ?insee ."
    )
    return _build_element_query(anchor)


def build_qlever_name_query(names: list[str]) -> str:
    """SPARQL equivalent of :func:`build_overpass_name_query`: the
    administrative boundary relations whose ``name`` tag exactly matches one
    of the label spellings (the variants are enumerated client-side, as for
    Overpass)."""
    variants = set().union(*(_name_query_variants(name) for name in names))
    anchor = (
        f"VALUES ?name {{ {_sparql_values_list(variants)} }}\n"
        '  ?elem osmkey:name ?name ;\n'
        '       osmkey:boundary "administrative" .'
    )
    return _build_element_query(anchor)


def build_qlever_element_query(element_type: str, element_id: int) -> str:
    """SPARQL equivalent of :func:`build_overpass_element_query`: a single
    curated element fetched by id.  The ``rdf:type`` triple doubles as the
    existence check (a missing element yields no row at all)."""
    class_uri = (
        _OSM_RELATION_CLASS if element_type == "relation" else _OSM_WAY_CLASS
    )
    anchor = (
        f"VALUES ?elem {{ <https://www.openstreetmap.org/{element_type}/{element_id}> }}\n"
        f"  ?elem a <{class_uri}> ."
    )
    return _build_element_query(anchor)


def build_qlever_place_query(names: list[str]) -> str:
    """SPARQL equivalent of the French-commune place-seed query: the
    ``place=city|town|village|hamlet|quarter`` nodes whose ``name`` matches
    one of the label spellings.  The target-commune bbox is applied
    client-side on the returned POINT WKT (see :func:`convert_place_response`).

    The node geometry is selected through its own predicate (``?wkt`` must be
    bound in the WHERE clause, or every row comes back without coordinates
    and the converter drops the whole response)."""
    variants = set().union(*(_name_query_variants(name) for name in names))
    return (
        f"{_SPARQL_PREFIXES}\n"
        "SELECT ?node ?name ?place ?insee ?wkt WHERE {\n"
        f"  VALUES ?name {{ {_sparql_values_list(variants)} }}\n"
        "  ?node osmkey:name ?name ;\n"
        "        osmkey:place ?place ;\n"
        f"        a <{_OSM_NODE_CLASS}> .\n"
        "  OPTIONAL { ?node osmkey:ref:INSEE ?insee }\n"
        "  OPTIONAL { ?node geo:hasGeometry/geo:asWKT ?wkt }\n"
        '  FILTER(?place IN ("city", "town", "village", "hamlet", "quarter"))\n'
        "}"
    )


def build_qlever_place_supplement_query(
    variants: set[str], place_types: tuple[str, ...], target_code: str | None
) -> str:
    """SPARQL equivalent of the supplementary place-seed query: the ``place``
    nodes matching one of the spellings, plus the ``admin_centre`` members of
    the administrative relation carrying the target INSEE code (rows with a
    bound ``?rel``)."""
    places = ", ".join(_sparql_string_literal(value) for value in place_types)
    named = (
        "  {\n"
        f"    VALUES ?name {{ {_sparql_values_list(variants)} }}\n"
        "    ?node osmkey:name ?name ;\n"
        "          osmkey:place ?place .\n"
        f"    FILTER(?place IN ({places}))\n"
        "  }\n"
    )
    centre = ""
    if target_code:
        centre = (
            "  UNION {\n"
            f"    ?rel osmkey:ref:INSEE {_sparql_string_literal(target_code)} ;\n"
            '         osmkey:boundary "administrative" ;\n'
            "         osmrel:member ?member .\n"
            "    ?member osmrel:member_id ?node ;\n"
            '            osmrel:member_role "admin_centre" .\n'
            "    OPTIONAL { ?node osmkey:name ?name }\n"
            "    OPTIONAL { ?node osmkey:place ?place }\n"
            "  }\n"
        )
    return (
        f"{_SPARQL_PREFIXES}\n"
        "PREFIX osmrel: <https://www.openstreetmap.org/relation/>\n"
        "SELECT ?rel ?node ?name ?place ?insee ?wkt WHERE {\n"
        f"{named}{centre}"
        f"  ?node a <{_OSM_NODE_CLASS}> .\n"
        "  OPTIONAL { ?node osmkey:ref:INSEE ?insee }\n"
        "  OPTIONAL { ?node geo:hasGeometry/geo:asWKT ?wkt }\n"
        "}"
    )


def run_qlever_query(
    session: requests.Session,
    config: QleverSupplierConfig,
    query: str,
) -> dict:
    """POST one SPARQL query to QLever and return the parsed SPARQL JSON
    results, under the same frugal policy as Overpass.

    Raises :class:`RemoteEndpointError` when the endpoint is unhealthy and
    :class:`RemoteRequestError` when QLever rejects the query itself.
    """
    response = post_with_policy(
        session=session,
        url=config.endpoint_url,
        data={"query": query},
        headers={
            "User-Agent": config.user_agent,
            "Accept": "application/sparql-results+json",
        },
        timeout=(config.connect_timeout, config.read_timeout),
        source_name="QLever",
        min_request_interval_seconds=config.min_request_interval_seconds,
        rate_limit_wait_seconds=config.rate_limit_wait_seconds,
        server_error_max_retries=config.max_retries,
        backoff_factor=config.backoff_factor,
    )
    try:
        parsed = response.json()
    except ValueError as error:
        raise RemoteEndpointError(
            f"QLever returned a non-JSON response: {response.text[:200]}"
        ) from error
    if isinstance(parsed, dict) and parsed.get("status") == "ERROR":
        # A well-formed SPARQL error document (invalid query, server-side
        # query rejection): the request is at fault, not the endpoint.
        raise RemoteRequestError(
            f"QLever reported an error: {str(parsed.get('exception'))[:200]}"
        )
    results = parsed.get("results") if isinstance(parsed, dict) else None
    bindings = results.get("bindings") if isinstance(results, dict) else None
    if not isinstance(bindings, list):
        raise RemoteEndpointError(
            f"QLever returned an unexpected response: {response.text[:200]}"
        )
    return parsed


def _bindings(parsed: dict) -> list[dict[str, Any]]:
    results = parsed.get("results")
    bindings = results.get("bindings") if isinstance(results, dict) else None
    return [row for row in bindings or [] if isinstance(row, dict)]


def _binding_text(row: dict[str, Any], variable: str) -> str | None:
    """Text of a SPARQL binding (literals of every datatype included:
    ``admin_level`` comes back as ``xsd:int`` and is stringified to match
    the Overpass tag shape)."""
    binding = row.get(variable)
    if not isinstance(binding, dict):
        return None
    value = binding.get("value")
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, (str, int, float)):
        return str(value)
    return None


def _binding_uri(row: dict[str, Any], variable: str) -> str | None:
    binding = row.get(variable)
    if isinstance(binding, dict) and binding.get("type") == "uri":
        value = binding.get("value")
        if isinstance(value, str):
            return value
    return None


def _uri_to_osm_ref(uri: str | None) -> tuple[str, int] | None:
    if uri is None:
        return None
    match = _OSM_ELEMENT_URI_RE.fullmatch(uri)
    if match is None:
        return None
    return match.group(1), int(match.group(2))


def _is_complete(row: dict[str, Any], element_type: str) -> bool:
    """Completeness of a QLever geometry.

    osm2rdf asserts ``osm2rdf:hasCompleteGeometry`` for relations (true when
    every member contributed to the assembled geometry); a relation without
    the flag — or flagged false — is treated as incomplete so the candidate
    stays in review instead of exporting a possibly partial contour.  A
    way/node geometry is made of the element's own nodes and is complete by
    construction (the flag is absent for them).
    """
    complete = row.get("complete")
    if isinstance(complete, dict) and complete.get("type") == "literal":
        value = complete.get("value")
        if isinstance(value, bool):
            return value
        return str(value).lower() == "true"
    return element_type != "relation"


def convert_boundary_response(parsed: dict, *, element_type: str = "relation") -> dict:
    """Convert the SPARQL JSON results of a ref:INSEE / name / curated
    element query into an Overpass-style payload.

    Only elements of ``element_type`` are kept (the Overpass queries select
    relations, or the curated element type; a node carrying the same tags
    must not leak into the candidates).  Each element carries its
    pre-assembled geometry under ``qlever_geometry``; the members/ways/nodes
    of the Overpass shape are not available from QLever.
    """
    elements: dict[int, dict[str, Any]] = {}
    # An explicit hasCompleteGeometry flag always wins; without one, the
    # element-type default applies (see _is_complete).
    completeness: dict[int, bool | None] = {}
    for row in _bindings(parsed):
        ref = _uri_to_osm_ref(_binding_uri(row, "elem"))
        if ref is None or ref[0] != element_type:
            continue
        element_id = ref[1]
        element = elements.get(element_id)
        if element is None:
            element = {
                "type": element_type,
                "id": element_id,
                "tags": {},
                "qlever_geometry": {"wkt": None, "complete": False},
            }
            elements[element_id] = element
        tags = element["tags"]
        for column, tag_name in _TAG_COLUMNS:
            text = _binding_text(row, column)
            if text is not None:
                tags[tag_name] = text
        geometry = element["qlever_geometry"]
        wkt = _binding_text(row, "wkt")
        if wkt is not None and geometry["wkt"] is None:
            geometry["wkt"] = wkt
        if "complete" in row:
            completeness[element_id] = _is_complete(row, element_type)
        else:
            completeness.setdefault(element_id, None)
    for element_id, element in elements.items():
        explicit = completeness.get(element_id)
        element["qlever_geometry"]["complete"] = (
            explicit if explicit is not None else element_type != "relation"
        )
    return {"elements": [elements[key] for key in sorted(elements)]}


def _parse_point(wkt: str | None) -> tuple[float, float] | None:
    """``(lon, lat)`` of a ``POINT(lon lat)`` WKT literal, None otherwise."""
    if not wkt:
        return None
    match = _POINT_RE.fullmatch(wkt)
    if match is None:
        return None
    return float(match.group(1)), float(match.group(2))


def _point_in_bbox(
    point: tuple[float, float], bbox: tuple[float, float, float, float]
) -> bool:
    """Whether a ``(longitude, latitude)`` point falls in a
    ``(south, west, north, east)`` envelope (client-side bbox filter)."""
    longitude, latitude = point
    south, west, north, east = bbox
    return south <= latitude <= north and west <= longitude <= east


def convert_place_response(
    parsed: dict,
    *,
    bbox: tuple[float, float, float, float] | None = None,
) -> dict:
    """Convert the SPARQL JSON results of a place-seed query into an
    Overpass-style payload of ``place`` nodes (``lon``/``lat`` + tags), so
    the Voronoi seed acquisition consumes it exactly like an Overpass
    response.  The optional ``(south, west, north, east)`` bbox replicates
    the bbox clause of the Overpass query (client-side filter on the point).
    """
    elements: list[dict[str, Any]] = []
    for row in _bindings(parsed):
        ref = _uri_to_osm_ref(_binding_uri(row, "node"))
        if ref is None or ref[0] != "node":
            continue
        node_id = ref[1]
        point = _parse_point(_binding_text(row, "wkt"))
        if point is None:
            continue
        if bbox is not None and not _point_in_bbox(point, bbox):
            continue
        longitude, latitude = point
        tags: dict[str, str] = {}
        name = _binding_text(row, "name")
        place = _binding_text(row, "place")
        insee = _binding_text(row, "insee")
        if name is not None:
            tags["name"] = name
        if place is not None:
            tags["place"] = place
        if insee is not None:
            tags["ref:INSEE"] = insee
        elements.append(
            {
                "type": "node",
                "id": node_id,
                "lon": longitude,
                "lat": latitude,
                "tags": tags,
            }
        )
    return {"elements": elements}


def convert_place_supplement_response(
    parsed: dict,
    *,
    bbox: tuple[float, float, float, float] | None = None,
) -> dict:
    """Convert a supplementary place-seed response: the nodes of
    :func:`convert_place_response`, plus one relation element per boundary
    whose only listed members are its ``admin_centre`` nodes (the shape the
    Overpass query returns)."""
    payload = convert_place_response(parsed, bbox=bbox)
    centres: dict[int, set[int]] = {}
    for row in _bindings(parsed):
        relation = _uri_to_osm_ref(_binding_uri(row, "rel"))
        node = _uri_to_osm_ref(_binding_uri(row, "node"))
        if relation is None or node is None or node[0] != "node":
            continue
        centres.setdefault(relation[1], set()).add(node[1])
    for relation_id, node_ids in sorted(centres.items()):
        payload["elements"].append(
            {
                "type": "relation",
                "id": relation_id,
                "members": [
                    {"type": "node", "ref": node_id, "role": "admin_centre"}
                    for node_id in sorted(node_ids)
                ],
            }
        )
    return payload


def convert_qlever_response(request: QleverRequest, parsed: dict) -> dict:
    """Convert a raw QLever response into the Overpass-style payload of the
    request kind."""
    if request.kind == "place_seed":
        return convert_place_response(parsed, bbox=request.bbox)
    if request.kind == "place_seed_supplement":
        return convert_place_supplement_response(parsed, bbox=request.bbox)
    return convert_boundary_response(
        parsed, element_type=request.element_type or "relation"
    )