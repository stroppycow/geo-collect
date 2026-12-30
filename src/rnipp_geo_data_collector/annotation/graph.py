"""COG event graph and connected-component views for annotation.

The graph is evidence for human review, not a proof of territorial filiation.
``qualified`` components use only edges accepted by the contour rules.  The
``all`` view additionally exposes ambiguous event edges so a reviewer can
inspect why a case is difficult.  COG events grouping communes with
department period changes remain same-type edges; the department movement is
exposed as metadata on the affected commune edge instead of creating a mixed
Commune/Department edge.
"""

from __future__ import annotations

import csv
from collections import defaultdict
from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import Any

from ..contours.entities import ENTITY_TYPES, EntityCatalog
from ..contours.history import EventEdge, build_event_model
from ..contours.model import stable_hash

GRAPH_NAMESPACE = "annotation-cog-event-graph-v1"
COMPONENT_NAMESPACE = "annotation-connected-component-v1"
DEFAULT_MAX_COMPONENT_NODES = 100
DEFAULT_MAX_COMPONENT_EDGES = 500


def _text(value: Any) -> str:
    return "" if value is None else str(value)


def _date(value: Any) -> str | None:
    if value is None or value == "":
        return None
    return str(value)[:10]


def _read_rows(
    working_directory: Path, registry_files: Mapping[str, str]
) -> list[dict[str, Any]]:
    rows: list[dict[str, Any]] = []
    cleaned = working_directory / "01_processing" / "cleaned"
    for registry_key, filename in registry_files.items():
        path = cleaned / filename
        if not path.is_file():
            continue
        with path.open(encoding="utf-8", newline="") as stream:
            for source in csv.DictReader(stream):
                uri = _text(source.get("uri"))
                if not uri:
                    continue
                row: dict[str, Any] = dict(source)
                row.update(
                    {
                        "registry_key": registry_key,
                        "entity_type": ENTITY_TYPES[registry_key],
                        "entity_uri": uri,
                        "entity_key": f"{registry_key}|{uri}",
                        "insee_code": _text(source.get("insee_code")),
                        "label": _text(source.get("label")) or uri,
                        "start_date": _date(source.get("start_date")),
                        "end_date": _date(source.get("end_date")),
                        "start_event_uri": source.get("start_event_uri"),
                        "end_event_uri": source.get("end_event_uri"),
                    }
                )
                rows.append(row)
    return rows


def _component_index(
    keys: Sequence[str], edges: Sequence[EventEdge]
) -> dict[str, Any]:
    """Build stable weak-component IDs without relying on igraph numbering."""

    parent = {key: key for key in keys}
    rank = {key: 0 for key in keys}

    def find(key: str) -> str:
        while parent[key] != key:
            parent[key] = parent[parent[key]]
            key = parent[key]
        return key

    def union(left: str, right: str) -> None:
        left_root, right_root = find(left), find(right)
        if left_root == right_root:
            return
        if rank[left_root] < rank[right_root]:
            left_root, right_root = right_root, left_root
        parent[right_root] = left_root
        if rank[left_root] == rank[right_root]:
            rank[left_root] += 1

    for edge in edges:
        union(edge.source_key, edge.target_key)

    groups: dict[str, list[str]] = defaultdict(list)
    for key in keys:
        groups[find(key)].append(key)

    components: dict[str, list[str]] = {}
    by_entity: dict[str, str] = {}
    for members in groups.values():
        ordered = tuple(sorted(members))
        component_id = stable_hash(
            {"namespace": COMPONENT_NAMESPACE, "members": ordered}
        )
        components[component_id] = list(ordered)
        for key in ordered:
            by_entity[key] = component_id
    return {"components": components, "by_entity": by_entity}


def _department_codes(row: Mapping[str, Any], rows_by_uri: Mapping[str, Any]) -> list[str]:
    codes: set[str] = set()
    for uri in filter(None, str(row.get("parent_uri") or "").split("|")):
        parent = rows_by_uri.get(uri)
        if parent and parent.get("entity_type") == "departements":
            code = _text(parent.get("insee_code"))
            if code:
                codes.add(code)
    return sorted(codes)


def _department_change(
    source: Mapping[str, Any],
    target: Mapping[str, Any],
    rows_by_uri: Mapping[str, Any],
) -> str | None:
    """Describe a department transfer carried by a same-type edge."""

    if source.get("entity_type") != "communes" or target.get("entity_type") != "communes":
        return None
    source_departments = _department_codes(source, rows_by_uri)
    target_departments = _department_codes(target, rows_by_uri)
    if not source_departments or not target_departments:
        return None
    if source_departments == target_departments:
        return None
    return ", ".join(source_departments) + " → " + ", ".join(target_departments)


def _edge_payload(
    edge: EventEdge,
    index: int,
    rows: Mapping[str, Any],
    rows_by_uri: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    source = rows.get(edge.source_key, {})
    target = rows.get(edge.target_key, {})
    department_change = (
        _department_change(source, target, rows_by_uri or {})
        if edge.qualified
        else None
    )
    return {
        "id": stable_hash(
            {
                "namespace": GRAPH_NAMESPACE,
                "index": index,
                "source": edge.source_key,
                "target": edge.target_key,
                "event_uri": edge.event_uri,
                "operation": edge.operation,
                "qualified": edge.qualified,
                "department_change": department_change,
            }
        ),
        "source": edge.source_key,
        "target": edge.target_key,
        "event_uri": edge.event_uri,
        "operation": edge.operation,
        "qualified": edge.qualified,
        "date": target.get("start_date"),
        "department_change": department_change,
    }


def load_annotation_graph(
    working_directory: str | Path,
    registry_files: Mapping[str, str],
) -> dict[str, Any]:
    """Load COG rows and build qualified/all weak-component indexes."""

    root = Path(working_directory).resolve()
    rows = _read_rows(root, registry_files)
    if not rows:
        empty_index = {"components": {}, "by_entity": {}}
        return {
            "nodes": {},
            "edges": [],
            "qualified": empty_index,
            "all": empty_index,
            "node_count": 0,
            "edge_count": 0,
        }

    catalog = EntityCatalog(rows=tuple(rows), metadata={})
    model = build_event_model(catalog)
    keys = sorted(model.rows)
    row_by_key = {key: model.rows[key] for key in keys}
    rows_by_uri = {row["entity_uri"]: row for row in model.rows.values()}
    nodes = {
        key: {
            "id": key,
            "entity_key": key,
            "entity_uri": row_by_key[key]["entity_uri"],
            "label": row_by_key[key].get("label") or row_by_key[key]["entity_uri"],
            "insee_code": row_by_key[key].get("insee_code") or "",
            "start_date": _date(row_by_key[key].get("start_date")),
            "end_date": _date(row_by_key[key].get("end_date")),
            "entity_type": row_by_key[key].get("entity_type") or "",
            "iso3": row_by_key[key].get("iso3166alpha3_code")
            or row_by_key[key].get("iso3166alpha2_code")
            or row_by_key[key].get("iso3")
            or "",
        }
        for key in keys
    }
    edges = [
        _edge_payload(edge, index, row_by_key, rows_by_uri)
        for index, edge in enumerate(model.edges)
    ]
    qualified_edges = [edge for edge in model.edges if edge.qualified]
    return {
        "nodes": nodes,
        "edges": edges,
        "qualified": _component_index(keys, qualified_edges),
        "all": _component_index(keys, model.edges),
        "node_count": len(keys),
        "edge_count": len(edges),
        "qualified_edge_count": len(qualified_edges),
    }


def _node_sort_key(node: Mapping[str, Any]) -> tuple[str, str, str, str]:
    return (
        _text(node.get("start_date")) or "9999-12-31",
        _text(node.get("entity_type")),
        _text(node.get("label")),
        _text(node.get("id")),
    )


def build_component_payload(
    graph: Mapping[str, Any],
    *,
    mode: str = "qualified",
    entity_key: str,
    review_items_by_entity: Mapping[str, Sequence[str]] | None = None,
    review_case_by_entity: Mapping[str, str] | None = None,
    max_nodes: int = DEFAULT_MAX_COMPONENT_NODES,
    max_edges: int = DEFAULT_MAX_COMPONENT_EDGES,
) -> dict[str, Any]:
    """Return a bounded graph payload for one entity's component.

    Geometries are deliberately absent: the frontend requests full GeoJSON for
    the current case and for graph nodes selected by the reviewer.
    """

    if mode not in {"qualified", "all"}:
        raise ValueError("mode doit être 'qualified' ou 'all'")
    if max_nodes < 1 or max_edges < 1:
        raise ValueError("les limites du graphe doivent être positives")
    index = graph.get(mode) or {"components": {}, "by_entity": {}}
    component_id = index.get("by_entity", {}).get(entity_key)
    if component_id is None:
        return {
            "component_id": None,
            "mode": mode,
            "entity_key": entity_key,
            "nodes": [],
            "edges": [],
            "total_nodes": 0,
            "total_edges": 0,
            "returned_nodes": 0,
            "returned_edges": 0,
            "truncated": False,
            "geometry_policy": "full geometries are loaded per selected entity",
        }

    nodes_by_id = graph.get("nodes", {})
    members = sorted(index["components"][component_id], key=lambda key: _node_sort_key(nodes_by_id.get(key, {"id": key})))
    member_set = set(members)
    if mode == "qualified":
        eligible_edges = [
            edge for edge in graph.get("edges", [])
            if edge["source"] in member_set
            and edge["target"] in member_set
            and edge.get("qualified") is True
        ]
    else:
        eligible_edges = [
            edge for edge in graph.get("edges", [])
            if edge["source"] in member_set and edge["target"] in member_set
        ]
    eligible_edges.sort(
        key=lambda edge: (
            _text(edge.get("date")) or "9999-12-31",
            _text(edge.get("source")),
            _text(edge.get("target")),
            _text(edge.get("event_uri")),
        )
    )

    # Keep a connected, deterministic subgraph when the full component is too
    # large.  A simple chronological slice can contain nodes but no edges (and
    # therefore hide the very context the reviewer needs).  In the ``all``
    # view, visit ambiguous edges first so a bounded response still exposes
    # the non-probative context; the frontend marks those edges explicitly.
    ordered_edges = sorted(
        eligible_edges,
        key=lambda edge: (
            mode == "all" and edge.get("qualified") is True,
            _text(edge.get("date")) or "9999-12-31",
            _text(edge.get("source")),
            _text(edge.get("target")),
            _text(edge.get("event_uri")),
        ),
    )
    adjacency: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for edge in ordered_edges:
        adjacency[edge["source"]].append(edge)
        adjacency[edge["target"]].append(edge)

    start = entity_key if entity_key in member_set else members[0]
    selected_set = {start}
    selected_members = [start]
    queue = [start]
    cursor = 0
    while cursor < len(queue) and len(selected_set) < max_nodes:
        key = queue[cursor]
        cursor += 1
        for edge in adjacency.get(key, []):
            other = edge["target"] if edge["source"] == key else edge["source"]
            if other not in member_set or other in selected_set:
                continue
            selected_set.add(other)
            selected_members.append(other)
            queue.append(other)
            if len(selected_set) >= max_nodes:
                break

    # Fill unused slots deterministically for small or disconnected inputs.
    for key in members:
        if len(selected_set) >= max_nodes:
            break
        if key not in selected_set:
            selected_set.add(key)
            selected_members.append(key)
    selected_members.sort(
        key=lambda key: _node_sort_key(nodes_by_id.get(key, {"id": key}))
    )
    selected_edges = [
        edge
        for edge in ordered_edges
        if edge["source"] in selected_set and edge["target"] in selected_set
    ][:max_edges]
    truncated = (
        len(members) > max_nodes
        or len(eligible_edges) > max_edges
        or len(selected_members) < len(members)
        or len(selected_edges) < len(eligible_edges)
    )
    review_items_by_entity = review_items_by_entity or {}
    review_case_by_entity = review_case_by_entity or {}
    nodes = []
    for key in selected_members:
        node = dict(nodes_by_id.get(key, {"id": key, "entity_key": key, "label": key}))
        node["review_item_ids"] = sorted(review_items_by_entity.get(key, []))
        node["case_id"] = review_case_by_entity.get(key)
        nodes.append(node)

    qualified_count = sum(edge.get("qualified") is True for edge in eligible_edges)
    return {
        "component_id": component_id,
        "mode": mode,
        "entity_key": entity_key,
        "nodes": nodes,
        "edges": selected_edges,
        "total_nodes": len(members),
        "total_edges": len(eligible_edges),
        "returned_nodes": len(nodes),
        "returned_edges": len(selected_edges),
        "qualified_edge_count": qualified_count,
        "ambiguous_edge_count": len(eligible_edges) - qualified_count,
        "truncated": truncated,
        "geometry_policy": "full geometries are loaded per selected entity",
    }
