"""Stable navigation categories for the contour annotation queue.

The COG registry gives the broad entity type, while ``location_typology``
(produced by step 04) gives the geographic subdivision of communes.  The
classifier deliberately keeps historical French communes in their geographic
category and exposes ``historical`` separately.  Historical Maghreb communes
and historical COM rows have more specific navigation categories.
"""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any

CATEGORY_DEFINITIONS: tuple[tuple[str, str], ...] = (
    ("communes_metro", "Communes — France métropolitaine"),
    ("communes_dom", "Communes — DOM"),
    ("communes_com", "Communes — COM"),
    ("anciennes_communes_maghreb", "Anciennes communes (Maroc, Tunisie, Algérie)"),
    ("anciennes_colonies", "Anciennes colonies / COM historiques"),
    ("arrondissements_municipaux", "Arrondissements municipaux"),
    ("departements", "Départements"),
    ("collectivites_outremer", "Collectivités d’outremer"),
    ("districts", "Districts"),
    ("territoires_etrangers", "Territoires étrangers"),
    ("pays", "Pays"),
    ("circonscriptions", "Circonscriptions"),
    ("autres", "Autres / à qualifier"),
)
CATEGORY_LABELS: dict[str, str] = dict(CATEGORY_DEFINITIONS)
CATEGORY_IDS: frozenset[str] = frozenset(CATEGORY_LABELS)

DOM_LOCATION_TYPOLOGIES = frozenset(
    {"guadeloupe", "martinique", "guyane", "reunion"}
)
COM_LOCATION_TYPOLOGIES = frozenset(
    {
        "mayotte",
        "polynesie_française",
        "nouvelle_caledonie",
        "saint_barthelemy",
        "saint_pierre_et_miquelon",
        "saint_martin",
    }
)
MAGHREB_LOCATION_TYPOLOGIES = frozenset({"maroc", "tunisie", "algerie"})

REGISTRY_CATEGORIES = {
    "insee_arrondissements_municipaux": "arrondissements_municipaux",
    "insee_departements": "departements",
    "insee_collectivites_outremer": "collectivites_outremer",
    "insee_districts": "districts",
    "insee_circonscriptions": "circonscriptions",
    "insee_pays": "pays",
    "insee_territoire": "territoires_etrangers",
}
FRIENDLY_REGISTRY_TYPES = {
    "arrondissements_municipaux": "insee_arrondissements_municipaux",
    "departements": "insee_departements",
    "collectivites_outremer": "insee_collectivites_outremer",
    "districts": "insee_districts",
    "circonscriptions": "insee_circonscriptions",
    "communes": "insee_communes",
    "pays": "insee_pays",
    "territoires": "insee_territoire",
}


def _text(value: Any) -> str:
    return "" if value is None else str(value)


def _registry_key(entity: Mapping[str, Any]) -> str:
    entity_key = _text(entity.get("entity_key"))
    if "|" in entity_key:
        return entity_key.split("|", 1)[0]
    raw_type = _text(entity.get("entity_type"))
    if raw_type in REGISTRY_CATEGORIES or raw_type == "insee_communes":
        return raw_type
    return FRIENDLY_REGISTRY_TYPES.get(raw_type, raw_type)


def _fallback_commune_category(insee_code: str) -> str:
    """Conservative fallback for old snapshots without step-04 typology."""

    if insee_code.startswith(("971", "972", "973", "974", "985")):
        return "communes_dom"
    if insee_code.startswith(("975", "976", "977", "978", "987", "988")):
        return "communes_com"
    if insee_code and insee_code.isdigit():
        return "communes_metro"
    return "autres"


def classify_entity(
    entity: Mapping[str, Any], candidate: Mapping[str, Any] | None = None
) -> dict[str, Any]:
    """Return category, label and historical flag for one COG entity.

    ``candidate`` is accepted for callers that already have it available, but
    classification intentionally does not depend on a candidate source: the
    COG row and its location typology are the stable navigation keys.
    """

    del candidate
    registry_key = _registry_key(entity)
    location = _text(entity.get("location_typology"))
    insee_code = _text(entity.get("insee_code"))
    end_date = _text(entity.get("end_date"))
    historical = bool(end_date)

    if registry_key == "insee_communes":
        if location in MAGHREB_LOCATION_TYPOLOGIES:
            category = "anciennes_communes_maghreb"
        elif location in DOM_LOCATION_TYPOLOGIES or (
            location == "mayotte"
            and (insee_code.startswith("985") or (end_date and end_date < "2011-03-31"))
        ):
            category = "communes_dom"
        elif location in COM_LOCATION_TYPOLOGIES:
            category = "communes_com"
        elif location == "france_metropolitaine":
            category = "communes_metro"
        else:
            category = _fallback_commune_category(insee_code)
    elif registry_key == "insee_collectivites_outremer":
        category = "anciennes_colonies" if historical else "collectivites_outremer"
    else:
        category = REGISTRY_CATEGORIES.get(registry_key, "autres")

    return {
        "category": category,
        "category_label": CATEGORY_LABELS[category],
        "historical": historical,
        "location_typology": location or None,
    }


def ensure_item_category(item: dict[str, Any]) -> None:
    """Backfill navigation fields on small/legacy in-memory datasets."""

    if item.get("category") in CATEGORY_IDS:
        return
    entity = dict(item.get("entity") or {})
    entity.setdefault("entity_key", item.get("entity_key") or "")
    classification = classify_entity(entity, item.get("candidate"))
    item.update(classification)
    entity.update(
        {
            "category": classification["category"],
            "category_label": classification["category_label"],
            "historical": classification["historical"],
            "location_typology": classification["location_typology"],
        }
    )
    item["entity"] = entity


def enrich_graph_categories(
    graph: Mapping[str, Any], metadata: Mapping[str, Mapping[str, Any]]
) -> None:
    """Add the same navigation fields to graph nodes without loading geometry."""

    nodes = graph.get("nodes", {})
    if not isinstance(nodes, dict):
        return
    for key, node in nodes.items():
        if not isinstance(node, dict):
            continue
        entity = dict(node)
        entity.update(metadata.get(key, {}))
        entity["entity_key"] = key
        node.update(classify_entity(entity))
