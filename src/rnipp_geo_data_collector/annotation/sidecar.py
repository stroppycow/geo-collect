"""Sidecar handling for the local contour annotation application.

The annotation UI writes the same versioned decision contract as the contour
pipeline.  In particular, a decision is meaningful only when the entity, COG
row, candidate and rules version all still match.  This module deliberately
works on the raw JSON payload as well as on the domain helpers: updating one
decision must not erase decisions belonging to another rules version.
"""

from __future__ import annotations

import json
from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import Any

from ..contours.model import (
    DEFAULT_RULES_VERSION,
    REVIEW_SCHEMA_VERSION,
    normalise_decision,
    stable_hash,
    utc_now_iso,
    write_json_atomic,
)

BINDING_FIELDS = (
    "entity_uri",
    "cog_row_hash",
    "candidate_id",
    "candidate_hash",
    "rules_version",
)


def empty_payload(rules_version: str = DEFAULT_RULES_VERSION) -> dict[str, Any]:
    return {
        "schema_version": REVIEW_SCHEMA_VERSION,
        "rules_version": rules_version,
        "decisions": [],
    }


def binding(record: Mapping[str, Any]) -> tuple[Any, ...]:
    """Return the complete identity used to reuse a human decision."""

    return tuple(record.get(field) for field in BINDING_FIELDS)


def item_binding(item: Mapping[str, Any], rules_version: str) -> tuple[Any, ...]:
    return (
        item.get("entity_uri"),
        item.get("cog_row_hash"),
        item.get("candidate_id"),
        item.get("candidate_hash"),
        rules_version,
    )


def read_payload(
    path: str | Path,
    *,
    rules_version: str = DEFAULT_RULES_VERSION,
) -> dict[str, Any]:
    """Read a sidecar without silently discarding legacy or unknown data."""

    review_path = Path(path)
    if not review_path.exists():
        return empty_payload(rules_version)
    try:
        payload = json.loads(review_path.read_text(encoding="utf-8"))
    except json.JSONDecodeError as error:
        raise ValueError(f"Sidecar JSON invalide : {review_path}") from error
    if not isinstance(payload, dict):
        raise TypeError(f"Le sidecar doit contenir un objet JSON : {review_path}")
    if not payload:
        return empty_payload(rules_version)
    if "decisions" not in payload:
        if "entites" in payload:
            raise ValueError(
                f"Sidecar IHM legacy détecté : {review_path}. "
                "Le pipeline de contours attend le format 'decisions' avec les hashes. "
                "Choisis un sidecar nouveau ou fais une migration explicite."
            )
        raise ValueError(f"Sidecar sans liste 'decisions' : {review_path}")
    if not isinstance(payload["decisions"], list):
        raise TypeError(f"Le champ 'decisions' doit être une liste : {review_path}")
    return payload


def write_payload(path: str | Path, payload: Mapping[str, Any]) -> None:
    """Write the sidecar atomically using the project's existing primitive."""

    write_json_atomic(Path(path), payload)


def _record_sort_key(record: Mapping[str, Any]) -> tuple[str, ...]:
    return (
        str(record.get("entity_uri") or ""),
        str(record.get("candidate_id") or ""),
        str(record.get("decided_at") or ""),
        str(record.get("decision") or ""),
    )


def apply_decision(
    payload: Mapping[str, Any],
    item: Mapping[str, Any],
    *,
    decision: str | None,
    note: str = "",
    reviewer: str = "annotation-cli",
    rules_version: str = DEFAULT_RULES_VERSION,
) -> dict[str, Any]:
    """Return a new payload with one exact decision added, replaced or cleared.

    ``decision=None`` means erase.  Other rules versions and unrelated records
    are preserved.  A candidate-less historical proposal cannot be turned into
    a pipeline decision because it has no candidate hash to bind.
    """

    result = dict(payload)
    result.setdefault("decisions", [])
    if not isinstance(result["decisions"], list):
        raise TypeError("Le champ 'decisions' doit être une liste")
    clear = decision is None or (isinstance(decision, str) and decision.strip().lower() in {"", "null"})
    normalised: str | None = None
    if not clear:
        normalised = normalise_decision({"decision": decision})
        if normalised is None:
            raise ValueError(f"Décision inconnue : {decision!r}")

    if not clear and (item.get("stale_binding") or item.get("conflicting_hashes")):
        raise ValueError(
            "Cette décision ne peut pas être écrite : la liaison entity/COG/candidat "
            "est obsolète ou en conflit. Effacez l’ancienne décision seulement si "
            "sa liaison complète est encore connue."
        )

    required = ("entity_uri", "cog_row_hash", "candidate_id", "candidate_hash")
    missing = [field for field in required if not item.get(field)]
    if missing:
        raise ValueError(
            "Cette proposition n'a pas de candidat arbitrable par le pipeline "
            f"(champs manquants : {', '.join(missing)})."
        )

    wanted = item_binding(item, rules_version)
    records = [dict(record) for record in result["decisions"]]
    records = [record for record in records if binding(record) != wanted]
    if not clear:
        if normalised is None:  # pragma: no cover - guarded above
            raise ValueError("Décision invalide")
        records.append(
            {
                "entity_uri": item["entity_uri"],
                "cog_row_hash": item["cog_row_hash"],
                "candidate_id": item["candidate_id"],
                "candidate_hash": item["candidate_hash"],
                "rules_version": rules_version,
                "decision": normalised,
                "note": str(note or ""),
                "reviewer": str(reviewer or "annotation-cli"),
                "decided_at": utc_now_iso(),
            }
        )
    records.sort(key=_record_sort_key)
    result["schema_version"] = REVIEW_SCHEMA_VERSION
    result["rules_version"] = rules_version
    result["decisions"] = records
    return result


def update_sidecar(
    path: str | Path,
    item: Mapping[str, Any],
    *,
    decision: str | None,
    note: str = "",
    reviewer: str = "annotation-cli",
    rules_version: str = DEFAULT_RULES_VERSION,
) -> dict[str, Any]:
    """Read, update and atomically write one sidecar under the caller's lock."""

    payload = read_payload(path, rules_version=rules_version)
    updated = apply_decision(
        payload,
        item,
        decision=decision,
        note=note,
        reviewer=reviewer,
        rules_version=rules_version,
    )
    write_payload(path, updated)
    return updated


def apply_decisions(
    payload: Mapping[str, Any],
    updates: Sequence[tuple[Mapping[str, Any], str | None, str]],
    *,
    reviewer: str = "annotation-cli",
    rules_version: str = DEFAULT_RULES_VERSION,
) -> dict[str, Any]:
    """Apply several exact decisions to one payload without intermediate writes.

    Each update reuses :func:`apply_decision`, so every record keeps its full
    ``(entity_uri, cog_row_hash, candidate_id, candidate_hash, rules_version)``
    binding.  A failing update raises before the caller writes anything.
    """

    result = dict(payload)
    for item, decision, note in updates:
        result = apply_decision(
            result,
            item,
            decision=decision,
            note=note,
            reviewer=reviewer,
            rules_version=rules_version,
        )
    return result


def update_sidecar_decisions(
    path: str | Path,
    updates: Sequence[tuple[Mapping[str, Any], str | None, str]],
    *,
    reviewer: str = "annotation-cli",
    rules_version: str = DEFAULT_RULES_VERSION,
) -> dict[str, Any]:
    """Read, apply several decisions and atomically write one sidecar."""

    payload = read_payload(path, rules_version=rules_version)
    updated = apply_decisions(
        payload,
        updates,
        reviewer=reviewer,
        rules_version=rules_version,
    )
    write_payload(path, updated)
    return updated


def merge_decisions(
    items: list[dict[str, Any]],
    payload: Mapping[str, Any],
    *,
    rules_version: str = DEFAULT_RULES_VERSION,
) -> list[dict[str, Any]]:
    """Merge current sidecar decisions into annotation items.

    Only a record whose complete binding matches is displayed as applied.
    If duplicate records exist, the most recently dated one is shown; the
    pipeline remains responsible for detecting conflicting decisions.
    """

    current: dict[tuple[Any, ...], dict[str, Any]] = {}
    for record in payload.get("decisions", []):
        if not isinstance(record, Mapping) or record.get("rules_version") != rules_version:
            continue
        if normalise_decision(record) is None:
            continue
        key = binding(record)
        previous = current.get(key)
        if previous is None or str(record.get("decided_at") or "") >= str(previous.get("decided_at") or ""):
            current[key] = dict(record)

    merged_items: list[dict[str, Any]] = []
    for original in items:
        item = dict(original)
        record = current.get(item_binding(item, rules_version))
        item["decision"] = normalise_decision(record) if record else None
        item["note"] = str((record or {}).get("note") or "")
        item["decided_at"] = (record or {}).get("decided_at")
        item["reviewer"] = (record or {}).get("reviewer")
        alerts = list(item.get("alertes") or [])
        if item["decision"] == "reject" and not item["note"].strip():
            alerts.append("rejet_sans_note")
        item["alertes"] = sorted(set(alerts))
        merged_items.append(item)
    return merged_items


def decision_key(item: Mapping[str, Any], rules_version: str) -> str:
    """Stable key useful for logs and tests without exposing a sidecar path."""

    return stable_hash({"binding": item_binding(item, rules_version)})
