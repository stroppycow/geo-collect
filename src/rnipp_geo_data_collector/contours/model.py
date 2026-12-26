"""Domain objects and deterministic identifiers for COG contour resolution.

The contour pipeline deliberately keeps acquisition, candidate resolution and
human review separate.  This module contains the small, dependency-free part
of that contract so it can be tested without a spatial database.
"""

from __future__ import annotations

import hashlib
import json
import os
import tempfile
from collections.abc import Iterable, Mapping
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any

DEFAULT_RULES_VERSION = "cog-contours-2026-01"
REVIEW_SCHEMA_VERSION = 1

# The first sixteen columns are the public candidate contract in the target
# specification.  The remaining columns are technical fields needed to make
# resolution and provenance replayable; they do not change the final COG
# schemas.
CANDIDATE_FIELD_NAMES: tuple[str, ...] = (
    "candidate_id",
    "entity_uri",
    "source_entity_key",
    "entity_type",
    "cog_row_hash",
    "source",
    "source_id",
    "source_period",
    "match_method",
    "match_score",
    "status",
    "geometry",
    "geometry_hash",
    "derivation",
    "graph_path",
    "review_key",
    "entity_key",
    "source_snapshot",
    "source_hash",
    "candidate_hash",
    "review_reason",
    "approximation",
    "component_id",
    "source_start_date",
    "source_end_date",
)

# Columns which describe a COG row rather than a contour.  They are excluded
# from a COG row hash when a previously enriched Parquet file is used as an
# input to a later run.
NON_COG_ROW_COLUMNS = frozenset(
    {
        "geometry",
        "geometry_source",
        "geometry_method",
        "provenance_id",
        "review_status",
        "review_reason",
        "osm_id",
    }
)

ACCEPT_DECISIONS = frozenset({"accept", "accepted", "validate", "validated", "validee", "valide"})
REJECT_DECISIONS = frozenset({"reject", "rejected", "rejet", "rejetee", "rejete"})


def canonical_json(value: Any) -> str:
    """Return a stable JSON representation used for all pipeline hashes."""

    return json.dumps(
        value,
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
        default=_json_default,
        allow_nan=False,
    )


def _json_default(value: Any) -> Any:
    if isinstance(value, (date, datetime)):
        return value.isoformat()
    if isinstance(value, Path):
        return str(value)
    if isinstance(value, Mapping):
        return dict(value)
    if isinstance(value, (set, frozenset, tuple, list)):
        return list(value)
    raise TypeError(f"Cannot serialise {type(value).__name__}")


def stable_hash(value: Any) -> str:
    """SHA-256 of the canonical JSON representation of ``value``."""

    return hashlib.sha256(canonical_json(value).encode("utf-8")).hexdigest()


def file_hash(path: str | Path) -> str:
    """Hash a file without loading it in memory."""

    digest = hashlib.sha256()
    with Path(path).open("rb") as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _normalise_row_value(value: Any) -> Any:
    if isinstance(value, datetime):
        return value.isoformat()
    if isinstance(value, date):
        return value.isoformat()
    if isinstance(value, Path):
        return str(value)
    if isinstance(value, Mapping):
        return {str(key): _normalise_row_value(item) for key, item in value.items()}
    if isinstance(value, (list, tuple, set, frozenset)):
        return [_normalise_row_value(item) for item in value]
    return value


def cog_row_hash(row: Mapping[str, Any]) -> str:
    """Hash the COG variables of a row, excluding derived geometry columns."""

    values = {
        str(key): _normalise_row_value(value)
        for key, value in row.items()
        if str(key) not in NON_COG_ROW_COLUMNS
    }
    return stable_hash(values)


def geometry_hash(geometry: Any) -> str | None:
    """Hash a geometry without depending on a GIS library.

    Acquisition code normally supplies ``geometry_hash`` computed by DuckDB
    from the binary geometry.  This fallback is useful for small, pure Python
    candidates and tests; it intentionally hashes the supplied WKT/GeoJSON
    representation rather than attempting a lossy geometry simplification.
    """

    if geometry is None:
        return None
    if isinstance(geometry, (dict, list)):
        return stable_hash(geometry)
    return hashlib.sha256(str(geometry).encode("utf-8")).hexdigest()


def candidate_identity(candidate: Mapping[str, Any]) -> dict[str, Any]:
    """Return the immutable part of a candidate used for its identifiers.

    Resolution status and review notes are deliberately excluded: accepting
    or rejecting a candidate must not make the candidate itself change.
    """

    excluded = {
        "candidate_id",
        "candidate_hash",
        "status",
        "review_reason",
        "geometry",
    }
    identity = {
        key: _normalise_row_value(value)
        for key, value in candidate.items()
        if key not in excluded and value is not None
    }
    if candidate.get("geometry_hash") is None and candidate.get("geometry") is not None:
        identity["geometry_hash"] = geometry_hash(candidate["geometry"])
    return identity


def make_candidate(candidate: Mapping[str, Any]) -> dict[str, Any]:
    """Complete a candidate with deterministic IDs and safe defaults."""

    result = {key: candidate.get(key) for key in CANDIDATE_FIELD_NAMES}
    result.update(
        {
            key: value
            for key, value in candidate.items()
            if key not in result and key not in {"geometry"}
        }
    )
    if result.get("geometry") is not None and result.get("geometry_hash") is None:
        result["geometry_hash"] = geometry_hash(result["geometry"])
    identity = candidate_identity(result)
    result["candidate_id"] = stable_hash(
        {"namespace": "contour-candidate-v1", "identity": identity}
    )
    result["candidate_hash"] = stable_hash(
        {"candidate_id": result["candidate_id"], "identity": identity}
    )
    if result.get("status") is None:
        result["status"] = "proposed"
    if result.get("approximation") is None:
        result["approximation"] = False
    return result


def decision_matches(
    decision: Mapping[str, Any],
    *,
    entity_uri: str,
    row_hash: str,
    candidate_id: str,
    candidate_hash: str,
    rules_version: str,
) -> bool:
    """Whether every identifier binding a human decision still matches."""

    return (
        decision.get("entity_uri") == entity_uri
        and decision.get("cog_row_hash") == row_hash
        and decision.get("candidate_id") == candidate_id
        and decision.get("candidate_hash") == candidate_hash
        and decision.get("rules_version") == rules_version
    )


def normalise_decision(decision: Mapping[str, Any]) -> str | None:
    """Normalise French/English review vocabulary, or return ``None``."""

    value = decision.get("decision")
    if not isinstance(value, str):
        return None
    lowered = value.strip().lower()
    if lowered in ACCEPT_DECISIONS:
        return "accept"
    if lowered in REJECT_DECISIONS:
        return "reject"
    return None


def load_review_decisions(
    path: str | Path | None,
    *,
    rules_version: str = DEFAULT_RULES_VERSION,
) -> list[dict[str, Any]]:
    """Load versioned human decisions from a JSON sidecar.

    The new sidecar contains a ``decisions`` list.  Legacy IHM sidecars use an
    ``entites`` mapping and do not contain the hashes required by the target
    specification; they are intentionally not treated as valid decisions.
    Invalid new-format records raise instead of being silently ignored.
    """

    if path is None:
        return []
    review_path = Path(path)
    if not review_path.is_file():
        raise FileNotFoundError(f"Review sidecar not found: {review_path}")
    with review_path.open(encoding="utf-8") as stream:
        payload = json.load(stream)
    if not isinstance(payload, dict):
        raise TypeError(f"Review sidecar {review_path} must contain a JSON object")
    records = payload.get("decisions")
    if records is None:
        # A legacy annotation file is migration input only.  In particular,
        # never reuse its validation as an implicit contour decision.
        return []
    if not isinstance(records, list):
        raise TypeError(f"Review sidecar {review_path}: 'decisions' must be a list")
    required = {
        "entity_uri",
        "cog_row_hash",
        "candidate_id",
        "candidate_hash",
        "rules_version",
        "decision",
        "note",
        "reviewer",
        "decided_at",
    }
    decisions: list[dict[str, Any]] = []
    for index, record in enumerate(records):
        if not isinstance(record, dict):
            raise TypeError(f"Review sidecar {review_path}: decision {index} is not an object")
        missing = sorted(required - set(record))
        if missing:
            raise ValueError(
                f"Review sidecar {review_path}: decision {index} lacks {missing}"
            )
        normalised = dict(record)
        normalised["decision"] = normalise_decision(record)
        if normalised["decision"] is None:
            raise ValueError(
                f"Review sidecar {review_path}: unknown decision {record.get('decision')!r}"
            )
        if normalised["rules_version"] != rules_version:
            # A decision for another rules version remains in the sidecar but
            # is not eligible for this run.
            continue
        decisions.append(normalised)
    return decisions


def previous_review_decisions(
    manifest: Mapping[str, Any] | None,
    *,
    rules_version: str = DEFAULT_RULES_VERSION,
) -> list[dict[str, Any]]:
    """Extract reusable human decisions from a previous run manifest.

    Only records with the current rules version are returned.  The complete
    entity/COG/candidate binding is checked again by ``decision_matches`` when
    the new candidates are assembled; extracting a record here does not make
    it valid by itself.
    """

    if not manifest:
        return []
    decision_data = manifest.get("decisions", {}) or {}
    if not isinstance(decision_data, Mapping):
        return []
    bindings = decision_data.get("bindings", decision_data)
    if not isinstance(bindings, Mapping):
        return []
    result: list[dict[str, Any]] = []
    for value in bindings.values():
        if not isinstance(value, Mapping):
            continue
        record = dict(value)
        if record.get("rules_version") != rules_version:
            continue
        normalised = normalise_decision(record)
        if normalised is None:
            continue
        record["decision"] = normalised
        result.append(record)
    return sorted(
        result,
        key=lambda item: (
            str(item.get("entity_uri", "")),
            str(item.get("candidate_id", "")),
            str(item.get("decided_at", "")),
            str(item.get("decision", "")),
        ),
    )


def merge_review_decisions(
    current: Iterable[Mapping[str, Any]],
    previous: Iterable[Mapping[str, Any]],
) -> list[dict[str, Any]]:
    """Combine current review with reusable annual decisions.

    Supersession is by the complete binding, not by entity URI.  A stale
    current record therefore cannot hide an unchanged valid annual decision;
    conversely, a current decision for the same binding replaces the old one.
    """

    def binding(item: Mapping[str, Any]) -> str:
        return stable_hash(
            {
                field: item.get(field)
                for field in (
                    "entity_uri",
                    "cog_row_hash",
                    "candidate_id",
                    "candidate_hash",
                    "rules_version",
                )
            }
        )

    current_records = [dict(item) for item in current]
    current_bindings = {binding(item) for item in current_records}
    merged = current_records + [
        dict(item) for item in previous if binding(item) not in current_bindings
    ]
    return sorted(
        merged,
        key=lambda item: (
            str(item.get("entity_uri", "")),
            str(item.get("candidate_id", "")),
            str(item.get("decided_at", "")),
            str(item.get("decision", "")),
        ),
    )


def write_review_decisions(
    path: str | Path,
    decisions: Iterable[Mapping[str, Any]],
    *,
    rules_version: str = DEFAULT_RULES_VERSION,
) -> None:
    """Write a review sidecar atomically with a stable schema."""

    records = []
    for decision in decisions:
        record = dict(decision)
        normalised = normalise_decision(record)
        if normalised is None:
            raise ValueError(f"Unknown review decision {record.get('decision')!r}")
        record["decision"] = normalised
        records.append(record)
    payload = {
        "schema_version": REVIEW_SCHEMA_VERSION,
        "rules_version": rules_version,
        "decisions": sorted(
            records,
            key=lambda item: (
                str(item.get("entity_uri", "")),
                str(item.get("candidate_id", "")),
                str(item.get("decided_at", "")),
            ),
        ),
    }
    write_json_atomic(path, payload)


def write_json_atomic(path: str | Path, payload: Any) -> None:
    """Write JSON using a temporary file in the destination directory."""

    destination = Path(path)
    destination.parent.mkdir(parents=True, exist_ok=True)
    temporary_name: str | None = None
    try:
        with tempfile.NamedTemporaryFile(
            mode="w",
            encoding="utf-8",
            dir=destination.parent,
            prefix=f".{destination.name}.",
            suffix=".tmp",
            delete=False,
        ) as stream:
            temporary_name = stream.name
            json.dump(payload, stream, ensure_ascii=False, sort_keys=True, indent=2)
            stream.write("\n")
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(temporary_name, destination)
    finally:
        if temporary_name is not None and os.path.exists(temporary_name):
            os.unlink(temporary_name)


def utc_now_iso() -> str:
    """Actual acquisition timestamp, kept out of deterministic final outputs."""

    return datetime.now(UTC).isoformat().replace("+00:00", "Z")
