"""Machine-readable validation evidence for approximate partitions."""

from __future__ import annotations

import json
from collections.abc import Mapping
from pathlib import Path
from typing import Any

from .model import file_hash, write_json_atomic


def write_partition_gates(
    output_dir: str | Path,
    *,
    checks: Mapping[str, bool],
    curated_dir: str | Path | None = None,
    spec_identity: Mapping[str, Any] | None = None,
    extra_inputs: Mapping[str, str] | None = None,
) -> Path:
    """Write deterministic gate results and input hashes for a partition.

    No timestamp is included: the file is evidence about inputs and checks,
    not about the time at which a developer happened to run the builder.
    """

    destination = Path(output_dir)
    destination.mkdir(parents=True, exist_ok=True)
    inputs = dict(extra_inputs or {})
    if curated_dir is not None:
        root = Path(curated_dir)
        if root.is_dir():
            for path in sorted(item for item in root.rglob("*") if item.is_file()):
                inputs[path.relative_to(root).as_posix()] = file_hash(path)
    payload = {
        "schema_version": 1,
        "checks": {name: bool(passed) for name, passed in sorted(checks.items())},
        "spec": dict(sorted((spec_identity or {}).items())),
        "inputs": dict(sorted(inputs.items())),
    }
    path = destination / "gates.json"
    write_json_atomic(path, payload)
    return path


def read_validated_entities(sidecar: Path) -> set[str]:
    """Return the ``code|start_date`` keys a human validated in a review IHM.

    Only the ``validee`` decisions of the sidecar count.  A missing or
    unreadable sidecar validates nothing: the entities stay in review.
    A decision is bound to the curated spec row, so changing the contour of a
    validated row requires removing its decision from the sidecar.
    """

    try:
        payload = json.loads(sidecar.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        return set()
    decisions = payload.get("entites") if isinstance(payload, dict) else None
    if not isinstance(decisions, dict):
        return set()
    return {
        str(key)
        for key, decision in decisions.items()
        if isinstance(decision, dict) and decision.get("decision") == "validee"
    }
