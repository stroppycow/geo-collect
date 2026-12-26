"""Deterministic reports and run manifests for contour materialisation."""

from __future__ import annotations

import csv
import os
import tempfile
from collections.abc import Iterable, Mapping
from pathlib import Path
from typing import Any

from .model import file_hash, stable_hash


def write_csv_atomic(
    path: str | Path,
    fieldnames: Iterable[str],
    rows: Iterable[Mapping[str, Any]],
) -> Path:
    """Write a CSV atomically with an explicit, stable column order."""

    destination = Path(path)
    destination.parent.mkdir(parents=True, exist_ok=True)
    names = list(fieldnames)
    temporary_name: str | None = None
    try:
        with tempfile.NamedTemporaryFile(
            mode="w",
            encoding="utf-8",
            newline="",
            dir=destination.parent,
            prefix=f".{destination.name}.",
            suffix=".tmp",
            delete=False,
        ) as stream:
            temporary_name = stream.name
            writer = csv.DictWriter(stream, fieldnames=names, extrasaction="ignore")
            writer.writeheader()
            for row in rows:
                writer.writerow(
                    {
                        name: "" if row.get(name) is None else row.get(name)
                        for name in names
                    }
                )
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(temporary_name, destination)
    finally:
        if temporary_name is not None and os.path.exists(temporary_name):
            os.unlink(temporary_name)
    return destination


def file_manifest(paths: Iterable[str | Path]) -> dict[str, str]:
    """Hash input files keyed by their stable string path."""

    result: dict[str, str] = {}
    for path in sorted((Path(item) for item in paths), key=lambda item: str(item)):
        if path.is_file():
            result[str(path)] = file_hash(path)
    return result


def build_run_manifest(
    *,
    rules_version: str,
    cog_millesime: str | None,
    inputs: Mapping[str, Any],
    snapshots: Mapping[str, Any],
    configs: Mapping[str, Any],
    cache: Mapping[str, Any],
    decisions: Mapping[str, Any],
    cog_row_hashes: Mapping[str, str],
    outputs: Mapping[str, str],
    candidate_hashes: Mapping[str, str] | None = None,
    cog_snapshot: str | None = None,
) -> dict[str, Any]:
    """Build a deterministic manifest (no wall-clock execution timestamp)."""

    return {
        "schema_version": 1,
        "rules_version": rules_version,
        "rules_hash": stable_hash({"rules_version": rules_version}),
        "cog_millesime": cog_millesime,
        "cog_snapshot": cog_snapshot,
        "inputs": dict(sorted(inputs.items())),
        "snapshots": dict(sorted(snapshots.items())),
        "configs": dict(sorted(configs.items())),
        "cache": dict(sorted(cache.items())),
        "decisions": dict(sorted(decisions.items())),
        "cog_row_hashes": dict(sorted(cog_row_hashes.items())),
        "candidate_hashes": dict(sorted((candidate_hashes or {}).items())),
        "outputs": dict(sorted(outputs.items())),
        "manifest_hash": stable_hash(
            {
                "rules_version": rules_version,
                "cog_millesime": cog_millesime,
                "cog_snapshot": cog_snapshot,
                "inputs": inputs,
                "snapshots": snapshots,
                "configs": configs,
                "cache": cache,
                "decisions": decisions,
                "cog_row_hashes": cog_row_hashes,
                "candidate_hashes": candidate_hashes or {},
                "outputs": outputs,
            }
        ),
    }


def annual_delta_rows(
    current_rows: Mapping[str, str],
    previous_rows: Mapping[str, str],
    *,
    previous_decisions: Mapping[str, Any] | None = None,
    current_decisions: Mapping[str, Any] | None = None,
) -> list[dict[str, Any]]:
    """Compute new/modified/removed rows and decision reuse outcomes.

    The function is pure so annual behaviour can be tested without a COG
    download.  A decision is reused only when its complete binding is still
    present in both decision mappings; otherwise it is reported as invalidated.
    """

    previous_decisions = previous_decisions or {}
    current_decisions = current_decisions or {}
    rows: list[dict[str, Any]] = []
    for entity_uri in sorted(set(current_rows) | set(previous_rows)):
        current_hash = current_rows.get(entity_uri)
        previous_hash = previous_rows.get(entity_uri)
        if previous_hash is None:
            change = "new"
        elif current_hash is None:
            change = "removed"
        elif current_hash != previous_hash:
            change = "modified"
        else:
            continue
        rows.append(
            {
                "change_type": change,
                "entity_uri": entity_uri,
                "previous_cog_row_hash": previous_hash,
                "cog_row_hash": current_hash,
                "decision_status": "not_applicable",
                "reason": "COG row changed" if change != "new" else "new COG row",
            }
        )
    for key in sorted(set(previous_decisions) | set(current_decisions)):
        previous = previous_decisions.get(key)
        current = current_decisions.get(key)
        if previous == current:
            status = "reused"
        elif previous is not None:
            status = "invalidated"
        else:
            status = "new"
        rows.append(
            {
                "change_type": "decision",
                "entity_uri": str((current or previous or {}).get("entity_uri", "")),
                "previous_cog_row_hash": (previous or {}).get("cog_row_hash"),
                "cog_row_hash": (current or {}).get("cog_row_hash"),
                "decision_status": status,
                "reason": "decision binding unchanged" if status == "reused" else "decision binding changed",
                "decision_key": key,
            }
        )
    return rows
