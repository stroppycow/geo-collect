"""Cache and manifest primitives for contour acquisition sources."""

from __future__ import annotations

import json
import os
import tempfile
from collections.abc import Mapping
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

from .model import file_hash, stable_hash, utc_now_iso, write_json_atomic

RESPONSE_SCHEMA_VERSION = 1

#: ``write_response_manifest`` default for ``attempted_at``: error manifests
#: are stamped with the current time so recent failures can be negatively
#: cached.  Pass ``None`` explicitly to omit the stamp; a manifest without a
#: parsable ``attempted_at`` is never reused (see ``cached_error_is_fresh``).
AUTO_ATTEMPTED_AT: Any = object()


def _timestamp_from_file(path: Path) -> str:
    return (
        datetime.fromtimestamp(path.stat().st_mtime, UTC)
        .isoformat()
        .replace("+00:00", "Z")
    )


def request_identity(
    *,
    source: str,
    endpoint: str,
    request: Any,
    targets: Any,
    cog_version: Any,
) -> dict[str, str]:
    """Return the hashes which index a cached acquisition response."""

    canonical_request = {
        "source": source,
        "endpoint": endpoint,
        "request": request,
        "targets": targets,
        "cog_version": cog_version,
    }
    return {
        "request_hash": stable_hash(canonical_request),
        "targets_hash": stable_hash(targets),
        "cog_version_hash": stable_hash(cog_version),
    }


def cache_paths(raw_dir: str | Path, request_hash: str) -> tuple[Path, Path]:
    """Return raw-response and manifest paths for a request hash."""

    directory = Path(raw_dir)
    return directory / f"{request_hash}.json", directory / f"{request_hash}.manifest.json"


def write_response_manifest(
    manifest_path: str | Path,
    *,
    source: str,
    endpoint: str,
    canonical_request: Any,
    targets: Any,
    cog_version: Any,
    raw_path: str | Path,
    response_schema_version: int = RESPONSE_SCHEMA_VERSION,
    retrieved_at: str | None = None,
    snapshot: str | None = None,
    error: str | None = None,
    attempted_at: Any = AUTO_ATTEMPTED_AT,
    provider: str | None = None,
) -> dict[str, Any]:
    """Write the minimum acquisition manifest required by the specification.

    ``provider`` records which backend served a response when it differs from
    the acquisition source (e.g. ``"qlever"`` for the OSM fallback responses
    cached under ``source="osm"``); it is omitted for the usual source
    responses.  It is provenance metadata only — the cache identity is
    unchanged.
    """

    raw = Path(raw_path)
    identities = request_identity(
        source=source,
        endpoint=endpoint,
        request=canonical_request,
        targets=targets,
        cog_version=cog_version,
    )
    response_hash = None if error is not None else (file_hash(raw) if raw.is_file() else None)
    if retrieved_at is None:
        if error is not None:
            retrieved_at = None
        elif raw.is_file():
            retrieved_at = _timestamp_from_file(raw)
        else:
            retrieved_at = utc_now_iso()
    manifest = {
        "schema_version": response_schema_version,
        "source": source,
        "endpoint": endpoint,
        "canonical_request": canonical_request,
        "request_hash": identities["request_hash"],
        "targets": targets,
        "targets_hash": identities["targets_hash"],
        "cog_version": cog_version,
        "cog_version_hash": identities["cog_version_hash"],
        "response_file": raw.name,
        "response_hash": response_hash,
        "retrieved_at": retrieved_at,
        "snapshot": snapshot,
        "error": error,
    }
    if provider is not None:
        manifest["provider"] = provider
    if error is not None:
        # Failed acquisitions are never valid responses, but recording when
        # they were attempted allows recent failures to be reused instead of
        # re-queried on every run (negative caching).  An explicit ``None``
        # omits the stamp so the failure is never reused.
        if attempted_at is AUTO_ATTEMPTED_AT:
            manifest["attempted_at"] = utc_now_iso()
        elif isinstance(attempted_at, str):
            manifest["attempted_at"] = attempted_at
    elif isinstance(attempted_at, str):
        manifest["attempted_at"] = attempted_at
    write_json_atomic(manifest_path, manifest)
    return manifest


def read_response_manifest(manifest_path: str | Path) -> dict[str, Any] | None:
    path = Path(manifest_path)
    if not path.is_file():
        return None
    with path.open(encoding="utf-8") as stream:
        payload = json.load(stream)
    return payload if isinstance(payload, dict) else None


def cached_response_is_current(
    manifest: Mapping[str, Any] | None,
    *,
    source: str,
    endpoint: str,
    request: Any,
    targets: Any,
    cog_version: Any,
) -> bool:
    """Check every cache key, not just the endpoint or a filename prefix."""

    if not manifest:
        return False
    identities = request_identity(
        source=source,
        endpoint=endpoint,
        request=request,
        targets=targets,
        cog_version=cog_version,
    )
    return (
        manifest.get("source") == source
        and manifest.get("endpoint") == endpoint
        and manifest.get("request_hash") == identities["request_hash"]
        and manifest.get("targets_hash") == identities["targets_hash"]
        and manifest.get("cog_version_hash") == identities["cog_version_hash"]
        and manifest.get("response_hash") is not None
        and not manifest.get("error")
    )


def cached_error_is_fresh(
    manifest: Mapping[str, Any] | None,
    *,
    source: str,
    endpoint: str,
    request: Any,
    targets: Any,
    cog_version: Any,
    max_age_seconds: float,
    now: datetime | None = None,
) -> str | None:
    """Return the recorded error when the same failed request is recent enough.

    Negative caching: an acquisition error manifest whose identity matches the
    requested one suppresses a repeated query while it is younger than
    ``max_age_seconds``.  The error never becomes a valid response; it only
    avoids re-running the same failing request on every pipeline execution.
    ``max_age_seconds <= 0`` disables the mechanism, and a manifest without a
    parsable ``attempted_at`` timestamp is never reused.
    """

    if not manifest or max_age_seconds <= 0:
        return None
    error = manifest.get("error")
    if not isinstance(error, str) or not error:
        return None
    identities = request_identity(
        source=source,
        endpoint=endpoint,
        request=request,
        targets=targets,
        cog_version=cog_version,
    )
    if (
        manifest.get("source") != source
        or manifest.get("endpoint") != endpoint
        or manifest.get("request_hash") != identities["request_hash"]
        or manifest.get("targets_hash") != identities["targets_hash"]
        or manifest.get("cog_version_hash") != identities["cog_version_hash"]
    ):
        return None
    attempted_at = manifest.get("attempted_at")
    if not isinstance(attempted_at, str):
        return None
    try:
        attempted = datetime.fromisoformat(attempted_at)
    except ValueError:
        return None
    reference = now if now is not None else datetime.now(UTC)
    if reference - attempted > timedelta(seconds=max_age_seconds):
        return None
    return error


def write_json_response(
    raw_path: str | Path,
    payload: Any,
    *,
    retrieved_at: str | None = None,
) -> str:
    """Persist a response (including an empty one) and return its hash."""

    destination = Path(raw_path)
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
            json.dump(payload, stream, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
            stream.write("\n")
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(temporary_name, destination)
        if retrieved_at is not None:
            retrieved_datetime = datetime.fromisoformat(retrieved_at)
            os.utime(
                destination,
                (retrieved_datetime.timestamp(), retrieved_datetime.timestamp()),
            )
    finally:
        if temporary_name is not None and os.path.exists(temporary_name):
            os.unlink(temporary_name)
    return file_hash(destination)


def load_json_response(path: str | Path) -> Any:
    with Path(path).open(encoding="utf-8") as stream:
        return json.load(stream)
