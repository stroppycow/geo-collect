import json
import logging
import shutil
from pathlib import Path
from typing import Any, Protocol, cast

from ..contours.model import file_hash

logger = logging.getLogger(__name__)

# Raw directory of each acquisition source within the pipeline layout — the
# shape of the working directory produced by ``collect``. Shared by the
# offline raw-directory resolution (``main.py``) and the raw-data cache
# export (``cache/``).
SOURCE_STEP_RAW_DIRS = {
    "insee": "01_processing/raw",
    "laposte": "02_processing/raw",
    "adminexpress": "06_processing/raw",
    "overpass": "08_processing/raw",
    "openhistoricalmap": "09_processing/raw",
    "geoboundaries": "10_processing/raw",
    "cadastre": "09_processing/raw_cadastre",
    "wikidata": "09_processing/raw_wikidata",
}

# Derived, content-addressed caches produced during a run (geometry checks,
# ...), kept apart from the raw acquisition directories.  ``collect`` writes
# them below ``_derived_cache/`` inside the working directory; the ``cache``
# command exports that directory as ``derived/`` inside the cache; a later
# ``collect`` run reads them back from ``<offline-data-directory>/derived/``.
DERIVED_CACHE_SUBDIR = Path("_derived_cache")
DERIVED_CACHE_EXPORT_DIR = Path("derived")


class _OutputPathsWithRaw(Protocol):
    @property
    def raw_entities(self) -> Path: ...


class _DownloadRequest(Protocol):
    """Structural type of the supplier requests (`RequestCOG`,
    `RequestLaPosteHexasmal`, `RequestAdminExpressCog`): they all expose the
    raw output path, a description and a ``send()`` download method."""

    @property
    def output_paths(self) -> _OutputPathsWithRaw: ...

    @property
    def description(self) -> str: ...

    def send(self) -> None: ...


def _restore_supplied_manifest_metadata(
    request: _DownloadRequest,
    source: Path,
    target: Path,
    cache_dir: Path,
) -> None:
    """Preserve geoBoundaries retrieval/snapshot metadata from a cache.

    Other suppliers do not expose ``retrieved_at`` and are deliberately
    ignored.  A supplied manifest must describe the exact bytes being copied.
    """

    if not hasattr(request, "retrieved_at"):
        return
    metadata_request = cast(Any, request)
    candidates = {
        source.with_name(f"{source.name}.manifest.json"),
        source.with_suffix(".manifest.json"),
        cache_dir / f"{target.name}.manifest.json",
        cache_dir / f"{target.stem}.manifest.json",
    }
    manifest_path = next((path for path in sorted(candidates) if path.is_file()), None)
    if manifest_path is None:
        return
    try:
        manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as error:
        raise RuntimeError(f"Invalid cache manifest '{manifest_path}'") from error
    if not isinstance(manifest, dict) or manifest.get("response_hash") != file_hash(source):
        raise RuntimeError(f"Cache response hash mismatch for '{source}'")
    retrieved_at = manifest.get("retrieved_at")
    if isinstance(retrieved_at, str):
        metadata_request.retrieved_at = retrieved_at
    snapshot = manifest.get("snapshot")
    if isinstance(snapshot, str):
        if snapshot.startswith(("http://", "https://")):
            metadata_request.snapshot_url = snapshot
        else:
            metadata_request.boundary_id = snapshot


def send_or_use_offline_raw(
    request: _DownloadRequest, offline_raw_dir: Path | None
) -> None:
    """Download the raw file of a request, or — in offline mode — copy the
    pre-downloaded raw file from ``offline_raw_dir`` instead.

    In offline mode, ``offline_raw_dir`` is the raw directory resolved for
    the source inside the offline data directory: either the canonical
    ``<offline-data-directory>/<source>/`` (e.g. ``<dir>/adminexpress/``) or
    the pipeline layout ``<offline-data-directory>/<NN>_processing/raw/`` of
    a previous working directory (see ``main._resolve_offline_raw_dir``).
    The file is looked up by name. A missing file fails loudly.
    """
    if offline_raw_dir is None:
        request.send()
        return
    source = offline_raw_dir / request.output_paths.raw_entities.name
    legacy_name = getattr(request, "legacy_raw_name", None)
    if not source.is_file() and legacy_name:
        source = offline_raw_dir / legacy_name
    if not source.is_file():
        raise RuntimeError(
            f"Offline mode: raw file '{request.output_paths.raw_entities.name}' "
            f"for {request.description} not found in '{offline_raw_dir}'"
        )
    target = request.output_paths.raw_entities
    _restore_supplied_manifest_metadata(request, source, target, offline_raw_dir)
    target.parent.mkdir(parents=True, exist_ok=True)
    if target.exists():
        target.unlink()
    shutil.copy2(source, target)
    logger.info(
        f"Offline mode: using provided raw file '{source}' for {request.description}"
    )


def send_or_use_cache_first_raw(
    request: _DownloadRequest, cache_raw_dir: Path | None
) -> None:
    """Cache-first mixed mode: use the raw file of a request from
    ``cache_raw_dir`` when present, keep the file already in the step raw
    directory (the step cache) when present, otherwise download it.

    Same lookup order as the Overpass cache-first mode: the provided
    directory first, then the step cache — the request's own raw output
    path, left populated by a previous run without
    ``--overwrite-working-directory`` — then the network, which fills the
    gaps. The strict offline guarantee is relaxed for this source only.
    """
    if cache_raw_dir is not None:
        source = cache_raw_dir / request.output_paths.raw_entities.name
        legacy_name = getattr(request, "legacy_raw_name", None)
        if not source.is_file() and legacy_name:
            source = cache_raw_dir / legacy_name
        if source.is_file():
            target = request.output_paths.raw_entities
            _restore_supplied_manifest_metadata(request, source, target, cache_raw_dir)
            target.parent.mkdir(parents=True, exist_ok=True)
            if target.exists():
                target.unlink()
            shutil.copy2(source, target)
            logger.info(
                f"Cache-first mode: using provided raw file '{source}' for "
                f"{request.description}"
            )
            return
    target = request.output_paths.raw_entities
    if target.exists():
        logger.info(
            f"Cache-first mode: reusing the cached raw file '{target}' for "
            f"{request.description}"
        )
        return
    request.send()
