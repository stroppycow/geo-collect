import logging
import shutil
from pathlib import Path
from typing import Protocol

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
    "geoboundaries": "10_processing/raw",
}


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
    if not source.is_file():
        raise RuntimeError(
            f"Offline mode: raw file '{request.output_paths.raw_entities.name}' "
            f"for {request.description} not found in '{offline_raw_dir}'"
        )
    target = request.output_paths.raw_entities
    target.parent.mkdir(parents=True, exist_ok=True)
    if target.exists():
        target.unlink()
    shutil.copyfile(source, target)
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
        if source.is_file():
            target = request.output_paths.raw_entities
            target.parent.mkdir(parents=True, exist_ok=True)
            if target.exists():
                target.unlink()
            shutil.copyfile(source, target)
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
