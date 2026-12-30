"""Cache the raw data of the last computation for the offline mode.

The :func:`cache_raw_data` entry point exports the raw files downloaded by
a ``collect`` run — the ``raw/`` directory of each acquisition source
(steps 01 INSEE, 02 LaPoste, 06 Admin Express, 08 Overpass, 09 OHM, 10
geoBoundaries) — to a destination: a local directory or an S3
bucket/prefix (``s3://bucket/prefix``), in the canonical offline layout
(``<dest>/insee/``, ``<dest>/laposte/``, ``<dest>/adminexpress/``,
``<dest>/overpass/``, ``<dest>/qlever/`` (the OSM fallback responses, kept
apart from the Overpass ones), ``<dest>/openhistoricalmap/``,
``<dest>/geoboundaries/``). The run-derived caches of ``_derived_cache/``
(the versioned geometry-checks metadata, not acquisition responses) are
exported under ``<dest>/derived/`` so that ``cache --force`` never drops
them. The result can be fed back
to ``collect`` through ``--offline-data-directory`` as-is. The
:func:`restore_cache` entry point does the reverse for an S3 cache: it
materialises it into a local directory.

Failed acquisitions are not exported: a response manifest carrying a
non-empty ``error`` field — and its paired raw response file, when present —
is left behind, so a cache never propagates a failure. A request missing
from such a cache is re-queried in cache-first/online mode and reported as a
plain cache miss in strict offline mode.

When the destination already holds content, the user is asked to confirm its
complete removal and the replacement; ``--force`` (``force=True``) skips the
prompt. The S3 client settings are optional and fall back to the standard
``AWS_*`` environment variables (boto3 default chain).
"""

import json
import logging
import sys
from pathlib import Path
from typing import Any

import typer

from ..utils.logging import configure_logging
from ..utils.offline import (
    DERIVED_CACHE_EXPORT_DIR,
    DERIVED_CACHE_SUBDIR,
    SOURCE_STEP_RAW_DIRS,
)
from .content import ContentSummary, RawFile, format_size
from .local import LocalDestination, copy_local_tree
from .s3 import S3Destination

logger = logging.getLogger(__name__)

_S3_SCHEME_PREFIX = "s3://"


def parse_destination(
    destination: str,
    s3_endpoint_url: str | None = None,
    s3_region: str | None = None,
    s3_access_key_id: str | None = None,
    s3_secret_access_key: str | None = None,
    s3_session_token: str | None = None,
) -> LocalDestination | S3Destination:
    """Build the destination backend from an ``s3://`` URI or a local path."""
    if destination.lower().startswith(_S3_SCHEME_PREFIX):
        return S3Destination(
            destination,
            endpoint_url=s3_endpoint_url,
            region_name=s3_region,
            access_key_id=s3_access_key_id,
            secret_access_key=s3_secret_access_key,
            session_token=s3_session_token,
        )
    return LocalDestination(Path(destination).expanduser().resolve())


def _check_local_destination_safety(
    source: Path,
    destination: Path,
    *,
    source_label: str = "working directory",
    destination_label: str = "Cache destination",
) -> None:
    """Refuse a local destination that overlaps the source directory.

    Clearing a destination that is the source itself, an ancestor of it, or
    a descendant of it would delete (part of) the source before it is
    copied.
    """
    if destination == source:
        raise RuntimeError(
            f"{destination_label} {destination} is the {source_label} itself: "
            "refusing to clear it. Choose another destination."
        )
    if destination in source.parents:
        raise RuntimeError(
            f"{destination_label} {destination} is a parent of the "
            f"{source_label} {source}: clearing it would delete the source. "
            "Choose another destination."
        )
    if source in destination.parents:
        raise RuntimeError(
            f"{destination_label} {destination} is inside the {source_label} "
            f"{source}: clearing it would delete part of the source. Choose "
            "another destination."
        )


def _confirm_replacement(
    destination: LocalDestination | S3Destination,
    content: ContentSummary,
    *,
    replace_with: str,
    action: str,
    extra_warning: str = "",
) -> None:
    """Ask the user to confirm the deletion of the destination content.

    ``replace_with`` completes the prompt ("Delete all of it and
    ..."), ``action`` names the operation in the non-terminal hint, and
    ``extra_warning`` is appended to the prompt (e.g. the whole-bucket
    warning). Raises ``RuntimeError`` without a terminal (re-run with
    ``--force``) and ``typer.Abort`` when the user declines.
    """
    if not sys.stdin.isatty():
        raise RuntimeError(
            f"The destination {destination.label()} already contains "
            f"{content.file_count} file(s) "
            f"({format_size(content.total_bytes)}). Replacing its content "
            "requires a confirmation that is impossible without a terminal: "
            f"re-run with --force to delete the existing content and {action}."
        )
    confirmed = typer.confirm(
        f"The destination {destination.label()} contains "
        f"{content.file_count} file(s) "
        f"({format_size(content.total_bytes)}).{extra_warning} "
        f"Delete all of it and {replace_with}?",
        default=False,
    )
    if not confirmed:
        logger.warning("Aborted by the user")
        raise typer.Abort()


def _failed_acquisition_files(files: list[Path]) -> set[Path]:
    """Return the raw files of the failed acquisitions among ``files``.

    A response manifest whose JSON holds a non-empty ``error`` field marks a
    failed acquisition: the manifest itself and its paired raw response file
    (``response_file`` when it resolves inside ``files``, or the
    ``<hash>.json`` convention for ``<hash>.manifest.json``) are excluded
    from the cache export, so the cache never propagates a failure.
    Manifests without an ``error`` field, with a null ``error`` or with
    unparseable JSON are kept (no silent data loss).
    """
    file_set = set(files)
    excluded: set[Path] = set()
    for path in files:
        if not path.name.endswith(".manifest.json"):
            continue
        try:
            manifest = json.loads(path.read_text(encoding="utf-8"))
        except (OSError, ValueError):
            continue
        if not isinstance(manifest, dict):
            continue
        error = manifest.get("error")
        if not isinstance(error, str) or not error:
            continue
        excluded.add(path)
        paired: list[Path] = []
        response_file = manifest.get("response_file")
        if isinstance(response_file, str) and response_file:
            paired.append(path.parent / response_file)
        raw_name = path.name.removesuffix(".manifest.json") + ".json"
        paired.append(path.parent / raw_name)
        for candidate in paired:
            if candidate in file_set:
                excluded.add(candidate)
    return excluded


_QLEVER_PROVIDER = "qlever"


def _read_manifest_json(path: Path) -> dict[str, Any] | None:
    try:
        manifest = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return None
    return manifest if isinstance(manifest, dict) else None


def _manifest_is_qlever(manifest: dict[str, Any] | None) -> bool:
    """True when a step-08 manifest records a QLever fallback response.

    New manifests carry ``provider: "qlever"``.  Manifests written before
    that field existed are recognised by their canonical request: the QLever
    fallback stores a SPARQL query (``PREFIX ...`` / ``SELECT ...``), while
    Overpass queries start with ``[out:json]``.
    """
    if not manifest:
        return False
    if manifest.get("provider") == _QLEVER_PROVIDER:
        return True
    canonical = manifest.get("canonical_request")
    if isinstance(canonical, dict):
        query = canonical.get("query")
    else:
        query = canonical
    if isinstance(query, str):
        stripped = query.lstrip()
        return stripped.startswith(("PREFIX ", "SELECT "))
    return False


def _paired_qlever_files(
    manifest_path: Path, manifest: dict[str, Any], file_set: set[Path]
) -> set[Path]:
    """Return the manifest and its paired raw response when both are exported."""
    paired = {manifest_path}
    response_file = manifest.get("response_file")
    if isinstance(response_file, str) and response_file:
        candidate = manifest_path.parent / response_file
        if candidate in file_set:
            paired.add(candidate)
    raw_name = manifest_path.name.removesuffix(".manifest.json") + ".json"
    candidate = manifest_path.parent / raw_name
    if candidate in file_set:
        paired.add(candidate)
    return paired


def _route_raw_files(
    source: str, raw_dir: Path, source_files: list[Path]
) -> list[RawFile]:
    """Map step raw files to their canonical cache-relative paths.

    Only the ``overpass`` step raw directory mixes two providers: the
    ``cache`` command exports the QLever fallback responses under ``qlever/``
    and the Overpass ones under ``overpass/``.  Every other source keeps its
    single ``<source>/`` directory.
    """
    file_set = set(source_files)
    if source != "overpass":
        return [
            (path, f"{source}/{path.relative_to(raw_dir).as_posix()}")
            for path in source_files
        ]

    qlever_paths: set[Path] = set()
    for path in source_files:
        if not path.name.endswith(".manifest.json"):
            continue
        manifest = _read_manifest_json(path)
        if _manifest_is_qlever(manifest):
            qlever_paths.update(_paired_qlever_files(path, manifest or {}, file_set))

    routed: list[RawFile] = []
    for path in source_files:
        destination = "qlever" if path in qlever_paths else source
        routed.append(
            (path, f"{destination}/{path.relative_to(raw_dir).as_posix()}")
        )
    return routed


def _collect_derived_files(working_directory: Path) -> list[RawFile]:
    """Collect the run-derived cache files of the working directory.

    The derived caches (``_derived_cache/``: geometry-checks metadata, …)
    are exported under ``derived/`` inside the cache, apart from the raw
    acquisition directories, and read back by a later ``collect`` run
    through ``--offline-data-directory``.  A working directory without a
    derived cache simply exports nothing extra.
    """

    derived_dir = working_directory / DERIVED_CACHE_SUBDIR
    if not derived_dir.is_dir():
        return []
    derived_files = sorted(path for path in derived_dir.rglob("*") if path.is_file())
    if not derived_files:
        return []
    logger.info(
        f"Derived cache: exporting {len(derived_files)} file(s) from {derived_dir}"
    )
    return [
        (
            path,
            f"{DERIVED_CACHE_EXPORT_DIR}/{path.relative_to(derived_dir).as_posix()}",
        )
        for path in derived_files
    ]


def _collect_raw_files(working_directory: Path) -> list[RawFile]:
    """Collect the raw files of every present acquisition source.

    Failed acquisitions are not exported: response manifests carrying a
    non-empty ``error`` field and their paired raw response file are left
    behind, so the cache never propagates a failure. Sources whose raw
    directory is missing, empty or holding only failed acquisitions are
    skipped (partial runs); raises when no raw file at all was found.

    Returns ``(file, relative path)`` pairs in the canonical offline layout
    (``<source>/<filename>``).  The ``overpass`` step is the exception: its
    QLever fallback responses are exported under ``qlever/`` and the Overpass
    ones under ``overpass/``.  The run-derived caches of ``_derived_cache/``
    are appended under ``derived/`` (absent when the run produced none).
    """
    files: list[RawFile] = []
    for source, step_raw in SOURCE_STEP_RAW_DIRS.items():
        raw_dir = working_directory / step_raw
        if not raw_dir.is_dir():
            logger.info(f"Source {source}: no raw directory {raw_dir} — skipped")
            continue
        source_files = sorted(path for path in raw_dir.rglob("*") if path.is_file())
        if not source_files:
            logger.info(f"Source {source}: raw directory {raw_dir} is empty — skipped")
            continue
        excluded = _failed_acquisition_files(source_files)
        if excluded:
            logger.info(
                f"Source {source}: excluding {len(excluded)} failed "
                f"acquisition file(s) from {raw_dir}"
            )
        source_files = [path for path in source_files if path not in excluded]
        if not source_files:
            logger.info(
                f"Source {source}: raw directory {raw_dir} holds only failed "
                "acquisition(s) — skipped"
            )
            continue
        routed = _route_raw_files(source, raw_dir, source_files)
        files.extend(routed)
        if source == "overpass":
            qlever_count = sum(
                1 for _, relative in routed if relative.startswith("qlever/")
            )
            logger.info(
                f"Source {source}: exporting {len(source_files)} raw file(s) "
                f"from {raw_dir} ({qlever_count} QLever -> qlever/, "
                f"{len(source_files) - qlever_count} Overpass -> overpass/)"
            )
        else:
            logger.info(
                f"Source {source}: exporting {len(source_files)} raw file(s) from {raw_dir}"
            )
    if not files:
        raise RuntimeError(
            f"No raw data found in the working directory {working_directory}: "
            "nothing to cache (expected at least one of: "
            + ", ".join(SOURCE_STEP_RAW_DIRS.values())
            + ")"
        )
    files.extend(_collect_derived_files(working_directory))
    return files


def cache_raw_data(
    working_directory: str | Path,
    destination: str,
    force: bool = False,
    s3_endpoint_url: str | None = None,
    s3_region: str | None = None,
    s3_access_key_id: str | None = None,
    s3_secret_access_key: str | None = None,
    s3_session_token: str | None = None,
    loglevel: str = "INFO",
    log_stdout: bool = True,
    log_file: str | Path | None = None,
) -> None:
    """Export the raw data of the last computation to ``destination``.

    ``destination`` is a local directory path or an ``s3://bucket/prefix``
    URI. The raw files of each acquisition source (the ``raw/`` directories
    of steps 01, 02, 06, 08, 09 and 10) are exported in the canonical offline
    layout (``<destination>/insee/``, ``<destination>/laposte/``,
    ``<destination>/adminexpress/``, ``<destination>/overpass/``,
    ``<destination>/qlever/``, ``<destination>/openhistoricalmap/``,
    ``<destination>/geoboundaries/``), ready to be fed back to ``collect``
    through ``--offline-data-directory``. The QLever fallback responses of
    step 08 are exported under ``<destination>/qlever/``, apart from the
    Overpass ones. The run-derived caches of ``_derived_cache/`` (versioned
    geometry-checks metadata) are exported under ``<destination>/derived/``,
    so replacing the cache never drops them. Failed acquisitions are not
    exported: response manifests carrying a non-empty ``error`` field (and
    their paired raw response file) are left behind, so the cache never
    propagates a failure.
    Existing content at the destination is completely removed and replaced:
    the user is asked to confirm this removal unless ``force`` is set.
    Errors are raised as ``RuntimeError``; a declined confirmation raises
    ``typer.Abort``.
    """
    configure_logging(loglevel=loglevel, log_stdout=log_stdout, log_file=log_file)

    source = Path(working_directory)
    if not source.is_dir():
        raise RuntimeError(
            f"Working directory {source} does not exist or is not a directory"
        )
    source = source.resolve()

    files = _collect_raw_files(source)

    parsed_destination = parse_destination(
        destination,
        s3_endpoint_url=s3_endpoint_url,
        s3_region=s3_region,
        s3_access_key_id=s3_access_key_id,
        s3_secret_access_key=s3_secret_access_key,
        s3_session_token=s3_session_token,
    )
    if isinstance(parsed_destination, LocalDestination):
        _check_local_destination_safety(source, parsed_destination.path)

    logger.info(f"Caching the raw data of {source} to {parsed_destination.label()}")
    content = parsed_destination.content()
    if content is not None:
        if isinstance(parsed_destination, S3Destination) and (
            not parsed_destination.prefix
        ):
            logger.warning(
                f"The destination s3://{parsed_destination.bucket} targets the "
                "whole bucket: every object it holds would be deleted"
            )
        if force:
            logger.info(
                f"Removing the {content.file_count} existing file(s) "
                f"({format_size(content.total_bytes)}) from "
                f"{parsed_destination.label()} (--force)"
            )
        else:
            whole_bucket_warning = ""
            if isinstance(parsed_destination, S3Destination) and (
                not parsed_destination.prefix
            ):
                whole_bucket_warning = (
                    " WARNING: the destination is the whole bucket — every "
                    "object it holds would be deleted."
                )
            _confirm_replacement(
                parsed_destination,
                content,
                replace_with=f"replace it with the raw data of {source}",
                action="cache the raw data",
                extra_warning=whole_bucket_warning,
            )

    parsed_destination.clear()
    summary = parsed_destination.upload_files(files)
    logger.info(
        f"Cached {summary.file_count} raw file(s) "
        f"({format_size(summary.total_bytes)}) from {source} to "
        f"{parsed_destination.label()}"
    )


def restore_cache(
    source: str,
    target: str,
    force: bool = False,
    s3_endpoint_url: str | None = None,
    s3_region: str | None = None,
    s3_access_key_id: str | None = None,
    s3_secret_access_key: str | None = None,
    s3_session_token: str | None = None,
    loglevel: str = "INFO",
    log_stdout: bool = True,
    log_file: str | Path | None = None,
) -> None:
    """Restore a cached raw-data export into the local ``target`` directory.

    ``source`` is a local directory path or an ``s3://bucket/prefix`` URI
    (same S3 settings as :func:`cache_raw_data`). The cache tree is
    materialised below ``target``, so it can be fed back to ``collect``
    through ``--offline-data-directory``. Existing content at ``target`` is
    completely removed unless ``force`` is set; errors are raised as
    ``RuntimeError`` and a declined confirmation raises ``typer.Abort``.
    """
    configure_logging(loglevel=loglevel, log_stdout=log_stdout, log_file=log_file)

    parsed_source = parse_destination(
        source,
        s3_endpoint_url=s3_endpoint_url,
        s3_region=s3_region,
        s3_access_key_id=s3_access_key_id,
        s3_secret_access_key=s3_secret_access_key,
        s3_session_token=s3_session_token,
    )
    if isinstance(parsed_source, LocalDestination) and (
        not parsed_source.path.is_dir()
    ):
        raise RuntimeError(
            f"Cache source {parsed_source.path} does not exist or is not a directory"
        )
    content = parsed_source.content()
    if content is None:
        raise RuntimeError(
            f"The cache source {parsed_source.label()} is empty or does not "
            "exist: nothing to restore"
        )
    if isinstance(parsed_source, S3Destination) and not parsed_source.prefix:
        logger.warning(
            f"The source s3://{parsed_source.bucket} targets the whole bucket: "
            "every object it holds would be downloaded into the target"
        )

    target_destination = LocalDestination(Path(target).expanduser().resolve())
    if isinstance(parsed_source, LocalDestination):
        _check_local_destination_safety(
            parsed_source.path,
            target_destination.path,
            source_label="cache source",
            destination_label="Restore target",
        )

    logger.info(f"Restoring {parsed_source.label()} into {target_destination.label()}")
    target_content = target_destination.content()
    if target_content is not None:
        if force:
            logger.info(
                f"Removing the {target_content.file_count} existing file(s) "
                f"({format_size(target_content.total_bytes)}) from "
                f"{target_destination.label()} (--force)"
            )
        else:
            whole_bucket_warning = ""
            if isinstance(parsed_source, S3Destination) and (not parsed_source.prefix):
                whole_bucket_warning = (
                    " WARNING: the source is the whole bucket — every object "
                    "it holds would be downloaded into the target."
                )
            _confirm_replacement(
                target_destination,
                target_content,
                replace_with=(
                    f"replace it with the cached raw data {parsed_source.label()}"
                ),
                action="restore the cached raw data",
                extra_warning=whole_bucket_warning,
            )

    target_destination.clear()
    if isinstance(parsed_source, S3Destination):
        summary = parsed_source.download_to(target_destination.path)
    else:
        summary = copy_local_tree(parsed_source.path, target_destination.path)
    logger.info(
        f"Restored {summary.file_count} file(s) "
        f"({format_size(summary.total_bytes)}) from "
        f"{parsed_source.label()} to {target_destination.label()}"
    )
