import logging
import shutil
from pathlib import Path

import duckdb

from .acquisition.config import AcquisitionConfig, ErrorHandlerConfig
from .metadata import InfoCurrentStoredData
from .processings.adminexpress_geometry_merge import merge_adminexpress_geometry
from .processings.algeria_departments_geometries import (
    algeria_departments_geometries,
)
from .processings.communes_typology import typologize_communes
from .processings.download_adminexpress_data import download_adminexpress_data
from .processings.download_cog_data import download_cog_data
from .processings.download_geoboundaries_data import download_geoboundaries_data
from .processings.download_laposte_data import download_laposte_data
from .processings.foreign_territories_geometries import (
    foreign_territories_geometries,
)
from .processings.former_colonies_geometries import (
    former_colonies_geometries,
)
from .processings.historical_geometries_merge import merge_historical_geometries
from .processings.merge_external_approx_geometries import (
    merge_external_approx_geometries,
)
from .processings.metropolitan_france_dummy_correction import (
    correct_metropolitan_france_dummy,
)
from .processings.morocco_protectorate_geometries import (
    morocco_protectorate_geometries,
)
from .processings.osm_geometry_merge import merge_osm_geometry
from .processings.postal_codes_merge import merge_postal_codes
from .processings.tunisia_protectorate_geometries import (
    tunisia_protectorate_geometries,
)
from .utils.duckdb import init_duckdb_connection
from .utils.logging import configure_logging
from .utils.offline import SOURCE_STEP_RAW_DIRS

logger = logging.getLogger(__name__)


def _close_duckdb_connection(duckdb_connection: duckdb.DuckDBPyConnection) -> None:
    """Close the DuckDB connection, logging any error instead of raising it.

    Used on error-handling paths so that a failure while closing the
    connection never masks the original exception.
    """
    try:
        duckdb_connection.close()
    except duckdb.Error as e:
        logger.error(f"Failed to close DuckDB connection: {e}")


_KNOWN_OFFLINE_SOURCES = (
    "insee",
    "laposte",
    "adminexpress",
    "overpass",
    "geoboundaries",
)


def _resolve_offline_raw_dir(base_dir: Path, source: str) -> Path:
    """Resolve the raw directory of ``source`` within an offline data
    directory, accepting both layouts:

    1. the canonical offline layout ``<dir>/<source>/`` (takes precedence,
       so pre-cache offline directories keep working),
    2. the pipeline layout ``<dir>/<NN>_processing/raw/`` (the working
       directory shape, as archived by the ``cache`` command).

    Falls back to the canonical candidate so a missing-file error mentions
    the expected offline path.
    """
    canonical = base_dir / source
    if canonical.is_dir():
        return canonical
    step_raw = base_dir / SOURCE_STEP_RAW_DIRS[source]
    if step_raw.is_dir():
        logger.info(
            f"Source {source}: reading raw files from the pipeline layout {step_raw}"
        )
        return step_raw
    return canonical


def _parse_offline_sources(
    offline: bool,
    offline_sources: str | None,
    overpass_cache_first: bool = False,
    geoboundaries_cache_first: bool = False,
) -> set[str]:
    """Resolve which acquisition sources are read offline.

    `--offline` means all sources; `--offline-sources` selects a
    comma-separated subset of them (e.g. "adminexpress" or "insee,laposte").
    The cache-first flags only relax the wiring of their own step (the
    source stays declared offline so that --offline-data-directory is
    honored) and contradict an explicit entry for their source in
    --offline-sources.
    """
    if offline and offline_sources is not None:
        raise ValueError("--offline and --offline-sources are mutually exclusive")
    if offline:
        return set(_KNOWN_OFFLINE_SOURCES)
    if offline_sources is None:
        return set()
    sources = {s.strip().lower() for s in offline_sources.split(",") if s.strip()}
    unknown = sources - set(_KNOWN_OFFLINE_SOURCES)
    if unknown:
        raise ValueError(
            f"Unknown sources in --offline-sources: {sorted(unknown)}. "
            f"Expected a comma-separated subset of: {', '.join(_KNOWN_OFFLINE_SOURCES)}"
        )
    if overpass_cache_first and "overpass" in sources:
        raise ValueError(
            "--overpass-cache-first contradicts 'overpass' in --offline-sources: "
            "the source cannot be declared strictly offline and cache-first at "
            "the same time; remove one of the two"
        )
    if geoboundaries_cache_first and "geoboundaries" in sources:
        raise ValueError(
            "--geoboundaries-cache-first contradicts 'geoboundaries' in "
            "--offline-sources: the source cannot be declared strictly "
            "offline and cache-first at the same time; remove one of the two"
        )
    return sources


def collect_geo_data(
    acquisition_config_file: None | str | Path = None,
    exceptions_handler_config_file: None | str | Path = None,
    working_directory: None | str | Path = None,
    overwrite_working_directory: bool = False,
    offline: bool = False,
    offline_data_directory: None | str | Path = None,
    offline_sources: str | None = None,
    overpass_cache_first: bool = False,
    geoboundaries_cache_first: bool = False,
    threads: int = 1,
    duckdb_extension_directory: str | None = None,
    duckdb_memory_limit: str = "10GB",
    duckdb_max_temp_directory_size: str = "50GB",
    loglevel: str = "INFO",
    log_stdout: bool = True,
    log_file: None | str | Path = None,
):

    # Configure logging
    configure_logging(loglevel=loglevel, log_stdout=log_stdout, log_file=log_file)

    # Set up offline mode (per source: raw files are provided instead of downloaded)
    active_offline_sources = _parse_offline_sources(
        offline=offline,
        offline_sources=offline_sources,
        overpass_cache_first=overpass_cache_first,
        geoboundaries_cache_first=geoboundaries_cache_first,
    )
    offline_data_directory_path: Path | None = None
    if active_offline_sources and offline_data_directory is None:
        raise ValueError(
            "Offline mode (--offline or --offline-sources) requires "
            "--offline-data-directory with the pre-downloaded raw files"
        )
    if overpass_cache_first and offline_data_directory is None:
        raise ValueError(
            "--overpass-cache-first requires --offline-data-directory: the "
            "cache-first mode reads the Overpass responses from "
            "<dir>/overpass/ and falls back to the network for the missing ones"
        )
    if geoboundaries_cache_first and offline_data_directory is None:
        raise ValueError(
            "--geoboundaries-cache-first requires --offline-data-directory: the "
            "cache-first mode reads the geoBoundaries raw files from "
            "<dir>/geoboundaries/ and falls back to the network for the "
            "missing ones"
        )
    if (
        offline_data_directory is not None
        and not active_offline_sources
        and not overpass_cache_first
        and not geoboundaries_cache_first
    ):
        raise ValueError(
            "--offline-data-directory requires --offline, --offline-sources, "
            "--overpass-cache-first or --geoboundaries-cache-first"
        )
    if offline_data_directory is not None:
        if isinstance(offline_data_directory, str):
            offline_data_directory_path = Path(offline_data_directory)
        else:
            offline_data_directory_path = offline_data_directory
        if not offline_data_directory_path.is_dir():
            raise ValueError(
                f"Offline data directory {offline_data_directory_path} does not exist"
            )
        offline_data_directory_path = offline_data_directory_path.resolve()
        if active_offline_sources:
            # With a cache-first flag, the relaxed source is no longer
            # strictly offline (the network fills the gaps): keep it out of
            # the "no download" message, the cache-first message covers it.
            relaxed_sources = set()
            if overpass_cache_first:
                relaxed_sources.add("overpass")
            if geoboundaries_cache_first:
                relaxed_sources.add("geoboundaries")
            strict_sources = sorted(active_offline_sources - relaxed_sources)
            logger.info(
                f"Offline sources {strict_sources}: raw files are read from "
                f"{offline_data_directory_path} (layout: <dir>/<source>/ or "
                "<dir>/<NN>_processing/raw/, i.e. also a previous working "
                "directory); "
                "no download will be attempted for these sources"
            )
        if overpass_cache_first:
            logger.info(
                "Overpass cache-first: the step 08 Overpass responses are read "
                f"from {offline_data_directory_path / 'overpass'} when present "
                "(then from the step cache) and queried online when missing"
            )
        if geoboundaries_cache_first:
            logger.info(
                "geoBoundaries cache-first: the step 10 raw files are read "
                f"from {offline_data_directory_path / 'geoboundaries'} when "
                "present (then from the step cache) and downloaded when missing"
            )

    # Set up working directory
    logger.info("Setting up working directory")
    working_directory_path = Path(".")
    if working_directory is None:
        working_directory_path = Path.cwd() / "output"
    elif isinstance(working_directory, str):
        working_directory_path = Path(working_directory)
    else:
        working_directory_path = working_directory
    logger.info(f"Working directory: {working_directory_path}")

    if working_directory_path.exists():
        if not overwrite_working_directory:
            raise RuntimeError(
                f"Working directory {working_directory_path} already exists."
            )
        try:
            shutil.rmtree(working_directory_path)
        except Exception as e:
            raise RuntimeError(
                f"Failed to remove working directory {working_directory_path}"
            ) from e

    working_directory_path.mkdir(parents=True, exist_ok=True)

    # Set up DuckDB
    duckdb_connection = init_duckdb_connection(
        extension_directory=duckdb_extension_directory,
        threads=threads,
        memory_limit=duckdb_memory_limit,
        max_temp_directory_size=duckdb_max_temp_directory_size,
        temp_directory_duckdb=working_directory_path,
    )

    # Set up acquisition config
    if acquisition_config_file is None:
        acquisition_config = AcquisitionConfig()
    else:
        logger.info(f"Loading acquisition config from {acquisition_config_file}")
        acquisition_config = AcquisitionConfig.from_file(acquisition_config_file)

    if exceptions_handler_config_file is None:
        exceptions_handler_config = ErrorHandlerConfig()
    else:
        logger.info(
            f"Loading exceptions handler config from {exceptions_handler_config_file}"
        )
        exceptions_handler_config = ErrorHandlerConfig.from_file(
            exceptions_handler_config_file
        )

    current_stored_data = InfoCurrentStoredData()

    def _offline_raw_dir(source: str) -> Path | None:
        """Raw directory of an offline source within the offline data
        directory, in either layout: ``<dir>/<source>/`` (canonical, named
        after the source) or ``<dir>/<NN>_processing/raw/`` (pipeline layout,
        as archived by the ``cache`` command)."""
        if offline_data_directory_path is None or source not in active_offline_sources:
            return None
        return _resolve_offline_raw_dir(offline_data_directory_path, source)

    # Download COG data
    try:
        download_cog_data(
            acquisition_config=acquisition_config,
            exceptions_handler_config=exceptions_handler_config,
            duckdb_conn=duckdb_connection,
            output_dir=working_directory_path / "01_processing",
            current_stored_data=current_stored_data,
            offline_raw_dir=_offline_raw_dir("insee"),
        )
    except Exception as e:
        _close_duckdb_connection(duckdb_connection)
        logger.error(f"Failed to download COG data: {e}")
        raise RuntimeError(f"Failed to download COG data: {e}") from e

    try:
        download_laposte_data(
            acquisition_config=acquisition_config,
            exceptions_handler_config=exceptions_handler_config,
            duckdb_conn=duckdb_connection,
            output_dir=working_directory_path / "02_processing",
            current_stored_data=current_stored_data,
            offline_raw_dir=_offline_raw_dir("laposte"),
        )
    except Exception as e:
        _close_duckdb_connection(duckdb_connection)
        logger.error(f"Failed to download LaPoste data: {e}")
        raise RuntimeError(f"Failed to download LaPoste data: {e}") from e

    try:
        correct_metropolitan_france_dummy(
            duckdb_connection=duckdb_connection,
            current_stored_data=current_stored_data,
            output_dir=working_directory_path / "03_processing",
        )
    except Exception as e:
        _close_duckdb_connection(duckdb_connection)
        logger.error("Failed to correct Metropolitan France dummy variable")
        raise RuntimeError(
            f"Failed to correct Metropolitan France dummy variable: {e}"
        ) from e

    try:
        typologize_communes(
            duckdb_connection=duckdb_connection,
            current_stored_data=current_stored_data,
            output_dir=working_directory_path / "04_processing",
        )
    except Exception as e:
        _close_duckdb_connection(duckdb_connection)
        logger.error("Failed to typologize communes location")
        raise RuntimeError(f"Failed to typologize communes location: {e}") from e

    try:
        merge_postal_codes(
            duckdb_connection=duckdb_connection,
            current_stored_data=current_stored_data,
            output_dir=working_directory_path / "05_processing",
        )
    except Exception as e:
        _close_duckdb_connection(duckdb_connection)
        logger.error("Failed to merge postal codes")
        raise RuntimeError(f"Failed to merge postal codes: {e}") from e

    try:
        download_adminexpress_data(
            acquisition_config=acquisition_config,
            exceptions_handler_config=exceptions_handler_config,
            duckdb_conn=duckdb_connection,
            output_dir=working_directory_path / "06_processing",
            current_stored_data=current_stored_data,
            offline_raw_dir=_offline_raw_dir("adminexpress"),
        )
    except Exception as e:
        _close_duckdb_connection(duckdb_connection)
        logger.error("Failed to download Admin Express COG data")
        raise RuntimeError(f"Failed to download Admin Express COG data: {e}") from e

    try:
        merge_adminexpress_geometry(
            duckdb_connection=duckdb_connection,
            current_stored_data=current_stored_data,
            output_dir=working_directory_path / "07_processing",
        )
    except Exception as e:
        _close_duckdb_connection(duckdb_connection)
        logger.error("Failed to merge Admin Express COG geometries")
        raise RuntimeError(f"Failed to merge Admin Express COG geometries: {e}") from e

    # Step 08 Overpass behaviour: strictly offline when the source is declared
    # offline (no network call at all — relaxed by --overpass-cache-first),
    # cache-first when --overpass-cache-first is set (the provided responses
    # are preferred, the network fills the gaps), fully online otherwise.
    overpass_strict_offline = "overpass" in active_offline_sources
    overpass_offline_raw_dir: Path | None = None
    if offline_data_directory_path is not None and (
        overpass_strict_offline or overpass_cache_first
    ):
        overpass_offline_raw_dir = _resolve_offline_raw_dir(
            offline_data_directory_path, "overpass"
        )

    try:
        merge_osm_geometry(
            duckdb_connection=duckdb_connection,
            acquisition_config=acquisition_config,
            current_stored_data=current_stored_data,
            output_dir=working_directory_path / "08_processing",
            offline=overpass_strict_offline and not overpass_cache_first,
            offline_raw_dir=overpass_offline_raw_dir,
        )
    except Exception as e:
        _close_duckdb_connection(duckdb_connection)
        logger.error("Failed to merge OpenStreetMap geometries")
        raise RuntimeError(f"Failed to merge OpenStreetMap geometries: {e}") from e

    try:
        merge_historical_geometries(
            duckdb_connection=duckdb_connection,
            current_stored_data=current_stored_data,
            output_dir=working_directory_path / "09_processing",
        )
    except Exception as e:
        _close_duckdb_connection(duckdb_connection)
        logger.error("Failed to deduce the historical geometries")
        raise RuntimeError(f"Failed to deduce the historical geometries: {e}") from e

    # Steps 10 to 16 never fail the run: the geoBoundaries download (the
    # shared acquisition step), the approximate partitions of the Morocco
    # and Tunisia protectorates (1943-1956), of the four French departments
    # of Algeria (1943-1962), of the 33 former French colonies and
    # concessions (1943-2007) and of the foreign countries and territories
    # of the ``pays`` / ``territoires`` registries (1943-present) are add-on
    # deliverables — an error here is logged and the pipeline still completes
    # (the connection is closed normally below). The partitions run in
    # separate blocks: a failure in one does not skip the others. Steps 11
    # to 15 produce the partitions, step 16 then merges whichever
    # backfillable partitions are registered into the chain tables (a
    # period-aware backfill of their NULL historical geometries); it is
    # likewise an add-on that never fails the run and leaves the registry
    # intact on error. The step numbering follows the execution order — the
    # merge is always the last step, pushed down a rank whenever a new
    # partition is inserted before it.
    # Step 10 geoBoundaries behaviour: strictly offline when the source is
    # declared offline (no download at all — relaxed by
    # --geoboundaries-cache-first), cache-first when that flag is set (the
    # provided files are preferred, the network fills the gaps), fully
    # online otherwise.
    geoboundaries_strict_offline = "geoboundaries" in active_offline_sources
    geoboundaries_offline_raw_dir: Path | None = None
    if offline_data_directory_path is not None and (
        geoboundaries_strict_offline or geoboundaries_cache_first
    ):
        geoboundaries_offline_raw_dir = _resolve_offline_raw_dir(
            offline_data_directory_path, "geoboundaries"
        )

    try:
        download_geoboundaries_data(
            acquisition_config=acquisition_config,
            duckdb_conn=duckdb_connection,
            output_dir=working_directory_path / "10_processing",
            current_stored_data=current_stored_data,
            offline_raw_dir=geoboundaries_offline_raw_dir,
            cache_first=geoboundaries_cache_first,
        )
        morocco_protectorate_geometries(
            duckdb_connection=duckdb_connection,
            current_stored_data=current_stored_data,
            output_dir=working_directory_path / "11_processing",
        )
    except Exception as e:  # noqa: BLE001
        logger.error(f"Failed to build the Morocco protectorate geometries: {e}")

    try:
        tunisia_protectorate_geometries(
            duckdb_connection=duckdb_connection,
            current_stored_data=current_stored_data,
            output_dir=working_directory_path / "12_processing",
        )
    except Exception as e:  # noqa: BLE001
        logger.error(f"Failed to build the Tunisia protectorate geometries: {e}")

    try:
        algeria_departments_geometries(
            duckdb_connection=duckdb_connection,
            current_stored_data=current_stored_data,
            output_dir=working_directory_path / "13_processing",
        )
    except Exception as e:  # noqa: BLE001
        logger.error(f"Failed to build the Algeria departments geometries: {e}")

    # Step 14 builds the former-colonies partition (the 33 historical rows
    # of collectivites_outremer left without geometry), step 16 backfills it.
    try:
        former_colonies_geometries(
            duckdb_connection=duckdb_connection,
            current_stored_data=current_stored_data,
            output_dir=working_directory_path / "14_processing",
        )
    except Exception as e:  # noqa: BLE001
        logger.error(f"Failed to build the former-colonies geometries: {e}")

    # Step 15 builds the foreign-territories partition (the contours of the
    # 508 ``pays`` + ``territoires`` COG rows): a standalone deliverable —
    # the identity registries carry no geometry column, so the partition is
    # not backfilled by the merge step.
    try:
        foreign_territories_geometries(
            duckdb_connection=duckdb_connection,
            current_stored_data=current_stored_data,
            output_dir=working_directory_path / "15_processing",
        )
    except Exception as e:  # noqa: BLE001
        logger.error(f"Failed to build the foreign-territories geometries: {e}")

    try:
        merge_external_approx_geometries(
            duckdb_connection=duckdb_connection,
            current_stored_data=current_stored_data,
            output_dir=working_directory_path / "16_processing",
        )
    except Exception as e:  # noqa: BLE001
        logger.error(
            f"Failed to merge the external approximate geometries into the chain: {e}"
        )

    try:
        duckdb_connection.close()
    except duckdb.Error as e:
        logger.error(f"Failed to close DuckDB connection: {e}")
        raise RuntimeError(f"Failed to close DuckDB connection: {e}") from e
