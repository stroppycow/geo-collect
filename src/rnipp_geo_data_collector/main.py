import json
import logging
import shutil
from pathlib import Path

import duckdb

from .acquisition.config import AcquisitionConfig, ErrorHandlerConfig
from .contours.entities import CHAIN_REGISTRY_KEYS, IDENTITY_REGISTRY_KEYS
from .contours.geometry_checks import (
    GEOMETRY_CHECKS_CACHE_SUBDIR,
    preload_geometry_check_cache,
    save_geometry_check_cache,
)
from .contours.history import build_historical_contour_proposals
from .contours.materialize import materialize_validated_contours
from .contours.model import DEFAULT_RULES_VERSION, file_hash, stable_hash
from .contours.resolution import resolve_contour_candidates
from .metadata import InfoCurrentStoredData
from .processings.adminexpress_geometry_merge import merge_adminexpress_geometry
from .processings.algeria_departments_geometries import (
    algeria_departments_geometries,
)
from .processings.cadastre_contours import CadastreSections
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
from .processings.french_commune_candidates import build_french_commune_candidates
from .processings.metropolitan_france_dummy_correction import (
    correct_metropolitan_france_dummy,
)
from .processings.morocco_protectorate_geometries import (
    morocco_protectorate_geometries,
)
from .processings.openhistoricalmap_candidates import acquire_ohm_candidates
from .processings.osm_candidates import acquire_osm_candidates
from .processings.postal_codes_merge import merge_postal_codes
from .processings.recursive_commune_contours import build_recursive_commune_contours
from .processings.tunisia_protectorate_geometries import (
    tunisia_protectorate_geometries,
)
from .processings.wikidata_places import WikidataPlaces
from .utils.duckdb import init_duckdb_connection
from .utils.logging import configure_logging
from .utils.offline import (
    DERIVED_CACHE_EXPORT_DIR,
    DERIVED_CACHE_SUBDIR,
    SOURCE_STEP_RAW_DIRS,
)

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
    "openhistoricalmap",
    "geoboundaries",
    "cadastre",
    "wikidata",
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


def _resolve_qlever_offline_raw_dir(
    base_dir: Path,
    legacy_raw_dir: Path | None = None,
) -> Path:
    """Resolve the QLever cache directory within an offline data directory.

    The ``cache`` command exports the QLever fallback responses under
    ``<dir>/qlever/`` (separated from the Overpass ones).  Older caches and
    previous working directories hold them with the Overpass responses
    (``<dir>/overpass/`` or ``<dir>/08_processing/raw/``); both remain
    accepted.  The canonical directory takes precedence, then the pipeline
    layout, then the already-resolved Overpass directory (legacy cache).
    """
    canonical = base_dir / "qlever"
    if canonical.is_dir():
        return canonical
    step_raw = base_dir / SOURCE_STEP_RAW_DIRS["overpass"]
    if step_raw.is_dir():
        logger.info(
            "QLever cache: reading cached QLever responses from the pipeline "
            f"layout {step_raw}"
        )
        return step_raw
    if legacy_raw_dir is not None:
        return legacy_raw_dir
    return canonical


def _parse_offline_sources(
    offline: bool,
    offline_sources: str | None,
    overpass_cache_first: bool = False,
    qlever_cache_first: bool = False,
    geoboundaries_cache_first: bool = False,
    ohm_cache_first: bool = False,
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
    if qlever_cache_first and "overpass" in sources:
        raise ValueError(
            "--qlever-cache-first contradicts 'overpass' in --offline-sources: "
            "the source cannot be declared strictly offline and cache-first at "
            "the same time; remove one of the two"
        )
    if geoboundaries_cache_first and "geoboundaries" in sources:
        raise ValueError(
            "--geoboundaries-cache-first contradicts 'geoboundaries' in "
            "--offline-sources: the source cannot be declared strictly "
            "offline and cache-first at the same time; remove one of the two"
        )
    if ohm_cache_first and "openhistoricalmap" in sources:
        raise ValueError(
            "--ohm-cache-first contradicts 'openhistoricalmap' in "
            "--offline-sources: the source cannot be strictly offline and "
            "cache-first at the same time; remove one of the two"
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
    qlever_cache_first: bool = False,
    overpass_retry_failed: bool = False,
    geoboundaries_cache_first: bool = False,
    ohm_cache_first: bool = False,
    contour_review_file: None | str | Path = None,
    contour_rules_version: str = DEFAULT_RULES_VERSION,
    previous_manifest_file: None | str | Path = None,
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

    previous_manifest = None
    if previous_manifest_file is not None:
        with Path(previous_manifest_file).open(encoding="utf-8") as stream:
            previous_manifest = json.load(stream)
        logger.info(f"Loading previous contour manifest from {previous_manifest_file}")

    # Set up offline mode (per source: raw files are provided instead of downloaded)
    active_offline_sources = _parse_offline_sources(
        offline=offline,
        offline_sources=offline_sources,
        overpass_cache_first=overpass_cache_first,
        qlever_cache_first=qlever_cache_first,
        geoboundaries_cache_first=geoboundaries_cache_first,
        ohm_cache_first=ohm_cache_first,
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
    if qlever_cache_first and offline_data_directory is None:
        raise ValueError(
            "--qlever-cache-first requires --offline-data-directory: the "
            "cache-first mode reads the cached QLever responses from "
            "<dir>/overpass/ (the cache command exports them together with "
            "the Overpass ones) and follows the usual acquisition pipeline "
            "for the missing ones"
        )
    if geoboundaries_cache_first and offline_data_directory is None:
        raise ValueError(
            "--geoboundaries-cache-first requires --offline-data-directory: the "
            "cache-first mode reads the geoBoundaries raw files from "
            "<dir>/geoboundaries/ and falls back to the network for the "
            "missing ones"
        )
    if ohm_cache_first and offline_data_directory is None:
        raise ValueError(
            "--ohm-cache-first requires --offline-data-directory: the "
            "cache-first mode reads OHM responses from <dir>/openhistoricalmap/ "
            "and falls back to the network for missing ones"
        )
    if (
        offline_data_directory is not None
        and not active_offline_sources
        and not overpass_cache_first
        and not qlever_cache_first
        and not geoboundaries_cache_first
        and not ohm_cache_first
    ):
        raise ValueError(
            "--offline-data-directory requires --offline, --offline-sources, "
            "--overpass-cache-first, --qlever-cache-first, --ohm-cache-first or "
            "--geoboundaries-cache-first"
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
            if overpass_cache_first or qlever_cache_first:
                relaxed_sources.add("overpass")
            if geoboundaries_cache_first:
                relaxed_sources.add("geoboundaries")
            if ohm_cache_first:
                relaxed_sources.add("openhistoricalmap")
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
        if qlever_cache_first:
            logger.info(
                "QLever cache-first: the step 08/09 OSM requests consult the "
                "Overpass cache first, then the cached QLever responses from "
                f"{offline_data_directory_path / 'qlever'} when present "
                "(older caches keep them under <dir>/overpass/, then from the "
                "step cache), and follow the usual acquisition pipeline "
                "(Overpass online, QLever fallback) when missing"
            )
        if geoboundaries_cache_first:
            logger.info(
                "geoBoundaries cache-first: the step 10 raw files are read "
                f"from {offline_data_directory_path / 'geoboundaries'} when "
                "present (then from the step cache) and downloaded when missing"
            )
        if ohm_cache_first:
            logger.info(
                "OHM cache-first: the step 09 responses are read from "
                f"{offline_data_directory_path / 'openhistoricalmap'} when present "
                "(then from the step cache) and queried online when missing"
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
        allow_extension_install=not active_offline_sources,
    )

    # Set up acquisition config
    if acquisition_config_file is None:
        acquisition_config = AcquisitionConfig()
    else:
        logger.info(f"Loading acquisition config from {acquisition_config_file}")
        acquisition_config = AcquisitionConfig.from_file(acquisition_config_file)

    if qlever_cache_first and not acquisition_config.qlever.enabled:
        raise ValueError(
            "--qlever-cache-first requires the QLever fallback to be enabled "
            "(qlever.enabled: true in the acquisition config)"
        )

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

    # Preserve the enriched COG inputs before Admin Express replaces the
    # public registry entries.  Annual reruns must not treat final contours as
    # new acquisition inputs.
    for registry_key in (*CHAIN_REGISTRY_KEYS, *IDENTITY_REGISTRY_KEYS):
        current_stored_data.add_data(
            key=f"cog_input_{registry_key}",
            value=current_stored_data.get_data(key=registry_key),
        )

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

    for registry_key in CHAIN_REGISTRY_KEYS:
        current_stored_data.add_data(
            key=f"cog_step07_{registry_key}",
            value=current_stored_data.get_data(key=registry_key),
        )

    # Steps 08 and 09 acquire candidates only.  Neither step writes a final
    # COG geometry; resolution is deliberately deferred to step 16.
    overpass_strict_offline = "overpass" in active_offline_sources
    overpass_offline_raw_dir: Path | None = None
    if offline_data_directory_path is not None and (
        overpass_strict_offline or overpass_cache_first or qlever_cache_first
    ):
        overpass_offline_raw_dir = _resolve_offline_raw_dir(
            offline_data_directory_path, "overpass"
        )
    qlever_offline_raw_dir: Path | None = None
    if offline_data_directory_path is not None and qlever_cache_first:
        qlever_offline_raw_dir = _resolve_qlever_offline_raw_dir(
            offline_data_directory_path, overpass_offline_raw_dir
        )
    try:
        acquire_osm_candidates(
            duckdb_connection=duckdb_connection,
            acquisition_config=acquisition_config,
            current_stored_data=current_stored_data,
            output_dir=working_directory_path / "08_processing",
            offline=overpass_strict_offline
            and not overpass_cache_first
            and not qlever_cache_first,
            offline_raw_dir=overpass_offline_raw_dir,
            cache_first=overpass_cache_first,
            qlever_cache_first=qlever_cache_first,
            qlever_offline_raw_dir=qlever_offline_raw_dir,
            retry_failed_errors=overpass_retry_failed,
        )
    except Exception as e:
        _close_duckdb_connection(duckdb_connection)
        logger.error(f"Failed to acquire OSM contour candidates: {e}")
        raise RuntimeError(f"Failed to acquire OSM contour candidates: {e}") from e

    ohm_strict_offline = "openhistoricalmap" in active_offline_sources
    ohm_offline_raw_dir: Path | None = None
    if offline_data_directory_path is not None and (
        ohm_strict_offline or ohm_cache_first
    ):
        ohm_offline_raw_dir = _resolve_offline_raw_dir(
            offline_data_directory_path, "openhistoricalmap"
        )
    try:
        acquire_ohm_candidates(
            duckdb_connection=duckdb_connection,
            acquisition_config=acquisition_config,
            current_stored_data=current_stored_data,
            output_dir=working_directory_path / "09_processing",
            offline=ohm_strict_offline and not ohm_cache_first,
            offline_raw_dir=ohm_offline_raw_dir,
        )
    except Exception as e:
        _close_duckdb_connection(duckdb_connection)
        logger.error(f"Failed to acquire OHM contour candidates: {e}")
        raise RuntimeError(f"Failed to acquire OHM contour candidates: {e}") from e

    # Always cache-first: supplied directory, step cache, then the network
    # unless the source is declared offline.
    cadastre_sections: CadastreSections | None = None
    if acquisition_config.cadastre.enabled:
        cadastre_sections = CadastreSections(
            acquisition_config.cadastre,
            working_directory_path / SOURCE_STEP_RAW_DIRS["cadastre"],
            supplied_dir=(
                _resolve_offline_raw_dir(offline_data_directory_path, "cadastre")
                if offline_data_directory_path is not None
                else None
            ),
            offline="cadastre" in active_offline_sources,
        )
    wikidata_places: WikidataPlaces | None = None
    if acquisition_config.wikidata.enabled:
        wikidata_places = WikidataPlaces(
            acquisition_config.wikidata,
            working_directory_path / SOURCE_STEP_RAW_DIRS["wikidata"],
            supplied_dir=(
                _resolve_offline_raw_dir(offline_data_directory_path, "wikidata")
                if offline_data_directory_path is not None
                else None
            ),
            offline="wikidata" in active_offline_sources,
        )

    try:
        build_french_commune_candidates(
            duckdb_connection=duckdb_connection,
            current_stored_data=current_stored_data,
            output_dir=working_directory_path / "09_processing",
            acquisition_config=acquisition_config,
            offline=overpass_strict_offline
            and not overpass_cache_first
            and not qlever_cache_first,
            offline_raw_dir=overpass_offline_raw_dir,
            cache_first=overpass_cache_first,
            qlever_cache_first=qlever_cache_first,
            qlever_offline_raw_dir=qlever_offline_raw_dir,
            retry_failed_errors=overpass_retry_failed,
            cadastre_sections=cadastre_sections,
            wikidata_places=wikidata_places,
        )
    except Exception as e:
        _close_duckdb_connection(duckdb_connection)
        logger.error(f"Failed to build French commune candidates: {e}")
        raise RuntimeError(f"Failed to build French commune candidates: {e}") from e

    # Steps 10–15 are migration inputs and approximate candidate partitions.
    # They remain add-ons: a failure in one does not hide the other candidates.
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
    except Exception as e:  # noqa: BLE001
        logger.error(f"Failed to acquire geoBoundaries candidates: {e}")

    try:
        morocco_protectorate_geometries(
            duckdb_connection=duckdb_connection,
            current_stored_data=current_stored_data,
            output_dir=working_directory_path / "11_processing",
        )
    except Exception as e:  # noqa: BLE001
        logger.error(f"Failed to build the Morocco protectorate candidates: {e}")

    try:
        tunisia_protectorate_geometries(
            duckdb_connection=duckdb_connection,
            current_stored_data=current_stored_data,
            output_dir=working_directory_path / "12_processing",
        )
    except Exception as e:  # noqa: BLE001
        logger.error(f"Failed to build the Tunisia protectorate candidates: {e}")

    try:
        algeria_departments_geometries(
            duckdb_connection=duckdb_connection,
            current_stored_data=current_stored_data,
            output_dir=working_directory_path / "13_processing",
        )
    except Exception as e:  # noqa: BLE001
        logger.error(f"Failed to build the Algeria department candidates: {e}")

    try:
        former_colonies_geometries(
            duckdb_connection=duckdb_connection,
            current_stored_data=current_stored_data,
            output_dir=working_directory_path / "14_processing",
        )
    except Exception as e:  # noqa: BLE001
        logger.error(f"Failed to build the former-colonies candidates: {e}")

    try:
        foreign_territories_geometries(
            duckdb_connection=duckdb_connection,
            current_stored_data=current_stored_data,
            output_dir=working_directory_path / "15_processing",
        )
    except Exception as e:  # noqa: BLE001
        logger.error(f"Failed to build the foreign-territories candidates: {e}")

    # The derived geometry-checks cache is read-only input for the contour
    # steps: a missing, stale or corrupt cache is simply recomputed (never
    # an error, even in strict offline mode).  The cache updated by this run
    # is exported below the working directory for the ``cache`` command.
    if offline_data_directory_path is not None:
        preload_geometry_check_cache(
            duckdb_connection,
            offline_data_directory_path
            / DERIVED_CACHE_EXPORT_DIR
            / GEOMETRY_CHECKS_CACHE_SUBDIR,
        )

    # Step 09b — recursive Voronoi orchestration (rule R4).  It closes the
    # deterministic rules in memory, acquires the OSM seeds for the remaining
    # historical fusions and exports rule candidates for step 16.  It is an
    # add-on like steps 10-15: a failure leaves the affected plans in the
    # step-16 review queue instead of hiding every other candidate.
    try:
        build_recursive_commune_contours(
            duckdb_connection=duckdb_connection,
            current_stored_data=current_stored_data,
            output_dir=working_directory_path / "09_processing",
            acquisition_config=acquisition_config,
            offline=overpass_strict_offline
            and not overpass_cache_first
            and not qlever_cache_first,
            offline_raw_dir=overpass_offline_raw_dir,
            cache_first=overpass_cache_first,
            qlever_cache_first=qlever_cache_first,
            qlever_offline_raw_dir=qlever_offline_raw_dir,
            retry_failed_errors=overpass_retry_failed,
            review_file=contour_review_file,
            rules_version=contour_rules_version,
            previous_manifest=previous_manifest,
            cadastre_sections=cadastre_sections,
            wikidata_places=wikidata_places,
        )
    except Exception as e:  # noqa: BLE001
        logger.error(f"Failed to build recursive commune contours: {e}")

    # Step 16 is the network-free resolution boundary.  It writes all
    # candidates, assignments, provenance and the initial review queue.
    try:
        resolve_contour_candidates(
            duckdb_connection=duckdb_connection,
            current_stored_data=current_stored_data,
            output_dir=working_directory_path / "16_processing",
            review_file=contour_review_file,
            rules_version=contour_rules_version,
            previous_manifest=previous_manifest,
        )
    except Exception as e:
        _close_duckdb_connection(duckdb_connection)
        logger.error(f"Failed to resolve contour candidates: {e}")
        raise RuntimeError(f"Failed to resolve contour candidates: {e}") from e

    # Step 17 builds proposals for the remaining unresolved historical
    # frontiers. Qualified continuity/union/difference deductions have already
    # been resolved in step 16; human review is external between steps 17 and 18.
    try:
        build_historical_contour_proposals(
            duckdb_connection=duckdb_connection,
            current_stored_data=current_stored_data,
            output_dir=working_directory_path / "17_processing",
            rules_version=contour_rules_version,
        )
    except Exception as e:
        _close_duckdb_connection(duckdb_connection)
        logger.error(f"Failed to build historical contour proposals: {e}")
        raise RuntimeError(f"Failed to build historical contour proposals: {e}") from e

    # Step 18 applies only valid automatic assignments and exact, versioned
    # human decisions.  It is replayable offline with the same cache/sidecar.
    try:
        config_hashes = {}
        if acquisition_config_file is not None:
            config_hashes["acquisition_config"] = file_hash(acquisition_config_file)
        if exceptions_handler_config_file is not None:
            config_hashes["exceptions_handler_config"] = file_hash(
                exceptions_handler_config_file
            )
        config_hashes["acquisition_config_canonical"] = stable_hash(
            acquisition_config.model_dump(mode="json")
        )
        config_hashes["exceptions_handler_config_canonical"] = stable_hash(
            exceptions_handler_config.model_dump(mode="json")
        )
        if previous_manifest_file is not None:
            config_hashes["previous_manifest"] = file_hash(previous_manifest_file)
        materialize_validated_contours(
            duckdb_connection=duckdb_connection,
            current_stored_data=current_stored_data,
            output_dir=working_directory_path / "18_processing",
            review_file=contour_review_file,
            rules_version=contour_rules_version,
            previous_manifest=previous_manifest,
            config_hashes=config_hashes,
        )
    except Exception as e:
        _close_duckdb_connection(duckdb_connection)
        logger.error(f"Failed to materialize validated contours: {e}")
        raise RuntimeError(f"Failed to materialize validated contours: {e}") from e

    # Export the geometry-checks cache of this run for the ``cache`` command,
    # which archives it under <cache>/derived/ for the next offline run.  A
    # cache export problem must never fail the run: the next run simply
    # recomputes the checks it is missing.
    try:
        cache_directory = (
            working_directory_path / DERIVED_CACHE_SUBDIR / GEOMETRY_CHECKS_CACHE_SUBDIR
        )
        save_geometry_check_cache(duckdb_connection, cache_directory)
    except Exception as e:  # noqa: BLE001
        logger.warning(f"Derived geometry-checks cache was not exported: {e}")

    try:
        duckdb_connection.close()
    except duckdb.Error as e:
        logger.error(f"Failed to close DuckDB connection: {e}")
        raise RuntimeError(f"Failed to close DuckDB connection: {e}") from e
