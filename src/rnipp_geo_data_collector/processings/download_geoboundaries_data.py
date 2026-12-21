import logging
from pathlib import Path

import duckdb

from ..acquisition.config import AcquisitionConfig
from ..acquisition.suppliers.geoboundaries.requests import (
    OutputPathsRequestGeoBoundaries,
    RequestGeoBoundaries,
    geoboundaries_filename,
    geoboundaries_registry_key,
)
from ..metadata import GeoJSONFileMetadata, InfoCurrentStoredData
from ..utils.offline import send_or_use_offline_raw

logger = logging.getLogger(__name__)


def download_geoboundaries_data(
    acquisition_config: AcquisitionConfig,
    duckdb_conn: duckdb.DuckDBPyConnection,
    output_dir: Path,
    current_stored_data: InfoCurrentStoredData,
    offline_raw_dir: Path | None = None,
) -> None:
    """Download the geoBoundaries boundary files of the configured country
    (Morocco, ``ADM0`` and ``ADM2`` by default) used by the step-10 French
    protectorate partition: the current country boundary (the emprise base)
    and its provinces (the documented exclusion zones).

    Each configured level is downloaded as a GeoJSON release file named
    after the supplier convention (``geoBoundaries-MAR-ADM0.geojson``),
    checked (parseable FeatureCollection, valid OGC geometries) and
    registered in ``current_stored_data`` as a ``GeoJSONFileMetadata``.

    In offline mode (``offline_raw_dir`` set), the raw GeoJSON files are
    copied from ``offline_raw_dir`` instead of being downloaded (the API is
    not queried either); the content checks are unchanged.
    """
    geoboundaries_config = acquisition_config.geoboundaries
    output_dir_raw = output_dir / "raw"
    output_dir_raw.mkdir(parents=True, exist_ok=True)

    for level in geoboundaries_config.levels:
        filename = geoboundaries_filename(
            iso3=geoboundaries_config.iso3,
            level=level,
        )
        request = RequestGeoBoundaries(
            output_paths=OutputPathsRequestGeoBoundaries(
                raw_entities=output_dir_raw / filename,
            ),
            level=level,
            acquisition_config=geoboundaries_config,
        )
        logger.info(f"Downloading {request.description} from geoBoundaries")
        try:
            send_or_use_offline_raw(request, offline_raw_dir)
        except Exception as e:
            logger.error(f"Error downloading {request.description} data: {e}")
            raise RuntimeError(
                f"Failed to download {request.description} data: {e}"
            ) from e
        try:
            request.check_content(duckdb_conn=duckdb_conn)
        except Exception as e:
            logger.error(f"Error checking content of {request.description} data: {e}")
            raise RuntimeError(
                f"Failed to check content of {request.description} data: {e}"
            ) from e
        current_stored_data.add_data(
            key=geoboundaries_registry_key(
                iso3=geoboundaries_config.iso3,
                level=level,
            ),
            value=GeoJSONFileMetadata(
                path=request.output_paths.raw_entities,
                iso3=geoboundaries_config.iso3,
                level=level,
                license=request.license or "unknown",
            ),
        )
        logger.info(
            f"geoBoundaries {level} registered "
            f"(snapshot {request.boundary_id}, licence {request.license})"
        )
