import logging
from pathlib import Path
from typing import Any

import duckdb

from ..acquisition.config import AcquisitionConfig
from ..acquisition.suppliers.geoboundaries.requests import (
    OutputPathsRequestGeoBoundaries,
    RequestGeoBoundaries,
    geoboundaries_filename,
    geoboundaries_registry_key,
)
from ..contours.acquisition import request_identity, write_response_manifest
from ..contours.model import file_hash, stable_hash
from ..metadata import (
    GeometryColumnDataType,
    GeoParquetFileMetadata,
    InfoCurrentStoredData,
    StringColumnDataType,
)
from ..utils.offline import send_or_use_cache_first_raw, send_or_use_offline_raw

logger = logging.getLogger(__name__)

# gbOpen release files are single FeatureCollection JSON documents, and the
# largest current releases reach ~122 MB (NZL ADM0) — above DuckDB's default
# 16 MiB per-object JSON limit, which makes ``ST_Read`` fail the whole
# step-10 loop on those countries. ``read_json_auto``'s ``maximum_object_size``
# lifts the limit; its GeoJSON reader flattens the features exactly like
# ``ST_Read`` (verified: identical rows, spheroid areas and point counts).
GEOJSON_MAXIMUM_OBJECT_SIZE = 300_000_000

# Columns of the converted boundary tables: the geoBoundaries gbOpen
# feature properties (snake_cased) plus the download identity, so each
# table is self-describing.
BOUNDARIES_COLNAMES = [
    StringColumnDataType(name="iso3"),
    StringColumnDataType(name="level"),
    StringColumnDataType(name="shape_name"),
    StringColumnDataType(name="shape_iso"),
    StringColumnDataType(name="shape_id"),
    StringColumnDataType(name="shape_group"),
    StringColumnDataType(name="shape_type"),
    GeometryColumnDataType(name="geometry"),
]


def _convert_geojson_to_parquet(
    duckdb_conn: duckdb.DuckDBPyConnection,
    geojson_path: Path,
    parquet_path: Path,
    iso3: str,
    level: str,
) -> int:
    """Convert one geoBoundaries GeoJSON release file to GeoParquet (pure
    DuckDB — ``read_json_auto``'s GeoJSON reader, no new dependency) and
    return the feature count.

    The gbOpen feature properties (``shapeName``, ``shapeISO``, ``shapeID``,
    ``shapeGroup``, ``shapeType``) keep their names snake_cased; the
    download identity (``iso3``, ``level``) is added as constant columns.

    ``read_json_auto`` replaces ``ST_Read``: gbOpen releases are single
    FeatureCollection JSON documents and some exceed the 16 MiB per-object
    limit of ``ST_Read``'s GeoJSON reader (NZL ADM0 is ~122 MB), which
    would fail the whole step-10 loop. ``maximum_object_size`` lifts that
    limit; both readers return the same rows, spheroid areas and point
    counts (verified on ADM0/ADM1 samples).
    """
    duckdb_conn.execute("SET geometry_always_xy = true")
    duckdb_conn.execute(
        f"""
        COPY (
            SELECT
                '{iso3}' AS iso3,
                '{level}' AS level,
                shapeName AS shape_name,
                shapeISO AS shape_iso,
                shapeID AS shape_id,
                shapeGroup AS shape_group,
                shapeType AS shape_type,
                geometry
            FROM read_json_auto(
                '{geojson_path.resolve()}',
                maximum_object_size := {GEOJSON_MAXIMUM_OBJECT_SIZE}
            )
        ) TO '{parquet_path.resolve()}' (FORMAT PARQUET)
        """
    )
    n_features = duckdb_conn.execute(
        f"SELECT count(*) FROM read_parquet('{parquet_path.resolve()}')"
    ).fetchall()[0][0]
    return n_features


def _cog_version(current_stored_data: InfoCurrentStoredData) -> str:
    hashes: dict[str, str] = {}
    for key, metadata in current_stored_data.data.items():
        if key.startswith("cog_input_insee_") and metadata.path.is_file():
            logical_key = key.removeprefix("cog_input_")
            hashes[logical_key] = file_hash(metadata.path)
    return stable_hash(hashes)


def download_geoboundaries_data(
    acquisition_config: AcquisitionConfig,
    duckdb_conn: duckdb.DuckDBPyConnection,
    output_dir: Path,
    current_stored_data: InfoCurrentStoredData,
    offline_raw_dir: Path | None = None,
    cache_first: bool = False,
    cog_version: Any = None,
) -> None:
    """Download the geoBoundaries boundary files of every configured country
    and convert them to the boundary GeoParquet tables consumed downstream
    (step 10 — the shared acquisition step of the pipeline).

    Each configured country × administrative level is downloaded as a
    GeoJSON release file named after the supplier convention
    (``geoBoundaries-MAR-ADM0.geojson``), checked (parseable
    FeatureCollection, valid OGC geometries), converted to GeoParquet
    (``cleaned/geoBoundaries-MAR-ADM0.parquet``) and registered in
    ``current_stored_data`` as a ``GeoParquetFileMetadata`` under the key
    ``geoboundaries_<iso3>_<level>``. Further countries can be added to the
    acquisition configuration without any code change.

    In offline mode (``offline_raw_dir`` set), the raw GeoJSON files are
    copied from ``offline_raw_dir`` instead of being downloaded (the API is
    not queried either); the content checks and the conversion are
    unchanged.

    In cache-first mode (``cache_first`` set, ``offline_raw_dir`` pointing
    at the provided directory), each raw file is copied from
    ``offline_raw_dir`` when present, reused from the step raw directory
    when a previous run left it there, and downloaded from the API only
    when missing elsewhere: the network fills the gaps, the strict offline
    guarantee is relaxed for this source only. The content checks and the
    conversion are unchanged.
    """
    geoboundaries_config = acquisition_config.geoboundaries
    output_dir_raw = output_dir / "raw"
    output_dir_cleaned = output_dir / "cleaned"
    output_dir_raw.mkdir(parents=True, exist_ok=True)
    output_dir_cleaned.mkdir(parents=True, exist_ok=True)
    if cog_version is None:
        cog_version = _cog_version(current_stored_data)
    all_targets = [
        {"iso3": country.iso3, "level": level}
        for country in geoboundaries_config.countries
        for level in country.levels
    ]
    endpoint = geoboundaries_config.download_url_template or geoboundaries_config.api_url

    for country in geoboundaries_config.countries:
        for level in country.levels:
            filename = geoboundaries_filename(
                iso3=country.iso3,
                level=level,
            )
            canonical_request = {
                "api_url": geoboundaries_config.api_url,
                "download_url_template": geoboundaries_config.download_url_template,
                "iso3": country.iso3,
                "level": level,
                "filename": filename,
            }
            identities = request_identity(
                source="geoboundaries",
                endpoint=endpoint,
                request=canonical_request,
                targets=all_targets,
                cog_version=cog_version,
            )
            request_hash = identities["request_hash"]
            raw_path = output_dir_raw / f"{request_hash}.geojson"
            manifest_path = output_dir_raw / f"{request_hash}.manifest.json"
            request = RequestGeoBoundaries(
                output_paths=OutputPathsRequestGeoBoundaries(
                    raw_entities=raw_path,
                    cleaned_entities=output_dir_cleaned
                    / filename.replace(".geojson", ".parquet"),
                ),
                iso3=country.iso3,
                level=level,
                acquisition_config=geoboundaries_config,
            )
            logger.info(f"Downloading {request.description} from geoBoundaries")
            try:
                if cache_first:
                    send_or_use_cache_first_raw(request, offline_raw_dir)
                else:
                    send_or_use_offline_raw(request, offline_raw_dir)
            except Exception as e:
                logger.error(f"Error downloading {request.description} data: {e}")
                raise RuntimeError(
                    f"Failed to download {request.description} data: {e}"
                ) from e
            try:
                request.check_content(duckdb_conn=duckdb_conn)
            except Exception as e:
                logger.error(
                    f"Error checking content of {request.description} data: {e}"
                )
                raise RuntimeError(
                    f"Failed to check content of {request.description} data: {e}"
                ) from e
            try:
                n_features = _convert_geojson_to_parquet(
                    duckdb_conn=duckdb_conn,
                    geojson_path=request.output_paths.raw_entities,
                    parquet_path=request.output_paths.cleaned_entities,
                    iso3=country.iso3,
                    level=level,
                )
            except Exception as e:
                logger.error(f"Error converting {request.description} to Parquet: {e}")
                raise RuntimeError(
                    f"Failed to convert {request.description} to Parquet: {e}"
                ) from e
            write_response_manifest(
                manifest_path,
                source="geoboundaries",
                endpoint=endpoint,
                canonical_request=canonical_request,
                targets=all_targets,
                cog_version=cog_version,
                raw_path=raw_path,
                snapshot=request.boundary_id or request.snapshot_url or file_hash(raw_path),
                retrieved_at=request.retrieved_at,
            )
            current_stored_data.add_data(
                key=geoboundaries_registry_key(
                    iso3=country.iso3,
                    level=level,
                ),
                value=GeoParquetFileMetadata(
                    path=request.output_paths.cleaned_entities,
                    colnames=BOUNDARIES_COLNAMES,
                ),
            )
            logger.info(
                f"geoBoundaries {level} ({country.iso3}) registered: "
                f"{n_features} features (snapshot {request.boundary_id or file_hash(raw_path)}, "
                f"licence {request.license})"
            )
