import json
import logging
from pathlib import Path

import duckdb
import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

from ....contours.model import utc_now_iso
from .config import GeoBoundariesSupplierConfig

logger = logging.getLogger(__name__)


def geoboundaries_registry_key(iso3: str, level: str) -> str:
    """Registry key of a downloaded geoBoundaries file in
    ``current_stored_data`` (e.g. ``geoboundaries_mar_adm0``)."""
    return f"geoboundaries_{iso3.lower()}_{level.lower()}"


def geoboundaries_filename(iso3: str, level: str) -> str:
    """Canonical filename of a geoBoundaries release file (e.g.
    ``geoBoundaries-MAR-ADM0.geojson``). The naming convention of the
    supplier is kept as-is so the raw cache layout stays readable."""
    return f"geoBoundaries-{iso3}-{level}.geojson"


def _new_session(acquisition_config: GeoBoundariesSupplierConfig) -> requests.Session:
    retry_strategy = Retry(
        total=acquisition_config.max_retries,
        backoff_factor=acquisition_config.backoff_factor,
        status_forcelist=[408, 429, 500, 502, 503, 504],
        redirect=0,
    )
    adapter = HTTPAdapter(max_retries=retry_strategy)
    session = requests.Session()
    session.mount("https://", adapter)
    session.mount("http://", adapter)
    return session


class OutputPathsRequestGeoBoundaries:
    """Output paths of one geoBoundaries download (the raw release file
    and the converted Parquet boundary table)."""

    def __init__(self, raw_entities: str | Path, cleaned_entities: str | Path):
        if isinstance(raw_entities, str):
            self.raw_entities = Path(raw_entities)
        else:
            self.raw_entities = raw_entities
        if isinstance(cleaned_entities, str):
            self.cleaned_entities = Path(cleaned_entities)
        else:
            self.cleaned_entities = cleaned_entities


class RequestGeoBoundaries:
    """Download one geoBoundaries boundary file (GeoJSON) of one country at
    one administrative level.

    The download URL is resolved from the geoBoundaries API at send time
    (the API serves the current release); the licence and the snapshot id
    declared by the API are logged and kept on the instance for
    provenance.
    """

    def __init__(
        self,
        output_paths: OutputPathsRequestGeoBoundaries,
        iso3: str,
        level: str,
        acquisition_config: GeoBoundariesSupplierConfig,
    ):
        self.output_paths = output_paths
        self.iso3 = iso3
        self.level = level
        self.acquisition_config = acquisition_config
        self.license: str | None = None
        self.boundary_id: str | None = None
        self.snapshot_url: str | None = None
        self.retrieved_at: str | None = None

    @property
    def description(self) -> str:
        return f"geoBoundaries {self.iso3} {self.level} boundary file"

    @property
    def legacy_raw_name(self) -> str:
        """Canonical name accepted only as an explicit offline migration input."""

        return geoboundaries_filename(iso3=self.iso3, level=self.level)

    def _api_metadata(self) -> dict:
        """Query the geoBoundaries API for the current release metadata."""
        url = f"{self.acquisition_config.api_url}/{self.iso3}/{self.level}/"
        session = _new_session(self.acquisition_config)
        try:
            with session.get(
                url=url,
                headers={"Accept": "application/json"},
                timeout=(
                    self.acquisition_config.connect_timeout,
                    self.acquisition_config.read_timeout,
                ),
            ) as response:
                if response.status_code != 200:
                    raise requests.exceptions.HTTPError(
                        f"HTTP error while querying the geoBoundaries API "
                        f"for {self.description}: {response.status_code} - "
                        f"{response.text}"
                    )
                return response.json()
        except requests.exceptions.Timeout as e:
            raise TimeoutError(
                f"Timeout occurred while querying the geoBoundaries API "
                f"for {self.description}"
            ) from e
        except requests.exceptions.ConnectionError as e:
            raise ConnectionError(
                f"Connection error while querying the geoBoundaries API "
                f"for {self.description}"
            ) from e
        except requests.exceptions.HTTPError:
            raise
        except requests.exceptions.RequestException as e:
            raise RuntimeError(
                f"Request error while querying the geoBoundaries API "
                f"for {self.description}"
            ) from e

    def send(self) -> None:
        """Resolve the current release download URL from the API and
        download the GeoJSON release file."""
        template = self.acquisition_config.download_url_template
        if template:
            download_url = template.format(iso3=self.iso3, level=self.level)
            self.license = self.acquisition_config.license
            self.snapshot_url = download_url
            # The snapshot hash is the stable release identifier in the
            # geoBoundaries snapshot URL; no `current` lookup is needed.
            self.boundary_id = download_url.split("/snapshots/", 1)[-1].split("/", 1)[0]
        else:
            api_metadata = self._api_metadata()
            download_url = api_metadata.get("gjDownloadURL")
            if not download_url:
                raise RuntimeError(
                    f"The geoBoundaries API returned no 'gjDownloadURL' for "
                    f"{self.description}"
                )
            self.license = api_metadata.get("boundaryLicense")
            self.boundary_id = api_metadata.get("boundaryID")
            self.snapshot_url = download_url
        logger.info(
            f"Downloading {self.description} from geoBoundaries snapshot "
            f"{self.boundary_id} (licence: {self.license})"
        )
        session = _new_session(self.acquisition_config)
        try:
            with session.get(
                url=download_url,
                data=None,
                stream=True,
                timeout=(
                    self.acquisition_config.connect_timeout,
                    self.acquisition_config.read_timeout,
                ),
            ) as response:
                if response.status_code != 200:
                    raise requests.exceptions.HTTPError(
                        f"HTTP error while downloading {self.description}: "
                        f"{response.status_code}"
                    )

                if not self.output_paths.raw_entities.parent.exists():
                    self.output_paths.raw_entities.parent.mkdir(
                        parents=True, exist_ok=True
                    )
                if self.output_paths.raw_entities.exists():
                    self.output_paths.raw_entities.unlink()

                with open(self.output_paths.raw_entities, "wb") as foutput:
                    for chunk in response.iter_content(chunk_size=1024 * 1024):
                        if chunk:
                            foutput.write(chunk)
            self.retrieved_at = utc_now_iso()

        except requests.exceptions.Timeout as e:
            raise TimeoutError(
                f"Timeout occurred while downloading {self.description}"
            ) from e
        except requests.exceptions.ConnectionError as e:
            raise ConnectionError(
                f"Connection error while downloading {self.description}"
            ) from e
        except requests.exceptions.HTTPError:
            raise
        except requests.exceptions.RequestException as e:
            raise RuntimeError(
                f"Request error while downloading {self.description}"
            ) from e
        except Exception as e:
            raise RuntimeError(
                f"Unexpected error while downloading {self.description}"
            ) from e

    def check_content(self, duckdb_conn: duckdb.DuckDBPyConnection) -> None:
        """Check the downloaded GeoJSON: parseable FeatureCollection, at
        least one feature, every feature carrying a geometry, and every
        geometry valid per OGC (checked through DuckDB spatial)."""
        logger.info(f"Checking content of {self.description} data after downloading")
        with open(self.output_paths.raw_entities, encoding="utf-8") as geojson_file:
            try:
                content = json.load(geojson_file)
            except json.JSONDecodeError as e:
                raise RuntimeError(
                    f"{self.description}: the downloaded file is not valid JSON"
                ) from e
        if content.get("type") != "FeatureCollection":
            raise RuntimeError(
                f"{self.description}: unexpected GeoJSON type "
                f"'{content.get('type')}' (expected 'FeatureCollection')"
            )
        features = content.get("features")
        if not isinstance(features, list) or not features:
            raise RuntimeError(f"{self.description}: no feature in the GeoJSON file")
        for index, feature in enumerate(features):
            geometry = feature.get("geometry")
            if not isinstance(geometry, dict) or not geometry.get("type"):
                raise RuntimeError(
                    f"{self.description}: feature {index} has no geometry"
                )
            is_valid = duckdb_conn.execute(
                "SELECT ST_IsValid(ST_GeomFromGeoJSON(?))",
                [json.dumps(geometry)],
            ).fetchall()[0][0]
            if not is_valid:
                shape_name = feature.get("properties", {}).get("shapeName", "?")
                raise RuntimeError(
                    f"{self.description}: feature {index} ({shape_name}) "
                    "has an invalid OGC geometry"
                )
        logger.info(
            f"All checks passed for {self.description} data after downloading "
            f"({len(features)} features)"
        )
