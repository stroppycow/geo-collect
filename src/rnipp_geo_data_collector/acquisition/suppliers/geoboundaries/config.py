from pydantic import BaseModel


class GeoBoundariesSupplierConfig(BaseModel):
    """Connection parameters for the geoBoundaries boundary downloads.

    geoBoundaries (geoboundaries.org) publishes administrative boundaries
    as GeoJSON files per country (ISO 3166-1 alpha-3 code) and per
    administrative level (``ADM0`` country, ``ADM1`` region, ``ADM2``
    province, ...). The download URL of the current release is resolved
    from the API at acquisition time (``<api_url>/<iso3>/<level>/``
    returns the ``gjDownloadURL`` of the release), so no snapshot hash is
    hardcoded. The files are published under the ODbL licence (Open Data
    Commons Open Database License 1.0).
    """

    api_url: str = "https://www.geoboundaries.org/api/current/gbOpen"
    iso3: str = "MAR"
    levels: list[str] = ["ADM0", "ADM2"]
    backoff_factor: float = 1.0
    max_retries: int = 5
    connect_timeout: float = 20
    read_timeout: float = 120
