from pydantic import BaseModel


class GeoBoundariesCountryConfig(BaseModel):
    """One country to download from geoBoundaries: the ISO 3166-1 alpha-3
    code and the administrative levels to fetch (``ADM0`` country,
    ``ADM1`` region, ``ADM2`` province, ...)."""

    iso3: str
    levels: list[str]


class GeoBoundariesSupplierConfig(BaseModel):
    """Connection parameters for the geoBoundaries boundary downloads
    (step 10 — the shared acquisition step of the pipeline).

    geoBoundaries (geoboundaries.org) publishes administrative boundaries
    as GeoJSON files per country (ISO 3166-1 alpha-3 code) and per
    administrative level. The download URL of the current release is
    resolved from the API at acquisition time
    (``<api_url>/<iso3>/<level>/`` returns the ``gjDownloadURL`` of the
    release), so no snapshot hash is hardcoded. One entry per country in
    ``countries``: further countries (and levels) can be added to the
    configuration without any code change. The files are published under
    the ODbL licence (Open Data Commons Open Database License 1.0).
    """

    api_url: str = "https://www.geoboundaries.org/api/current/gbOpen"
    countries: list[GeoBoundariesCountryConfig] = [
        GeoBoundariesCountryConfig(iso3="MAR", levels=["ADM0", "ADM2"])
    ]
    backoff_factor: float = 1.0
    max_retries: int = 5
    connect_timeout: float = 20
    read_timeout: float = 120
