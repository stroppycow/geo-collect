from pydantic import BaseModel

DEFAULT_GEOBOUNDARIES_SNAPSHOT_TEMPLATE = (
    "https://www.geoboundaries.org/data/snapshots/"
    "1c423398df24ddf6e730b116567d2181c9782778d0459c3f3b76ca2f9f12b6bc/"
    "gbOpen/{iso3}/{level}/geoBoundaries-{iso3}-{level}.geojson"
)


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
    administrative level. By default an immutable snapshot URL template is
    used, so annual runs do not silently follow a new ``current`` release.
    ``api_url`` remains available only as an explicit fallback for a custom
    configuration. One entry per country in ``countries``: further countries
    (and levels) can be added without any code change. The files are published
    under the ODbL licence (Open Data Commons Open Database License 1.0).
    """

    api_url: str = "https://www.geoboundaries.org/api/current/gbOpen"
    # Optional immutable release URL template.  When set, no `current` API
    # lookup is performed; {iso3} and {level} are substituted per request.
    download_url_template: str | None = DEFAULT_GEOBOUNDARIES_SNAPSHOT_TEMPLATE
    license: str | None = "Open Data Commons Open Database License 1.0"
    countries: list[GeoBoundariesCountryConfig] = [
        GeoBoundariesCountryConfig(iso3="MAR", levels=["ADM0", "ADM2"])
    ]
    backoff_factor: float = 1.0
    max_retries: int = 5
    connect_timeout: float = 20
    read_timeout: float = 120
