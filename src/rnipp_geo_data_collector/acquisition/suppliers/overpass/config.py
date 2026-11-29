from pydantic import BaseModel


class OverpassSupplierConfig(BaseModel):
    """Connection parameters for the OpenStreetMap Overpass API.

    The Overpass API serves the OpenStreetMap (ODbL) boundary relations used
    to fill in the contours that Admin Express COG does not cover (step 08).
    The default endpoint is the main public instance; a mirror
    (e.g. ``https://overpass.kumi.systems/api/interpreter``) can be set in
    the configuration file when the main instance is saturated.
    """

    endpoint_url: str = "https://overpass-api.de/api/interpreter"
    user_agent: str = "rnipp-geo-data-collector/0.1"
    backoff_factor: float = 2.0
    max_retries: int = 5
    connect_timeout: float = 20
    read_timeout: float = 600
    # Value of the [timeout:...] instruction of the Overpass QL header (the
    # server-side budget of a query, in seconds).
    query_timeout: int = 300
