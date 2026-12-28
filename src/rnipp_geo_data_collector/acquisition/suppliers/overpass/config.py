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
    # Negative caching: a failed Overpass acquisition writes an error manifest
    # which is reused (instead of re-queried) for this many seconds. Set to 0
    # to re-query failed requests on every run; --overpass-retry-failed forces
    # a retry regardless of this delay.
    error_retry_after_seconds: float = 86400.0
    # Similarity threshold (0-100, rapidfuzz scale) above which a name
    # fallback candidate relation is accepted to fill a missing contour
    # (second pass for the codes whose ref:INSEE tag was not found).
    name_match_threshold: float = 85.0
    # Curated INSEE code -> OSM element mapping ("way/<id>" or
    # "relation/<id>") for the entities OSM does not map as administrative
    # boundaries (e.g. the Île des Faisans, a condominium islet mapped as
    # place=islet). Only the pairing is curated: the geometry is still
    # fetched from OSM at run time, like the automatic passes.
    element_overrides: dict[str, str] = {}
