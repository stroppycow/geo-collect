from pydantic import BaseModel


class OverpassSupplierConfig(BaseModel):
    """Connection parameters for the OpenStreetMap Overpass API.

    The Overpass API serves the OpenStreetMap (ODbL) boundary relations used
    to fill in the contours that Admin Express COG does not cover (step 08).
    The default endpoint is the main public instance; a mirror
    (e.g. ``https://overpass.kumi.systems/api/interpreter``) can be set in
    the configuration file when the main instance is saturated.

    The client follows the frugal policy (see
    ``processings/frugal_http.py``): no transparent transport-level retries,
    requests paced by ``min_request_interval_seconds``, one wait-and-retry on
    HTTP 429, bounded 5xx retries, fail-fast on connection errors/timeouts.
    Endpoint-level failures stop the batch without a negative cache and may
    trigger the QLever fallback (``qlever`` section).
    """

    endpoint_url: str = "https://overpass-api.de/api/interpreter"
    user_agent: str = "rnipp-geo-data-collector/0.1"
    # 5xx retry backoff multiplier (delay = backoff_factor * 2**retry).
    backoff_factor: float = 2.0
    # Explicit retries for HTTP 5xx responses only (0 disables them); 429,
    # connection errors and timeouts are handled separately, see
    # ``processings/frugal_http.py``.
    max_retries: int = 2
    connect_timeout: float = 20
    read_timeout: float = 600
    # Value of the [timeout:...] instruction of the Overpass QL header (the
    # server-side budget of a query, in seconds).
    query_timeout: int = 300
    # Minimum spacing between two real network requests to this endpoint
    # (cached responses are not paced).  Set to 0 to disable.
    min_request_interval_seconds: float = 1.0
    # HTTP 429 handling: wait max(this, Retry-After) then retry once; a
    # second consecutive 429 is an endpoint-level failure.
    rate_limit_wait_seconds: float = 30.0
    # Negative caching: a failed Overpass acquisition writes an error manifest
    # which is reused (instead of re-queried) for this many seconds. Set to 0
    # to re-query failed requests on every run; --overpass-retry-failed forces
    # a retry regardless of this delay.  Endpoint-level failures are never
    # negatively cached (they say nothing about the request itself).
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
