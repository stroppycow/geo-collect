"""Connection parameters for the QLever SPARQL fallback source."""

from pydantic import BaseModel


class QleverSupplierConfig(BaseModel):
    """QLever SPARQL endpoint serving the osm2rdf OSM planet, used as an
    automatic fallback when the Overpass endpoint is unavailable.

    The fallback only triggers on *endpoint-level* Overpass failures
    (connection errors, timeouts, repeated 429 or 5xx after the bounded
    retries).  A valid Overpass response — even empty — and request-level
    errors (e.g. HTTP 400) never trigger it.

    Caveats of the public instance (``qlever.dev``), verified on
    2026-12-29: it serves the weekly osm2rdf planet dump (up to ~2 weeks of
    staleness), relations expose their *pre-assembled* geometry as WKT
    (``geo:hasGeometry/geo:asWKT`` with an ``osm2rdf:hasCompleteGeometry``
    completeness flag) instead of members/ways/nodes, and the server enforces
    a per-IP query-time budget (30 s of query time per 60 s window) which
    answers ``HTTP 429`` with ``Retry-After: 60`` once exhausted.  The same
    frugal policy as Overpass therefore applies: paced requests, one
    wait-and-retry on 429, bounded 5xx retries, fail-fast on timeouts.
    """

    # Master switch of the automatic fallback (config file or the
    # GEOCOLLECT_QLEVER__ENABLED environment variable).
    enabled: bool = True
    endpoint_url: str = "https://qlever.dev/api/osm-planet"
    user_agent: str = "rnipp-geo-data-collector/0.1"
    connect_timeout: float = 20
    read_timeout: float = 120
    # Minimum spacing between two real network requests to this endpoint.
    min_request_interval_seconds: float = 1.0
    # 429 handling: the query-time budget window is 60 s, so the default
    # base wait is 60 s (the effective wait is max(this, Retry-After)).
    rate_limit_wait_seconds: float = 60.0
    # Explicit retries for HTTP 5xx responses (0 disables them).
    max_retries: int = 1
    backoff_factor: float = 2.0