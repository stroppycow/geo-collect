"""Connection parameters for the Wikidata commune coordinates."""

from pydantic import BaseModel


class WikidataSupplierConfig(BaseModel):
    """Coordinates of the French communes, former ones included (CC0).

    One SPARQL request returns every item holding an INSEE code (P374) and
    coordinates (P625).  Wikidata has no dated release: the response kept in
    the cache is what makes the annual runs reproducible.
    """

    enabled: bool = True
    endpoint_url: str = "https://qlever.dev/api/wikidata"
    license: str = "CC0 1.0"
    user_agent: str = "rnipp-geo-data-collector/0.1"
    connect_timeout: float = 20
    read_timeout: float = 120
    min_request_interval_seconds: float = 1.0
    rate_limit_wait_seconds: float = 60.0
    max_retries: int = 1
    backoff_factor: float = 2.0
    # A shorter response is truncated: it is neither cached nor used.
    min_rows: int = 30000
