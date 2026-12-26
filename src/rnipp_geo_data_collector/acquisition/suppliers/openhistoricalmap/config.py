"""Connection and bounded-search policy for OpenHistoricalMap."""

from pydantic import BaseModel, Field


class OpenHistoricalMapSupplierConfig(BaseModel):
    """OHM uses an Overpass-compatible endpoint for relation candidates.

    ``relation_ids`` is an optional allow-list of stable source identifiers,
    not an entity mapping.  When it is empty, acquisition uses bounded
    INSEE-code/name searches over the COG targets that still need candidates.
    """

    endpoint_url: str = "https://overpass-api.openhistoricalmap.org/api/interpreter"
    user_agent: str = "rnipp-geo-data-collector/0.1"
    backoff_factor: float = 2.0
    max_retries: int = 5
    connect_timeout: float = 20
    read_timeout: float = 600
    query_timeout: int = 300
    name_match_threshold: float = 85.0
    search_batch_size: int = Field(default=50, ge=1, le=200)
    relation_ids: list[int] = Field(default_factory=list)
