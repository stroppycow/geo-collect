"""Connection parameters for the Etalab cadastre section files."""

from pydantic import BaseModel


class CadastreSupplierConfig(BaseModel):
    """Etalab cadastre (cadastre.data.gouv.fr), one section file per commune.

    A cadastral section keeps a three-digit prefix, usually the last digits of
    the INSEE code of the absorbed commune it comes from.  The dated release
    (never ``latest``) keeps annual runs reproducible.
    """

    enabled: bool = True
    base_url: str = "https://cadastre.data.gouv.fr/data/etalab-cadastre"
    snapshot: str = "2026-12-01"
    license: str = "Licence Ouverte 2.0"
    user_agent: str = "rnipp-geo-data-collector/0.1"
    connect_timeout: float = 20
    read_timeout: float = 60
    max_retries: int = 2
    backoff_factor: float = 1.0
    # Simultaneous downloads of these small static files.
    max_workers: int = 4
    # Stop downloading after this many consecutive failures.
    max_consecutive_failures: int = 5
