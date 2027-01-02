import json
from pathlib import Path

import yaml
from pydantic import BaseModel, ValidationError
from pydantic_settings import (
    BaseSettings,
    PydanticBaseSettingsSource,
    SettingsConfigDict,
)

from .suppliers.adminexpress.config import (
    AdminExpressExceptionsToIgnoreOrCorrect,
    AdminExpressSupplierConfig,
)
from .suppliers.cadastre.config import CadastreSupplierConfig
from .suppliers.geoboundaries.config import GeoBoundariesSupplierConfig
from .suppliers.insee.config import (
    InseeExceptionsToIgnoreOrCorrect,
    InseeSupplierConfig,
)
from .suppliers.laposte.config import (
    LaPosteExceptionsToIgnoreOrCorrect,
    LaPosteSupplierConfig,
)
from .suppliers.openhistoricalmap.config import OpenHistoricalMapSupplierConfig
from .suppliers.overpass.config import OverpassSupplierConfig
from .suppliers.qlever.config import QleverSupplierConfig
from .suppliers.wikidata.config import WikidataSupplierConfig


def _load_config_data(file_path: Path) -> dict:
    """Load the configuration data from a JSON or YAML file."""
    if file_path.suffix == ".json":
        try:
            with open(file_path, "r", encoding="utf-8") as file:
                config_data = json.load(file)
        except (OSError, json.JSONDecodeError) as e:
            raise ValueError(f"Error loading JSON config file: {e}") from e
    elif file_path.suffix == ".yaml":
        try:
            with open(file_path, "r", encoding="utf-8") as file:
                config_data = yaml.safe_load(file)
        except (OSError, yaml.YAMLError) as e:
            raise ValueError(f"Error loading YAML config file: {e}") from e
    else:
        raise ValueError(f"Unsupported config file format: {file_path.suffix}")
    return config_data


def _from_file[ModelT: BaseModel](cls: type[ModelT], file_path: str | Path) -> ModelT:
    """Build a config model from a JSON or YAML file."""
    if isinstance(file_path, str):
        file_path = Path(file_path)

    if not file_path.exists():
        raise FileNotFoundError(f"Config file not found: {file_path}")

    config_data = _load_config_data(file_path)
    try:
        return cls(**config_data)
    except (ValidationError, TypeError) as e:
        raise ValueError(f"Error parsing config file: {file_path}") from e


class AcquisitionConfig(BaseSettings):
    insee: InseeSupplierConfig = InseeSupplierConfig()
    laposte: LaPosteSupplierConfig = LaPosteSupplierConfig()
    adminexpress: AdminExpressSupplierConfig = AdminExpressSupplierConfig()
    overpass: OverpassSupplierConfig = OverpassSupplierConfig()
    # Automatic fallback for the OSM acquisitions when the Overpass endpoint
    # is unavailable (endpoint-level failures only).
    qlever: QleverSupplierConfig = QleverSupplierConfig()
    openhistoricalmap: OpenHistoricalMapSupplierConfig = OpenHistoricalMapSupplierConfig()
    geoboundaries: GeoBoundariesSupplierConfig = GeoBoundariesSupplierConfig()
    cadastre: CadastreSupplierConfig = CadastreSupplierConfig()
    wikidata: WikidataSupplierConfig = WikidataSupplierConfig()

    model_config = SettingsConfigDict(
        env_prefix="GEOCOLLECT_",
        env_nested_delimiter="__",
        # BaseSettings forbids extra inputs by default; the previous
        # BaseModel behaviour ignored unknown YAML sections (e.g. a
        # supplier not wired into the model yet).
        extra="ignore",
    )

    @classmethod
    def settings_customise_sources(
        cls,
        settings_cls: type[BaseSettings],
        init_settings: PydanticBaseSettingsSource,
        env_settings: PydanticBaseSettingsSource,
        dotenv_settings: PydanticBaseSettingsSource,
        file_secret_settings: PydanticBaseSettingsSource,
    ) -> tuple[PydanticBaseSettingsSource, ...]:
        """Documented precedence: code defaults < YAML file < env vars.

        ``from_file`` passes the YAML mapping as init kwargs, and pydantic's
        default source order lets init kwargs win over the environment; the
        sources are therefore reordered so the environment overrides the
        file.  Nested sections are deep-merged per key: a single env var
        (e.g. ``GEOCOLLECT_OVERPASS__MAX_RETRIES``) does not wipe the rest
        of its YAML section.
        """
        return (
            env_settings,
            init_settings,
            dotenv_settings,
            file_secret_settings,
        )

    @classmethod
    def from_file(cls, file_path: str | Path) -> "AcquisitionConfig":
        """Load the configuration from a YAML/JSON file."""
        return _from_file(cls, file_path)


class ErrorHandlerConfig(BaseModel):
    insee: InseeExceptionsToIgnoreOrCorrect = InseeExceptionsToIgnoreOrCorrect()
    laposte: LaPosteExceptionsToIgnoreOrCorrect = LaPosteExceptionsToIgnoreOrCorrect()
    adminexpress: AdminExpressExceptionsToIgnoreOrCorrect = (
        AdminExpressExceptionsToIgnoreOrCorrect()
    )

    @classmethod
    def from_file(cls, file_path: str | Path) -> "ErrorHandlerConfig":
        """Load the configuration from a YAML/JSON file."""
        return _from_file(cls, file_path)
