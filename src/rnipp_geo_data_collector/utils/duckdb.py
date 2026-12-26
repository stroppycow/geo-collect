import logging
from pathlib import Path

import duckdb

logger = logging.getLogger(__name__)


def init_duckdb_connection(
    extension_directory: Path | str | None = None,
    threads: int = 1,
    memory_limit: str = "4GB",
    max_temp_directory_size: str = "10GB",
    temp_directory_duckdb: None | Path | str = None,
    allow_extension_install: bool = True,
) -> duckdb.DuckDBPyConnection:
    """
    Init a DuckDB connection with the required extensions and configurations.
    """

    config: dict[str, str | bool | int | float | list[str]] = {
        "max_temp_directory_size": max_temp_directory_size,
        "threads": str(threads),
        "memory_limit": memory_limit,
    }
    if isinstance(temp_directory_duckdb, str):
        config["temp_directory"] = temp_directory_duckdb
    elif isinstance(temp_directory_duckdb, Path):
        config["temp_directory"] = str(temp_directory_duckdb.resolve())

    if extension_directory:
        if isinstance(extension_directory, Path):
            config["extension_directory"] = str(extension_directory.resolve())
        else:
            config["extension_directory"] = extension_directory

    try:
        logger.info("Init a DuckDB connection")
        con = duckdb.connect(database=":memory:", read_only=False, config=config)
    except Exception as e:
        logger.error(f"Error while initializing DuckDB connection : {e}")
        raise RuntimeError(f"Error while initializing DuckDB connection : {e}") from e

    try:
        logger.info("Loading ICU extension for DuckDB")
        con.load_extension("icu")
    except Exception as e:
        logger.error(f"Unable to load ICU extension in DuckDB : {e}")
        raise RuntimeError(f"Unable to load ICU extension in DuckDB : {e}") from e

    try:
        logger.info("Loading JSON extension for DuckDB")
        con.load_extension("json")
    except Exception as e:
        logger.warning(f"Unable to load JSON extension in DuckDB : {e}")
        raise RuntimeError(f"Unable to load JSON extension in DuckDB : {e}") from e

    # The spatial extension is required to read and write GeoParquet files
    # (Admin Express COG acquisition): geometry columns are typed GEOMETRY.
    try:
        logger.info("Loading spatial extension for DuckDB")
        con.load_extension("spatial")
    except duckdb.Error as load_error:
        if not allow_extension_install:
            logger.error(
                "Spatial extension is unavailable in strict offline mode; "
                "network installation is disabled"
            )
            raise RuntimeError(
                f"Unable to load spatial extension offline: {load_error}"
            ) from load_error
        logger.info("spatial extension not loadable directly, trying to install it")
        try:
            con.install_extension("spatial")
            con.load_extension("spatial")
        except duckdb.Error as e:
            logger.error(f"Unable to load spatial extension in DuckDB : {e}")
            raise RuntimeError(
                f"Unable to load spatial extension in DuckDB : {e}"
            ) from e

    # COG and all contour deliverables use longitude/latitude (X/Y) order.
    # Set this explicitly: DuckDB 2.x otherwise applies CRS axis-order rules
    # to ST_Transform and other spatial operations.
    con.execute("SET geometry_always_xy = true")
    return con
