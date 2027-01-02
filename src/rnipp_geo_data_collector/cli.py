import json
from pathlib import Path

import typer

from .annotation import run_annotation
from .cache import cache_raw_data, restore_cache
from .main import collect_geo_data
from .utils.logging import configure_logging

app = typer.Typer()


@app.command("collect")
def cmd_collect_geo_data(
    acquisition_config_file: str | None = typer.Option(
        None, help="Path to the acquisition configuration file"
    ),
    exceptions_handler_config_file: str | None = typer.Option(
        None, help="Path to the exceptions handler configuration file"
    ),
    working_directory: str | None = typer.Option(
        None, help="Working directory to store data and temporary files"
    ),
    overwrite_working_directory: bool = typer.Option(
        False, help="Allow replacing the working directory if it already exists"
    ),
    offline: bool = typer.Option(
        False,
        "--offline/--no-offline",
        help="Do not download anything: the acquisition steps (01 INSEE COG, "
        "02 LaPoste, 06 Admin Express COG), the Overpass step (08) and the "
        "geoBoundaries download (10) and OHM acquisition (09) use the raw "
        "files provided in --offline-data-directory",
    ),
    offline_data_directory: str | None = typer.Option(
        None,
        help="Directory of pre-downloaded raw files: either one sub-directory "
        "per source (<dir>/insee/, <dir>/laposte/, <dir>/adminexpress/, "
        "<dir>/overpass/, <dir>/openhistoricalmap/, <dir>/geoboundaries/) or a previous working directory "
        "(<dir>/01_processing/raw/, <dir>/02_processing/raw/, ...); required "
        "with --offline or --offline-sources",
    ),
    offline_sources: str | None = typer.Option(
        None,
        help="Comma-separated sources to read offline from --offline-data-directory "
        "(subset of: insee, laposte, adminexpress, overpass, openhistoricalmap, geoboundaries, cadastre, wikidata), "
        "e.g. 'adminexpress' or 'insee,laposte'. The other sources are "
        "downloaded as usual. Mutually exclusive with --offline",
    ),
    overpass_cache_first: bool = typer.Option(
        False,
        "--overpass-cache-first/--no-overpass-cache-first",
        help="Overpass-only mixed mode: the step 08 responses are read from "
        "<--offline-data-directory>/overpass/ when present (then from the step "
        "cache) and queried online when missing. Requires "
        "--offline-data-directory. With --offline, the other sources stay "
        "strictly offline; cannot be combined with 'overpass' listed in "
        "--offline-sources",
    ),
    qlever_cache_first: bool = typer.Option(
        False,
        "--qlever-cache-first/--no-qlever-cache-first",
        help="QLever-cache-first mixed mode for the OSM acquisitions (steps 08 "
        "and 09): each request consults the Overpass cache first (supplied "
        "offline cache, then step cache), then the cached QLever responses "
        "(<--offline-data-directory>/qlever/ — the cache command exports them "
        "there; older caches keep them under overpass/ — then the step cache), "
        "and follows the usual pipeline (Overpass online, QLever fallback on "
        "endpoint failure) when missing. A cache hit never degrades the run. "
        "Requires --offline-data-directory and qlever.enabled in the "
        "acquisition config. With --offline, the other sources stay strictly "
        "offline; cannot be combined with 'overpass' listed in --offline-sources",
    ),
    overpass_retry_failed: bool = typer.Option(
        False,
        "--overpass-retry-failed/--no-overpass-retry-failed",
        help="Re-query Overpass requests whose error manifest is still recent. "
        "By default a failed Overpass acquisition is negatively cached: its "
        "error manifest is reused instead of re-queried for "
        "overpass.error_retry_after_seconds (default 24 h), so repeated runs "
        "do not repeat the same failing requests",
    ),
    geoboundaries_cache_first: bool = typer.Option(
        False,
        "--geoboundaries-cache-first/--no-geoboundaries-cache-first",
        help="geoBoundaries-only mixed mode: the step 10 raw files are read "
        "from <--offline-data-directory>/geoboundaries/ when present (then "
        "from the step cache) and downloaded when missing. Requires "
        "--offline-data-directory. With --offline, the other sources stay "
        "strictly offline; cannot be combined with 'geoboundaries' listed in "
        "--offline-sources",
    ),
    ohm_cache_first: bool = typer.Option(
        False,
        "--ohm-cache-first/--no-ohm-cache-first",
        help="OHM-only mixed mode: read step 09 responses from "
        "<--offline-data-directory>/openhistoricalmap/ before the step cache, "
        "then query OHM online for missing responses",
    ),
    contour_review_file: str | None = typer.Option(
        None,
        help="Versioned JSON sidecar of human contour decisions (entity, COG row, candidate and rules hashes)",
    ),
    contour_rules_version: str = typer.Option(
        "cog-contours-2026-01",
        help="Version of the automatic contour resolution rules",
    ),
    previous_manifest_file: str | None = typer.Option(
        None,
        help="Previous 18_processing/manifest.json used for annual delta and decision reuse checks",
    ),
    threads: int = typer.Option(1, help="Number of threads to use"),
    duckdb_extension_directory: str | None = typer.Option(
        None, help="Directory for DuckDB extensions"
    ),
    duckdb_memory_limit: str = typer.Option(
        "10GB", help="Total memory limit for DuckDB"
    ),
    duckdb_max_temp_directory_size: str = typer.Option(
        "50GB", help="Maximum size for DuckDB temporary directory"
    ),
    loglevel: str = typer.Option("INFO", help="Logging level"),
    log_stdout: bool = typer.Option(
        True,
        "--log-stdout/--no-log-stdout",
        help="Emit log messages to stdout",
    ),
    log_file: str | None = typer.Option(
        None,
        help="Path to a log file; if set, log messages are also written to this file",
    ),
):
    collect_geo_data(
        acquisition_config_file=acquisition_config_file,
        exceptions_handler_config_file=exceptions_handler_config_file,
        working_directory=working_directory,
        overwrite_working_directory=overwrite_working_directory,
        offline=offline,
        offline_data_directory=offline_data_directory,
        offline_sources=offline_sources,
        overpass_cache_first=overpass_cache_first,
        qlever_cache_first=qlever_cache_first,
        overpass_retry_failed=overpass_retry_failed,
        geoboundaries_cache_first=geoboundaries_cache_first,
        ohm_cache_first=ohm_cache_first,
        contour_review_file=contour_review_file,
        contour_rules_version=contour_rules_version,
        previous_manifest_file=previous_manifest_file,
        threads=threads,
        duckdb_extension_directory=duckdb_extension_directory,
        duckdb_memory_limit=duckdb_memory_limit,
        duckdb_max_temp_directory_size=duckdb_max_temp_directory_size,
        loglevel=loglevel,
        log_stdout=log_stdout,
        log_file=log_file,
    )


@app.command("cache")
def cmd_cache(
    working_directory: str | None = typer.Option(
        None,
        help="Working directory to export the raw data from (the last "
        "computation); defaults to ./output",
    ),
    destination: str = typer.Option(
        ...,
        help="Cache destination: a local directory path, or an S3 URI "
        "('s3://bucket/prefix'). The raw files of each source (steps 01, 02, "
        "06, 08, 09, 10) are exported in the canonical offline layout "
        "(<dest>/insee/, <dest>/laposte/, <dest>/adminexpress/, "
        "<dest>/overpass/, <dest>/openhistoricalmap/, <dest>/geoboundaries/), "
        "together with the run-derived caches under <dest>/derived/, ready "
        "for --offline-data-directory. Failed acquisitions (error response "
        "manifests and their raw file) are not exported. Existing content "
        "is completely removed and replaced (confirmation prompt unless "
        "--force)",
    ),
    force: bool = typer.Option(
        False,
        "--force",
        help="Do not prompt: delete the existing destination content and "
        "replace it without confirmation",
    ),
    s3_endpoint_url: str | None = typer.Option(
        None,
        help="S3-compatible server endpoint URL; defaults to the "
        "AWS_ENDPOINT_URL environment variable or the profile configuration",
    ),
    s3_region: str | None = typer.Option(
        None,
        help="S3 region; defaults to the AWS_REGION/AWS_DEFAULT_REGION "
        "environment variables or the profile configuration",
    ),
    s3_access_key_id: str | None = typer.Option(
        None,
        help="S3 access key ID; defaults to the AWS_ACCESS_KEY_ID environment "
        "variable or the credential chain (shared credentials file, IAM role)",
    ),
    s3_secret_access_key: str | None = typer.Option(
        None,
        help="S3 secret access key; defaults to the AWS_SECRET_ACCESS_KEY "
        "environment variable or the credential chain (shared credentials "
        "file, IAM role)",
    ),
    s3_session_token: str | None = typer.Option(
        None,
        help="S3 session token; defaults to the AWS_SESSION_TOKEN environment "
        "variable or the credential chain",
    ),
    loglevel: str = typer.Option("INFO", help="Logging level"),
    log_stdout: bool = typer.Option(
        True,
        "--log-stdout/--no-log-stdout",
        help="Emit log messages to stdout",
    ),
    log_file: str | None = typer.Option(
        None,
        help="Path to a log file; if set, log messages are also written to this file",
    ),
):
    if working_directory is None:
        working_directory = str(Path.cwd() / "output")
    cache_raw_data(
        working_directory=working_directory,
        destination=destination,
        force=force,
        s3_endpoint_url=s3_endpoint_url,
        s3_region=s3_region,
        s3_access_key_id=s3_access_key_id,
        s3_secret_access_key=s3_secret_access_key,
        s3_session_token=s3_session_token,
        loglevel=loglevel,
        log_stdout=log_stdout,
        log_file=log_file,
    )


@app.command("restore")
def cmd_restore(
    source: str = typer.Option(
        ...,
        "--from",
        help="Raw-data cache to restore (as stored by 'cache'): a local "
        "directory path, or an S3 URI ('s3://bucket/prefix')",
    ),
    target: str = typer.Option(
        ...,
        "--to",
        help="Local directory to restore the raw-data cache into (e.g. to "
        "feed it back to 'collect --offline --offline-data-directory'); "
        "existing content is completely removed (confirmation prompt unless "
        "--force)",
    ),
    force: bool = typer.Option(
        False,
        "--force",
        help="Do not prompt: delete the existing target content and restore "
        "without confirmation",
    ),
    s3_endpoint_url: str | None = typer.Option(
        None,
        help="S3-compatible server endpoint URL; defaults to the "
        "AWS_ENDPOINT_URL environment variable or the profile configuration",
    ),
    s3_region: str | None = typer.Option(
        None,
        help="S3 region; defaults to the AWS_REGION/AWS_DEFAULT_REGION "
        "environment variables or the profile configuration",
    ),
    s3_access_key_id: str | None = typer.Option(
        None,
        help="S3 access key ID; defaults to the AWS_ACCESS_KEY_ID environment "
        "variable or the credential chain (shared credentials file, IAM role)",
    ),
    s3_secret_access_key: str | None = typer.Option(
        None,
        help="S3 secret access key; defaults to the AWS_SECRET_ACCESS_KEY "
        "environment variable or the credential chain (shared credentials "
        "file, IAM role)",
    ),
    s3_session_token: str | None = typer.Option(
        None,
        help="S3 session token; defaults to the AWS_SESSION_TOKEN environment "
        "variable or the credential chain",
    ),
    loglevel: str = typer.Option("INFO", help="Logging level"),
    log_stdout: bool = typer.Option(
        True,
        "--log-stdout/--no-log-stdout",
        help="Emit log messages to stdout",
    ),
    log_file: str | None = typer.Option(
        None,
        help="Path to a log file; if set, log messages are also written to this file",
    ),
):
    restore_cache(
        source=source,
        target=target,
        force=force,
        s3_endpoint_url=s3_endpoint_url,
        s3_region=s3_region,
        s3_access_key_id=s3_access_key_id,
        s3_secret_access_key=s3_secret_access_key,
        s3_session_token=s3_session_token,
        loglevel=loglevel,
        log_stdout=log_stdout,
        log_file=log_file,
    )


@app.command("annotate")
def cmd_annotate(
    working_directory: str = typer.Option(
        "output",
        "--working-directory",
        help="Working directory containing the completed contour steps (default: ./output)",
    ),
    review_file: str | None = typer.Option(
        None,
        "--review-file",
        help="Versioned JSON decision sidecar; defaults to <working-directory>/18_processing/contour_review.json",
    ),
    host: str = typer.Option("127.0.0.1", help="Interface on which the local HTTP server listens"),
    port: int = typer.Option(5004, min=1, max=65535, help="Local HTTP port"),
    rules_version: str = typer.Option(
        "cog-contours-2026-01",
        help="Version of the automatic contour resolution rules",
    ),
    reviewer: str | None = typer.Option(
        None,
        help="Reviewer name stored in each decision; defaults to the current OS user",
    ),
    prepare_only: bool = typer.Option(
        False,
        "--prepare-only",
        help="Prepare and validate the review dataset, print its counts, and exit without starting the server",
    ),
    loglevel: str = typer.Option("INFO", help="Logging level"),
    log_stdout: bool = typer.Option(
        True,
        "--log-stdout/--no-log-stdout",
        help="Emit log messages to stdout",
    ),
    log_file: str | None = typer.Option(
        None,
        help="Path to a log file; if set, log messages are also written to this file",
    ),
):
    """Launch the local map application for current contour review candidates."""

    configure_logging(loglevel=loglevel, log_stdout=log_stdout, log_file=log_file)
    try:
        result = run_annotation(
            working_directory=working_directory,
            review_file=review_file,
            host=host,
            port=port,
            rules_version=rules_version,
            reviewer=reviewer,
            prepare_only=prepare_only,
        )
    except (FileNotFoundError, ValueError, TypeError) as error:
        raise typer.BadParameter(str(error)) from error
    if result is not None:
        print(
            json.dumps(
                {
                    "rules_version": result["rules_version"],
                    "counts": result["counts"],
                },
                ensure_ascii=False,
            )
        )


if __name__ == "__main__":
    app()
