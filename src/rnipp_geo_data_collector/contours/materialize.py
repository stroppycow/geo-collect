"""Step 18 — materialize validated COG contours and final reports."""

from __future__ import annotations

import json
import logging
import os
from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import Any

import duckdb

from ..metadata import (
    BooleanColumnDataType,
    GeometryColumnDataType,
    GeoParquetFileMetadata,
    InfoCurrentStoredData,
    StringColumnDataType,
)
from .coherence import withhold_incoherent_contours
from .deduction import DERIVED_SOURCE, completed_event_uris
from .entities import (
    CHAIN_REGISTRY_KEYS,
    ENTITY_TYPES,
    IDENTITY_REGISTRY_KEYS,
    OUTPUT_FILENAMES,
    EntityCatalog,
    load_entity_catalog,
)
from .history import _ensure_candidate_table, make_historical_proposals
from .model import (
    DEFAULT_RULES_VERSION,
    NON_COG_ROW_COLUMNS,
    file_hash,
    load_review_decisions,
    merge_review_decisions,
    previous_review_decisions,
    stable_hash,
    write_json_atomic,
)
from .reports import annual_delta_rows, build_run_manifest, write_csv_atomic
from .resolution import (
    AssignmentComputation,
    compute_assignments,
    load_candidate_info,
    write_assignment_tables,
)
from .spatial_quality import spatial_quality_issues

logger = logging.getLogger(__name__)

FINAL_COMMON_COLUMNS = (
    "geometry",
    "geometry_source",
    "geometry_method",
    "provenance_id",
    "approximation",
    "source_period",
    "review_status",
    "review_reason",
)
DERIVED_COLUMNS = NON_COG_ROW_COLUMNS | set(FINAL_COMMON_COLUMNS)


def _sql_path(path: Path) -> str:
    return str(path.resolve()).replace("'", "''")


def _merge_reports(
    output_dir: Path,
    computation: AssignmentComputation,
    *,
    proposals: list[dict[str, Any]],
    history_issues: list[dict[str, str]],
    reviewed_proposal_ids: set[str],
    reviewed_proposal_reasons: set[tuple[str, str]],
    completed_events: set[str] | None = None,
    spatial_issues: Sequence[dict[str, str]] = (),
) -> dict[str, Path]:
    """Build final reports from current findings, never from stale unions."""

    review_rows = list(computation.review_queue)
    resolved_proposal_ids: set[str] = set()
    resolved_proposal_reasons: set[tuple[str, str]] = set()
    completed_events = completed_events or set()
    for proposal in proposals:
        if proposal.get("event_uri") in completed_events:
            # Every entity in this qualified event now has a validated contour;
            # there is no unresolved geometric question left to annotate.
            resolved_proposal_ids.add(proposal["proposal_id"])
            resolved_proposal_reasons.add(
                (
                    str(proposal.get("entity_uri") or ""),
                    str(proposal.get("reason") or ""),
                )
            )
            continue
        resolved_candidate_id = computation.resolved.get(
            proposal.get("entity_key", "")
        )
        if resolved_candidate_id and resolved_candidate_id in json.loads(
            proposal.get("candidate_ids") or "[]"
        ):
            # A source-based proposal is resolved when one of its direct
            # candidates was selected, either automatically or by an exact
            # human decision.  Do not reintroduce it as a pending review row.
            resolved_proposal_ids.add(proposal["proposal_id"])
            resolved_proposal_reasons.add(
                (
                    str(proposal.get("entity_uri") or ""),
                    str(proposal.get("reason") or ""),
                )
            )
    for proposal in proposals:
        if proposal.get("status") not in {"incomplete", "needs_review"}:
            continue
        proposal_id = proposal.get("proposal_id")
        if proposal_id in reviewed_proposal_ids or proposal_id in resolved_proposal_ids:
            continue
        review_rows.append(
            {
                "entity_key": proposal.get("entity_key"),
                "entity_uri": proposal.get("entity_uri"),
                "cog_row_hash": proposal.get("cog_row_hash"),
                "candidate_id": "",
                "candidate_hash": "",
                "review_key": proposal.get("proposal_id"),
                "reason": f"{proposal.get('operation')}: {proposal.get('reason')}",
            }
        )
    review_fields = ["entity_key", "entity_uri", "cog_row_hash", "candidate_id", "candidate_hash", "review_key", "reason"]
    review_unique = {
        (row.get("entity_key"), row.get("candidate_id"), row.get("review_key"), row.get("reason")): row
        for row in review_rows
    }
    review_path = write_csv_atomic(
        output_dir / "review_queue.csv",
        review_fields,
        [review_unique[key] for key in sorted(review_unique, key=lambda key: tuple(str(part) for part in key))],
    )

    proposal_issue_codes = {
        "historical_proposal_review",
        "incomplete_historical_proposal",
    }
    quality_rows = [*computation.quality_issues, *spatial_issues]
    suppressed_proposal_reasons = (
        reviewed_proposal_reasons | resolved_proposal_reasons
    )
    quality_rows.extend(
        issue
        for issue in history_issues
        if not (
            issue.get("code") in proposal_issue_codes
            and (issue.get("entity_uri"), issue.get("message"))
            in suppressed_proposal_reasons
        )
    )
    quality_fields = ["severity", "code", "entity_uri", "candidate_id", "message"]
    quality_unique = {
        (row.get("severity"), row.get("code"), row.get("entity_uri"), row.get("candidate_id"), row.get("message")): row
        for row in quality_rows
    }
    quality_path = write_csv_atomic(
        output_dir / "quality_report.csv",
        quality_fields,
        [quality_unique[key] for key in sorted(quality_unique, key=lambda key: tuple(str(part) for part in key))],
    )
    return {"review_queue": review_path, "quality_report": quality_path}


def _create_entity_status(
    connection: duckdb.DuckDBPyConnection,
    catalog: EntityCatalog,
    computation: AssignmentComputation,
) -> None:
    connection.execute("DROP TABLE IF EXISTS contour_entity_status")
    connection.execute(
        """
        CREATE TABLE contour_entity_status (
            entity_key VARCHAR,
            review_status VARCHAR,
            review_reason VARCHAR
        )
        """
    )
    connection.executemany(
        "INSERT INTO contour_entity_status VALUES (?, ?, ?)",
        [
            (
                row["entity_key"],
                "validated" if row["entity_key"] in computation.resolved else "needs_review",
                None if row["entity_key"] in computation.resolved else computation.entity_reasons.get(row["entity_key"], "no validated contour"),
            )
            for row in catalog.rows
        ],
    )


def _base_columns(metadata: Any) -> list[str]:
    return [
        column.name
        for column in metadata.colnames
        if column.name not in DERIVED_COLUMNS
    ]


def _final_metadata(metadata: Any, path: Path) -> GeoParquetFileMetadata:
    columns = [
        column
        for column in metadata.colnames
        if column.name not in DERIVED_COLUMNS
    ]
    columns.extend(
        [
            GeometryColumnDataType(name="geometry"),
            StringColumnDataType(name="geometry_source"),
            StringColumnDataType(name="geometry_method"),
            StringColumnDataType(name="provenance_id"),
            BooleanColumnDataType(name="approximation"),
            StringColumnDataType(name="source_period"),
            StringColumnDataType(name="review_status"),
            StringColumnDataType(name="review_reason"),
        ]
    )
    return GeoParquetFileMetadata(path=path, colnames=columns)


def _export_one(
    connection: duckdb.DuckDBPyConnection,
    catalog: EntityCatalog,
    registry_key: str,
    output_dir: Path,
) -> tuple[Path, GeoParquetFileMetadata, int]:
    """Export one registry to a temporary Parquet and validate it."""

    metadata = catalog.metadata[registry_key]
    columns = _base_columns(metadata)
    if not columns:
        raise ValueError(f"No COG variables available for {registry_key}")
    quoted_columns = ", ".join(f't."{column}"' for column in columns)
    entity_key_expression = f"'{registry_key}' || '|' || t.uri"
    import_query = metadata.get_duckdb_sql_import_query(keep_colnames=columns)
    # Use an alias for the source relation so all original variables retain
    # their names and types.  The geometry comes only from the selected
    # validated candidate; old step-07/08 geometry columns are not reused.
    select_sql = f"""
        SELECT
            {quoted_columns},
            CAST(c.geometry AS GEOMETRY('OGC:CRS84')) AS geometry,
            p.source AS geometry_source,
            p.geometry_method AS geometry_method,
            p.provenance_id AS provenance_id,
            p.approximation AS approximation,
            p.source_period AS source_period,
            s.review_status AS review_status,
            s.review_reason AS review_reason
        FROM ({import_query}) t
        JOIN contour_entity_status s ON s.entity_key = {entity_key_expression}
        LEFT JOIN contour_assignments a
            ON a.entity_key = {entity_key_expression}
            AND a.decision IN ('auto_accept', 'human_accept')
        LEFT JOIN contour_provenance p ON p.provenance_id = a.provenance_id
        LEFT JOIN contour_candidates c ON c.candidate_id = a.candidate_id
        ORDER BY t.insee_code, t.start_date, t.uri
    """
    destination = output_dir / OUTPUT_FILENAMES[registry_key]
    temporary = destination.with_name(f".{destination.name}.tmp.parquet")
    if temporary.exists():
        temporary.unlink()
    connection.execute(f"COPY ({select_sql}) TO '{_sql_path(temporary)}' (FORMAT PARQUET)")
    try:
        counts = connection.execute(
            f"""
            SELECT
                count(*),
                count(*) FILTER (WHERE geometry IS NOT NULL),
                count(*) FILTER (
                    WHERE geometry IS NOT NULL AND (
                        NOT ST_IsValid(CAST(geometry AS GEOMETRY('OGC:CRS84')))
                        OR ST_IsEmpty(CAST(geometry AS GEOMETRY('OGC:CRS84')))
                        OR ST_CRS(CAST(geometry AS GEOMETRY('OGC:CRS84'))) IS NULL
                        OR ST_CRS(CAST(geometry AS GEOMETRY('OGC:CRS84'))) NOT IN ('OGC:CRS84', 'EPSG:4326')
                    )
                ),
                count(*) FILTER (
                    WHERE geometry IS NOT NULL AND (
                        geometry_source IS NULL OR geometry_method IS NULL
                        OR provenance_id IS NULL OR approximation IS NULL
                        OR source_period IS NULL
                        OR review_status IS DISTINCT FROM 'validated'
                    )
                )
            FROM read_parquet('{_sql_path(temporary)}')
            """
        ).fetchone()
        if counts is None:
            raise RuntimeError(f"Unable to validate {registry_key} output")
        total, with_geometry, invalid, missing_provenance = counts
        expected_row = connection.execute(
            f"SELECT count(*) FROM ({import_query})"
        ).fetchone()
        if expected_row is None:
            raise RuntimeError(f"Unable to count the source rows of {registry_key}")
        expected = expected_row[0]
        if total != expected:
            raise RuntimeError(f"{registry_key}: expected {expected} rows, wrote {total}")
        if invalid:
            raise RuntimeError(f"{registry_key}: {invalid} invalid final geometries (BLOQUANT)")
        if missing_provenance:
            raise RuntimeError(f"{registry_key}: {missing_provenance} final geometries lack provenance (BLOQUANT)")
        # Check the provenance table itself, not only the denormalized columns.
        orphan_row = connection.execute(
            f"""
            SELECT count(*)
            FROM read_parquet('{_sql_path(temporary)}') f
            LEFT JOIN contour_assignments a ON a.provenance_id = f.provenance_id
            LEFT JOIN contour_provenance p ON p.provenance_id = f.provenance_id
            LEFT JOIN contour_candidates c ON c.candidate_id = a.candidate_id
            WHERE f.geometry IS NOT NULL AND (
                p.provenance_id IS NULL OR a.assignment_id IS NULL OR c.candidate_id IS NULL
                OR p.source IS NULL OR p.source_id IS NULL
                OR p.source_snapshot IS NULL OR p.source_hash IS NULL
                OR p.geometry_hash IS NULL OR p.geometry_method IS NULL
                OR p.candidate_hash IS NULL OR p.cog_row_hash IS NULL
                OR p.rules_version IS NULL OR p.approximation IS NULL
                OR p.source_period IS NULL
                OR p.entity_uri IS DISTINCT FROM f.uri
                OR p.candidate_id IS DISTINCT FROM c.candidate_id
                OR p.candidate_hash IS DISTINCT FROM c.candidate_hash
                OR p.cog_row_hash IS DISTINCT FROM c.cog_row_hash
                OR p.source IS DISTINCT FROM c.source
                OR p.source_id IS DISTINCT FROM c.source_id
                OR p.source_snapshot IS DISTINCT FROM c.source_snapshot
                OR p.source_hash IS DISTINCT FROM c.source_hash
                OR p.geometry_hash IS DISTINCT FROM c.geometry_hash
                OR p.geometry_hash IS DISTINCT FROM sha256(
                    ST_AsBinary(CAST(f.geometry AS GEOMETRY('OGC:CRS84')))
                )
                OR p.approximation IS DISTINCT FROM c.approximation
                OR p.source_period IS DISTINCT FROM c.source_period
                OR a.entity_uri IS DISTINCT FROM c.entity_uri
                OR a.cog_row_hash IS DISTINCT FROM c.cog_row_hash
                OR a.candidate_hash IS DISTINCT FROM c.candidate_hash
                OR a.rules_version IS DISTINCT FROM p.rules_version
            )
            """
        ).fetchone()
        if orphan_row is None:
            raise RuntimeError(f"Unable to validate provenance for {registry_key}")
        orphan_provenance = orphan_row[0]
        if orphan_provenance:
            raise RuntimeError(f"{registry_key}: {orphan_provenance} invalid provenance bindings")
        os.replace(temporary, destination)
    finally:
        if temporary.exists():
            temporary.unlink()
    final_metadata = _final_metadata(metadata, destination)
    return destination, final_metadata, int(with_geometry)


def _coverage_rows(
    connection: duckdb.DuckDBPyConnection,
    output_paths: Mapping[str, Path],
    *,
    historical: bool,
) -> list[dict[str, Any]]:
    rows: list[dict[str, Any]] = []
    for registry_key, path in sorted(output_paths.items()):
        entity_type = ENTITY_TYPES[registry_key]
        date_predicate = "end_date IS NOT NULL" if historical else "end_date IS NULL"
        group_column = "geometry_method" if historical else "geometry_source"
        result = connection.execute(
            f"""
            SELECT
                COALESCE({group_column}, 'none') AS method_or_source,
                review_status,
                count(*) AS row_count
            FROM read_parquet('{_sql_path(path)}')
            WHERE {date_predicate}
            GROUP BY {group_column}, review_status
            ORDER BY {group_column}, review_status
            """
        ).fetchall()
        for method_or_source, review_status, count in result:
            rows.append(
                {
                    "entity_type": entity_type,
                    "period": "historical" if historical else "current",
                    "geometry_method" if historical else "geometry_source": method_or_source,
                    "review_status": review_status,
                    "row_count": count,
                }
            )
    return rows


def _cache_hashes(working_directory: Path) -> dict[str, str]:
    result: dict[str, str] = {}
    for step in (
        "01_processing",
        "02_processing",
        "06_processing",
        "08_processing",
        "09_processing",
        "10_processing",
    ):
        for name in ("raw", "raw_cadastre", "raw_wikidata"):
            raw_dir = working_directory / step / name
            if not raw_dir.is_dir():
                continue
            for path in sorted(item for item in raw_dir.rglob("*") if item.is_file()):
                result[path.relative_to(working_directory).as_posix()] = file_hash(path)
    return result


def _decision_map(decisions: list[dict[str, Any]]) -> dict[str, dict[str, Any]]:
    result: dict[str, dict[str, Any]] = {}
    for decision in decisions:
        key = stable_hash(
            {
                "entity_uri": decision.get("entity_uri"),
                "cog_row_hash": decision.get("cog_row_hash"),
                "candidate_id": decision.get("candidate_id"),
                "candidate_hash": decision.get("candidate_hash"),
                "rules_version": decision.get("rules_version"),
            }
        )
        result[key] = decision
    return result


def materialize_validated_contours(
    duckdb_connection: duckdb.DuckDBPyConnection,
    current_stored_data: InfoCurrentStoredData,
    output_dir: Path,
    *,
    review_file: str | Path | None = None,
    rules_version: str = DEFAULT_RULES_VERSION,
    previous_manifest: Mapping[str, Any] | None = None,
    config_hashes: Mapping[str, str] | None = None,
) -> dict[str, Path]:
    """Write validated per-type GeoParquet files, reports and manifest."""

    output_dir.mkdir(parents=True, exist_ok=True)
    if previous_manifest is None:
        candidate_previous = output_dir / "manifest.json"
        if candidate_previous.is_file():
            with candidate_previous.open(encoding="utf-8") as stream:
                previous_manifest = json.load(stream)
    _ensure_candidate_table(duckdb_connection, current_stored_data)
    catalog = load_entity_catalog(duckdb_connection, current_stored_data)
    candidate_info = load_candidate_info(duckdb_connection)
    current_decisions = load_review_decisions(
        review_file, rules_version=rules_version
    )
    annual_decisions = previous_review_decisions(
        previous_manifest, rules_version=rules_version
    )
    decisions = merge_review_decisions(current_decisions, annual_decisions)
    previous_candidate_hashes = (
        previous_manifest.get("candidate_hashes", {})
        if previous_manifest is not None
        else None
    )
    computation = compute_assignments(
        catalog,
        candidate_info,
        decisions=decisions,
        rules_version=rules_version,
        previous_candidate_hashes=previous_candidate_hashes,
    )
    computation = withhold_incoherent_contours(
        duckdb_connection, catalog, computation
    )
    # Recompute current graph findings without review clones or automatic
    # deductions: neither may make its own successor frontier look complete.
    # Proposals of entities the fresh assignment settled are marked resolved
    # so they never re-enter the final review queue.
    source_candidate_info = [
        row
        for row in candidate_info
        if row.get("source") not in {"cog_graph", DERIVED_SOURCE}
    ]
    current_proposals, history_issues = make_historical_proposals(
        catalog,
        source_candidate_info,
        rules_version=rules_version,
        resolved=computation.resolved,
    )
    candidate_by_id = {
        str(row["candidate_id"]): row
        for row in candidate_info
        if row.get("candidate_id") is not None
    }
    completed_events = completed_event_uris(catalog, computation.resolved)
    reviewed_proposal_ids: set[str] = set()
    reviewed_proposal_reasons: set[tuple[str, str]] = set()
    for decision in computation.applied_decisions:
        candidate = candidate_by_id.get(str(decision.get("candidate_id")))
        if candidate is None or candidate.get("source") != "cog_graph":
            continue
        source_parts = str(candidate.get("source_id") or "").split(":", 2)
        if len(source_parts) >= 2 and source_parts[0] == "graph":
            reviewed_proposal_ids.add(source_parts[1])
        reason = candidate.get("review_reason")
        if reason:
            reviewed_proposal_reasons.add(
                (str(candidate.get("entity_uri") or ""), str(reason))
            )
    _create_entity_status(duckdb_connection, catalog, computation)
    # Persist the final technical tables before joining them for export.
    write_assignment_tables(duckdb_connection, current_stored_data, output_dir, computation)

    final_metadata: dict[str, GeoParquetFileMetadata] = {}
    output_paths: dict[str, Path] = {}
    geometry_counts: dict[str, int] = {}
    try:
        for registry_key in (*CHAIN_REGISTRY_KEYS, *IDENTITY_REGISTRY_KEYS):
            path, metadata, count = _export_one(
                duckdb_connection, catalog, registry_key, output_dir
            )
            output_paths[registry_key] = path
            final_metadata[registry_key] = metadata
            geometry_counts[registry_key] = count
    except Exception:
        # The registry is deliberately not repointed on a failed materialization.
        logger.exception("Validated contour materialization failed")
        raise

    # Coverage reports are derived from the actual final files.
    current_coverage = _coverage_rows(duckdb_connection, output_paths, historical=False)
    historical_coverage = _coverage_rows(duckdb_connection, output_paths, historical=True)
    coverage_path = write_csv_atomic(
        output_dir / "geometry_coverage.csv",
        ["entity_type", "period", "geometry_source", "review_status", "row_count"],
        current_coverage,
    )
    historical_coverage_path = write_csv_atomic(
        output_dir / "historical_geometry_coverage.csv",
        ["entity_type", "period", "geometry_method", "review_status", "row_count"],
        historical_coverage,
    )
    report_paths = _merge_reports(
        output_dir,
        computation,
        proposals=current_proposals,
        history_issues=history_issues,
        reviewed_proposal_ids=reviewed_proposal_ids,
        reviewed_proposal_reasons=reviewed_proposal_reasons,
        completed_events=completed_events,
        spatial_issues=spatial_quality_issues(
            duckdb_connection, catalog, computation.resolved
        ),
    )
    previous_decision_data = (previous_manifest or {}).get("decisions", {}) or {}
    previous_decisions = previous_decision_data.get("bindings", previous_decision_data)
    delta = annual_delta_rows(
        catalog.row_hashes,
        (previous_manifest or {}).get("cog_row_hashes", {}),
        previous_decisions=previous_decisions,
        current_decisions=_decision_map(computation.applied_decisions),
    )
    delta_path = write_csv_atomic(
        output_dir / "annual_delta.csv",
        ["change_type", "entity_uri", "previous_cog_row_hash", "cog_row_hash", "decision_status", "reason", "decision_key"],
        delta,
    )

    # Only now repoint the public COG registry keys.  A failed export leaves
    # them pointing at the last valid intermediate inputs.
    for registry_key, metadata in final_metadata.items():
        current_stored_data.replace_data(key=registry_key, value=metadata)

    working_directory = output_dir.parent
    input_hashes = {
        registry_key: file_hash(metadata.path)
        for registry_key, metadata in catalog.metadata.items()
    }
    source_keys = {
        key
        for key in current_stored_data.data
        if key.startswith(("cog_step07_", "geoboundaries_"))
        or key
        in {
            "contour_candidates_osm",
            "contour_candidates_ohm",
            "contour_candidates_french_communes",
            "morocco_protectorate_1943_1956",
            "tunisia_protectorate_1943_1956",
            "algeria_departments_1943_1962",
            "former_colonies_1943_2007",
            "foreign_territories_1943_current",
        }
    }
    for key in sorted(source_keys):
        metadata = current_stored_data.get_data(key)
        if metadata.path.is_file():
            input_hashes[f"source/{key}"] = file_hash(metadata.path)
    curated_root = Path(__file__).resolve().parents[3] / "config" / "external"
    if curated_root.is_dir():
        for path in sorted(item for item in curated_root.rglob("*") if item.is_file()):
            input_hashes[f"curated/{path.relative_to(curated_root).as_posix()}"] = file_hash(path)
    snapshots: dict[str, list[str]] = {}
    for row in computation.provenance:
        source = str(row.get("source") or "unknown")
        snapshot = str(row.get("source_snapshot") or "unknown")
        snapshots.setdefault(source, [])
        if snapshot not in snapshots[source]:
            snapshots[source].append(snapshot)
    for values in snapshots.values():
        values.sort()
    technical_paths = [
        current_stored_data.get_data(key).path
        for key in (
            "contour_candidates",
            "contour_assignments",
            "contour_provenance",
            "historical_contour_proposals",
        )
        if key in current_stored_data.data
    ]
    output_hashes = {
        path.name: file_hash(path)
        for path in sorted(
            [
                *output_paths.values(),
                *report_paths.values(),
                coverage_path,
                historical_coverage_path,
                delta_path,
                *technical_paths,
            ],
            key=lambda item: item.name,
        )
    }
    cog_snapshot = stable_hash(
        {
            key: file_hash(metadata.path)
            for key, metadata in sorted(catalog.metadata.items())
        }
    )
    manifest = build_run_manifest(
        rules_version=rules_version,
        cog_millesime=max((str(row["start_date"]) for row in catalog.rows if row["end_date"] is None), default=None),
        cog_snapshot=cog_snapshot,
        inputs=input_hashes,
        snapshots=snapshots,
        configs={
            "period_convention": "end_exclusive",
            "rules_version": rules_version,
            "review_sidecar_hash": file_hash(review_file) if review_file and Path(review_file).is_file() else None,
            **(config_hashes or {}),
        },
        cache=_cache_hashes(working_directory),
        decisions={
            "sidecar_hash": file_hash(review_file) if review_file and Path(review_file).is_file() else None,
            "count": len(computation.applied_decisions),
            "sidecar_count": len(current_decisions),
            "bindings": _decision_map(computation.applied_decisions),
        },
        cog_row_hashes=catalog.row_hashes,
        candidate_hashes={
            str(row["candidate_id"]): str(row["candidate_hash"])
            for row in candidate_info
            if row.get("candidate_id") is not None
            and row.get("candidate_hash") is not None
        },
        outputs=output_hashes,
    )
    manifest_path = output_dir / "manifest.json"
    write_json_atomic(manifest_path, manifest)
    logger.info(
        "Validated contours materialized in %s (%d final geometries)",
        output_dir,
        sum(geometry_counts.values()),
    )
    return {
        **output_paths,
        "review_queue": report_paths["review_queue"],
        "quality_report": report_paths["quality_report"],
        "geometry_coverage": coverage_path,
        "historical_geometry_coverage": historical_coverage_path,
        "annual_delta": delta_path,
        "manifest": manifest_path,
    }
