"""Immutable raw CSV ingestion into DuckDB staging tables with lineage metadata."""

from __future__ import annotations

import hashlib
import json
import logging
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import duckdb
import pandas as pd

from src.config import PROJECT_ROOT, SourceCatalog, SourceConfig

logger = logging.getLogger(__name__)


class SchemaDriftError(RuntimeError):
    """Raised when a critical schema contract break prevents safe ingestion."""


@dataclass
class IngestResult:
    source_name: str
    file_path: Path
    staging_table: str
    row_count: int
    missing_columns: list[str] = field(default_factory=list)
    extra_columns: list[str] = field(default_factory=list)
    file_age_hours: float = 0.0
    sla_breached: bool = False


def compute_row_hash(payload: dict[str, Any]) -> str:
    """Compute a deterministic SHA-256 hash for a raw row dictionary."""
    canonical = json.dumps(payload, sort_keys=True, separators=(",", ":"), ensure_ascii=True)
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def _quote_ident(identifier: str) -> str:
    return '"' + identifier.replace('"', '""') + '"'


def validate_source_schema(
    df_columns: list[str],
    source: SourceConfig,
    strict_extra_columns: bool = False,
) -> tuple[list[str], list[str]]:
    """Compare raw file columns against source catalog.

    Missing required/expected columns raise SchemaDriftError immediately so
    broken upstream feeds fail loudly instead of propagating corrupt data.
    """
    actual_set = set(df_columns)
    required_set = set(source.required_columns)
    expected_set = set(source.expected_columns)

    missing_required = sorted(required_set - actual_set)
    missing_expected = sorted(expected_set - actual_set)
    extra_columns = sorted(actual_set - expected_set)

    if missing_required:
        raise SchemaDriftError(
            f"[{source.name}] Critical schema drift: missing required column(s) "
            f"{missing_required}. Found columns: {df_columns}"
        )
    if missing_expected:
        raise SchemaDriftError(
            f"[{source.name}] Schema drift: missing expected column(s) "
            f"{missing_expected}. Found columns: {df_columns}"
        )
    if extra_columns:
        msg = (
            f"[{source.name}] Schema drift warning: unexpected extra column(s) "
            f"{extra_columns} detected."
        )
        if strict_extra_columns:
            raise SchemaDriftError(msg)
        logger.warning(msg)

    return missing_expected, extra_columns


def _ensure_staging_table(
    conn: duckdb.DuckDBPyConnection,
    table_name: str,
    columns: list[str],
) -> None:
    """Create staging table if missing and evolve schema additively for extra columns."""
    quoted_table = _quote_ident(table_name)
    exists = conn.execute(
        """
        SELECT COUNT(*)
        FROM information_schema.tables
        WHERE table_schema = 'main' AND table_name = ?
        """,
        [table_name],
    ).fetchall()[0][0]

    if not exists:
        col_defs = ", ".join(f"{_quote_ident(col)} VARCHAR" for col in columns)
        conn.execute(f"CREATE TABLE {quoted_table} ({col_defs})")
        return

    existing_cols = {
        row[1]
        for row in conn.execute(f"PRAGMA table_info({quoted_table})").fetchall()
    }
    for col in columns:
        if col not in existing_cols:
            conn.execute(f"ALTER TABLE {quoted_table} ADD COLUMN {_quote_ident(col)} VARCHAR")


def ingest_source(
    conn: duckdb.DuckDBPyConnection,
    source: SourceConfig,
    run_id: str,
    base_dir: Path | None = None,
    ingested_at: datetime | None = None,
    strict_extra_columns: bool = False,
) -> IngestResult:
    """Read a raw CSV faithfully as strings and append to its immutable staging table."""
    file_path = source.resolve_file_path(base_dir or PROJECT_ROOT)
    if not file_path.exists():
        raise FileNotFoundError(f"[{source.name}] Raw input file not found: {file_path}")

    ts = ingested_at or datetime.now(timezone.utc)
    ts_iso = ts.isoformat()

    # Check refresh SLA based on file modification timestamp
    mtime = datetime.fromtimestamp(file_path.stat().st_mtime, tz=timezone.utc)
    file_age_hours = max(0.0, (ts - mtime).total_seconds() / 3600.0)
    sla_breached = file_age_hours > float(source.refresh_sla_hours)
    if sla_breached:
        logger.warning(
            "[%s] Refresh SLA exceeded: file age %.2fh > SLA %dh",
            source.name,
            file_age_hours,
            source.refresh_sla_hours,
        )

    raw_df = pd.read_csv(file_path, dtype=str, keep_default_na=False)
    missing_cols, extra_cols = validate_source_schema(
        list(raw_df.columns),
        source,
        strict_extra_columns=strict_extra_columns,
    )

    records: list[dict[str, str]] = []
    source_cols = list(raw_df.columns)
    for row_idx, row in enumerate(raw_df.to_dict(orient="records"), start=1):
        row_payload = {col: str(row.get(col, "")) for col in source_cols}
        row_hash = compute_row_hash(row_payload)
        enriched = dict(row_payload)
        enriched["_run_id"] = run_id
        enriched["_ingested_at"] = ts_iso
        enriched["_source_file"] = str(file_path.name)
        enriched["_raw_row_number"] = str(row_idx)
        enriched["_raw_row_hash"] = row_hash
        records.append(enriched)

    meta_cols = ["_run_id", "_ingested_at", "_source_file", "_raw_row_number", "_raw_row_hash"]
    all_cols = source_cols + meta_cols
    _ensure_staging_table(conn, source.staging_table, all_cols)

    if records:
        stg_df = pd.DataFrame(records, columns=all_cols)
        conn.register("_tmp_stg_df", stg_df)
        try:
            col_list = ", ".join(_quote_ident(col) for col in all_cols)
            conn.execute(
                f"INSERT INTO {_quote_ident(source.staging_table)} ({col_list}) "
                f"SELECT {col_list} FROM _tmp_stg_df"
            )
        finally:
            conn.unregister("_tmp_stg_df")

    logger.info(
        "[%s] Ingested %d raw rows into %s (run_id=%s, extra_cols=%d)",
        source.name,
        len(records),
        source.staging_table,
        run_id,
        len(extra_cols),
    )
    return IngestResult(
        source_name=source.name,
        file_path=file_path,
        staging_table=source.staging_table,
        row_count=len(records),
        missing_columns=missing_cols,
        extra_columns=extra_cols,
        file_age_hours=round(file_age_hours, 2),
        sla_breached=sla_breached,
    )


def ingest_all_sources(
    conn: duckdb.DuckDBPyConnection,
    catalog: SourceCatalog,
    run_id: str,
    base_dir: Path | None = None,
    strict_extra_columns: bool = False,
) -> dict[str, IngestResult]:
    """Ingest all catalog-defined sources for a single pipeline run."""
    ts = datetime.now(timezone.utc)
    results: dict[str, IngestResult] = {}
    for source_name, source_cfg in catalog.sources.items():
        results[source_name] = ingest_source(
            conn=conn,
            source=source_cfg,
            run_id=run_id,
            base_dir=base_dir,
            ingested_at=ts,
            strict_extra_columns=strict_extra_columns,
        )
    return results

