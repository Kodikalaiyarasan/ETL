"""DuckDB warehouse connection helpers and schema/view initialization."""

from __future__ import annotations

import logging
from pathlib import Path

import duckdb

from src.config import DEFAULT_DB_PATH, DEFAULT_SQL_VIEWS_PATH

logger = logging.getLogger(__name__)


def connect_warehouse(db_path: Path | None = None) -> duckdb.DuckDBPyConnection:
    """Open a DuckDB connection, creating parent directories if needed."""
    target = db_path or DEFAULT_DB_PATH
    target.parent.mkdir(parents=True, exist_ok=True)
    conn = duckdb.connect(str(target))
    logger.debug("Connected to DuckDB warehouse at %s", target)
    return conn


def init_warehouse_tables(conn: duckdb.DuckDBPyConnection) -> None:
    """Ensure core metadata, quarantine, and DQ check tables exist."""
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS pipeline_runs (
            run_id VARCHAR PRIMARY KEY,
            started_at TIMESTAMP WITH TIME ZONE,
            completed_at TIMESTAMP WITH TIME ZONE,
            status VARCHAR,
            catalog_version VARCHAR,
            total_rows BIGINT,
            passed_rows BIGINT,
            quarantined_rows BIGINT,
            pass_rate_pct DOUBLE
        );
        """
    )

    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS quarantine_records (
            run_id VARCHAR,
            source_name VARCHAR,
            record_id VARCHAR,
            failure_reason VARCHAR,
            failure_detail VARCHAR,
            all_reasons_json VARCHAR,
            raw_sku VARCHAR,
            normalized_sku VARCHAR,
            candidate_sku VARCHAR,
            match_confidence DOUBLE,
            _raw_row_hash VARCHAR,
            _source_file VARCHAR,
            _raw_row_number BIGINT,
            _ingested_at VARCHAR,
            raw_payload_json VARCHAR
        );
        """
    )

    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS dq_check_results (
            run_id VARCHAR,
            checked_at VARCHAR,
            source_name VARCHAR,
            check_name VARCHAR,
            check_category VARCHAR,
            status VARCHAR,
            observed_value VARCHAR,
            threshold_value VARCHAR,
            details VARCHAR
        );
        """
    )


def apply_analytics_views(
    conn: duckdb.DuckDBPyConnection,
    sql_path: Path | None = None,
) -> list[str]:
    """Execute analytics SQL views file and return created view names."""
    path = sql_path or DEFAULT_SQL_VIEWS_PATH
    if not path.exists():
        raise FileNotFoundError(f"Analytics views SQL file not found: {path}")
    sql_text = path.read_text(encoding="utf-8")
    conn.execute(sql_text)
    rows = conn.execute(
        """
        SELECT table_name
        FROM information_schema.tables
        WHERE table_type = 'VIEW'
          AND table_schema = 'main'
        ORDER BY table_name
        """
    ).fetchall()
    view_names = [row[0] for row in rows]
    logger.info("Applied analytics views (%d): %s", len(view_names), ", ".join(view_names))
    return view_names

