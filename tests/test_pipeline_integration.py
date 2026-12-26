"""End-to-end integration tests for the full reconciliation pipeline."""

from __future__ import annotations

import json
from pathlib import Path

import duckdb

from src.cli import run_pipeline
from src.config import DEFAULT_CATALOG_PATH, DEFAULT_SQL_VIEWS_PATH


def test_full_pipeline_end_to_end(synthetic_workspace: Path) -> None:
    db_path = synthetic_workspace / "data" / "warehouse.duckdb"
    reports_dir = synthetic_workspace / "reports"

    scorecard = run_pipeline(
        catalog_path=DEFAULT_CATALOG_PATH,
        db_path=db_path,
        reports_dir=reports_dir,
        sql_views_path=DEFAULT_SQL_VIEWS_PATH,
        base_dir=synthetic_workspace,
    )

    overall = scorecard["overall"]
    assert overall["row_conservation_verified"] is True
    assert overall["total_rows"] == overall["passed_rows"] + overall["quarantined_rows"]
    assert overall["passed_rows"] > 0
    assert overall["quarantined_rows"] > 0
    assert 0.0 < overall["sim_vs_bench_coverage_pct"] < 100.0

    # Key failure reasons exercised by synthetic data generator
    reasons = set(scorecard["quarantine_by_reason"].keys())
    expected_reasons = {
        "DUP_EXACT_ROW",
        "DUP_KEY_CONFLICT",
        "MISSING_REQUIRED_VALUE",
        "OUT_OF_BOUNDS",
        "UNIT_MISMATCH_SUSPECTED",
        "VALUE_CONFLICT",
        "STALE_SIM_VERSION",
        "ORPHAN_SKU",
        "LATE_FUTURE_TIMESTAMP",
        "MONOTONIC_DATE_VIOLATION",
        "INVALID_ENUM_VALUE",
    }
    assert expected_reasons.issubset(reasons)

    # Zero critical DQ check failures
    assert scorecard["dq_checks"]["failed"] == 0

    # Verify artifacts exist and JSON parses cleanly
    json_path = reports_dir / "quality_scorecard.json"
    md_path = reports_dir / "quality_scorecard.md"
    png_path = reports_dir / "dq_summary.png"
    assert json_path.exists()
    assert md_path.exists()
    assert png_path.exists() and png_path.stat().st_size > 10_000

    loaded_json = json.loads(json_path.read_text(encoding="utf-8"))
    assert loaded_json["run_id"] == scorecard["run_id"]

    # Verify DuckDB tables and SQL analytics views return coherent results
    conn = duckdb.connect(str(db_path), read_only=True)
    try:
        reconciled_cnt = conn.execute("SELECT COUNT(*) FROM v_clean_reconciled_runs").fetchone()[0]
        drift_cnt = conn.execute("SELECT COUNT(*) FROM v_sim_vs_bench_drift").fetchone()[0]
        audit_cnt = conn.execute("SELECT COUNT(*) FROM v_quarantine_audit").fetchone()[0]

        assert reconciled_cnt == scorecard["sources"]["bench_tests"]["passed_rows"]
        assert drift_cnt == overall["matched_sim_sku_count"]
        assert audit_cnt == overall["quarantined_rows"]

        # Verify unit conversion provenance columns populated
        prov_row = conn.execute(
            """
            SELECT bench_pressure_conversion_rule, sim_load_conversion_rule, sim_temp_conversion_formula
            FROM v_clean_reconciled_runs
            WHERE latest_sim_id IS NOT NULL
            LIMIT 1
            """
        ).fetchone()
        assert prov_row is not None
        assert "14.5037738" in prov_row[0]
        assert "1000.0" in prov_row[1]
        assert "(F - 32)" in prov_row[2]

        # Verify fuzzy matching worked on field claims
        fuzzy_total = conn.execute(
            "SELECT SUM(fuzzy_matched_claims) FROM (SELECT DISTINCT canonical_sku, fuzzy_matched_claims FROM v_clean_reconciled_runs)"
        ).fetchone()[0]
        assert fuzzy_total >= 3
    finally:
        conn.close()


def test_pipeline_rerun_preserves_immutable_staging_without_double_counting(
    synthetic_workspace: Path,
) -> None:
    db_path = synthetic_workspace / "data" / "warehouse.duckdb"
    reports_dir = synthetic_workspace / "reports"

    first = run_pipeline(
        catalog_path=DEFAULT_CATALOG_PATH,
        db_path=db_path,
        reports_dir=reports_dir,
        sql_views_path=DEFAULT_SQL_VIEWS_PATH,
        base_dir=synthetic_workspace,
    )
    second = run_pipeline(
        catalog_path=DEFAULT_CATALOG_PATH,
        db_path=db_path,
        reports_dir=reports_dir,
        sql_views_path=DEFAULT_SQL_VIEWS_PATH,
        base_dir=synthetic_workspace,
    )
    assert first["run_id"] != second["run_id"]

    conn = duckdb.connect(str(db_path), read_only=True)
    try:
        # Staging is append-only across runs (2x rows)
        stg_cnt = conn.execute("SELECT COUNT(*) FROM stg_bench_tests").fetchone()[0]
        assert stg_cnt == 2 * first["sources"]["bench_tests"]["total_rows"]

        # Analytics views remain scoped to latest run (no double counting)
        view_cnt = conn.execute("SELECT COUNT(*) FROM v_clean_reconciled_runs").fetchone()[0]
        assert view_cnt == second["sources"]["bench_tests"]["passed_rows"]
    finally:
        conn.close()

