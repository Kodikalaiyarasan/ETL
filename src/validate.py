"""Automated data quality validation checks persisted to DuckDB."""

from __future__ import annotations

import logging
from dataclasses import dataclass
from datetime import datetime, timezone

import duckdb
import pandas as pd

from src.config import SourceCatalog
from src.ingest import IngestResult
from src.reconcile import ReconciliationResult

logger = logging.getLogger(__name__)


@dataclass
class DQCheckResult:
    run_id: str
    checked_at: str
    source_name: str
    check_name: str
    check_category: str
    status: str  # PASS | WARN | FAIL
    observed_value: str
    threshold_value: str
    details: str


def run_quality_checks(
    conn: duckdb.DuckDBPyConnection,
    catalog: SourceCatalog,
    ingest_results: dict[str, IngestResult],
    recon_result: ReconciliationResult,
    run_id: str,
) -> list[DQCheckResult]:
    """Execute automated DQ rules and persist them to dq_check_results."""
    checked_at = datetime.now(timezone.utc).isoformat()
    checks: list[DQCheckResult] = []

    def record(
        source_name: str,
        check_name: str,
        category: str,
        status: str,
        observed: str,
        threshold: str,
        details: str,
    ) -> None:
        checks.append(
            DQCheckResult(
                run_id=run_id,
                checked_at=checked_at,
                source_name=source_name,
                check_name=check_name,
                check_category=category,
                status=status,
                observed_value=observed,
                threshold_value=threshold,
                details=details,
            )
        )

    for source_name, src_cfg in catalog.sources.items():
        ing = ingest_results[source_name]
        clean_df = recon_result.clean_frames[source_name]
        q_df = (
            recon_result.quarantine_df[recon_result.quarantine_df["source_name"] == source_name]
            if not recon_result.quarantine_df.empty
            else pd.DataFrame()
        )

        # 1. Schema drift check
        if ing.missing_columns:
            record(
                source_name,
                "schema_contract_drift",
                "schema",
                "FAIL",
                f"missing={ing.missing_columns}",
                "0 missing",
                "Critical schema break: missing required columns",
            )
        elif ing.extra_columns:
            record(
                source_name,
                "schema_contract_drift",
                "schema",
                "WARN",
                f"extra={ing.extra_columns}",
                "0 extra",
                "Unexpected extra columns ingested into staging",
            )
        else:
            record(
                source_name,
                "schema_contract_drift",
                "schema",
                "PASS",
                "exact match",
                "exact match",
                "All expected columns match source_catalog.yaml",
            )

        # 2. Refresh SLA check
        record(
            source_name,
            "refresh_sla",
            "freshness",
            "WARN" if ing.sla_breached else "PASS",
            f"{ing.file_age_hours:.2f}h",
            f"<= {src_cfg.refresh_sla_hours}h",
            "File age within SLA" if not ing.sla_breached else "Source file exceeded refresh SLA",
        )

        # 3. Row conservation invariant: raw == clean + quarantined
        conserved = ing.row_count == (len(clean_df) + len(q_df))
        record(
            source_name,
            "row_conservation",
            "lineage",
            "PASS" if conserved else "FAIL",
            f"{len(clean_df)} + {len(q_df)} = {len(clean_df) + len(q_df)}",
            f"== {ing.row_count}",
            "Zero silent row drops verified" if conserved else "Row conservation invariant broken!",
        )

        # 4. Null threshold checks on raw staging table
        stg_df = conn.execute(
            f'SELECT * FROM "{src_cfg.staging_table}" WHERE _run_id = ?',
            [run_id],
        ).fetchdf()
        total_stg = max(len(stg_df), 1)
        for col, max_null_rate in src_cfg.null_thresholds.items():
            if col not in stg_df.columns:
                continue
            null_count = int((stg_df[col].astype(str).str.strip() == "").sum())
            null_rate = null_count / total_stg
            status = "PASS" if null_rate <= max_null_rate else "WARN"
            record(
                source_name,
                f"null_threshold:{col}",
                "completeness",
                status,
                f"{null_rate * 100:.2f}% ({null_count}/{len(stg_df)})",
                f"<= {max_null_rate * 100:.2f}%",
                f"Raw null rate check for {col}",
            )

        # 5. Numeric domain bounds on clean table (must be 100% compliant)
        for col, (low, high) in src_cfg.bounds.items():
            if clean_df.empty or col not in clean_df.columns:
                continue
            violations = int(((clean_df[col] < low) | (clean_df[col] > high)).sum())
            record(
                source_name,
                f"domain_bounds:{col}",
                "validity",
                "PASS" if violations == 0 else "FAIL",
                f"{violations} violations",
                "0 violations",
                f"Clean rows verified within [{low:g}, {high:g}]",
            )

        # 6. Referential integrity on clean sim/field rows vs clean bench SKUs
        if source_name in ("sim_exports", "field_claims"):
            bench_skus = (
                set(recon_result.clean_frames["bench_tests"]["canonical_sku"].astype(str).unique())
                if not recon_result.clean_frames["bench_tests"].empty
                else set()
            )
            orphan_in_clean = (
                int((~clean_df["canonical_sku"].astype(str).isin(bench_skus)).sum())
                if not clean_df.empty
                else 0
            )
            record(
                source_name,
                "referential_integrity:bench_sku",
                "integrity",
                "PASS" if orphan_in_clean == 0 else "FAIL",
                f"{orphan_in_clean} unmatched clean rows",
                "0 unmatched",
                "All clean rows resolve to a canonical bench SKU",
            )

        # 7. Monotonic date check on clean field_claims vs earliest bench test date
        if source_name == "field_claims" and not clean_df.empty:
            bench_clean = recon_result.clean_frames["bench_tests"]
            earliest_map = (
                bench_clean.groupby("canonical_sku")["event_date"].min().to_dict()
                if not bench_clean.empty
                else {}
            )
            mono_violations = sum(
                1
                for rec in clean_df.to_dict(orient="records")
                if rec["canonical_sku"] in earliest_map
                and str(rec["event_date"]) < str(earliest_map[rec["canonical_sku"]])
            )
            record(
                source_name,
                "monotonic_dates:claim_after_bench",
                "temporal",
                "PASS" if mono_violations == 0 else "FAIL",
                f"{mono_violations} violations",
                "0 violations",
                "All clean claims occur on or after earliest bench test for SKU",
            )

    # Persist to DuckDB
    conn.execute("DELETE FROM dq_check_results WHERE run_id = ?", [run_id])
    if checks:
        check_df = pd.DataFrame([c.__dict__ for c in checks])
        conn.register("_tmp_dq_df", check_df)
        try:
            conn.execute("INSERT INTO dq_check_results SELECT * FROM _tmp_dq_df")
        finally:
            conn.unregister("_tmp_dq_df")

    pass_cnt = sum(1 for c in checks if c.status == "PASS")
    warn_cnt = sum(1 for c in checks if c.status == "WARN")
    fail_cnt = sum(1 for c in checks if c.status == "FAIL")
    logger.info(
        "DQ checks complete (%d total): PASS=%d, WARN=%d, FAIL=%d",
        len(checks),
        pass_cnt,
        warn_cnt,
        fail_cnt,
    )
    return checks

