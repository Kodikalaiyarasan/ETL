"""Per-run data quality scorecard calculation and report generation (JSON, Markdown, PNG)."""

from __future__ import annotations

import json
import logging
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import duckdb
import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt
import numpy as np
import pandas as pd

from src.config import DEFAULT_REPORTS_DIR, SourceCatalog
from src.ingest import IngestResult
from src.reconcile import ReconciliationResult
from src.validate import DQCheckResult

logger = logging.getLogger(__name__)


def build_scorecard_data(
    conn: duckdb.DuckDBPyConnection,
    catalog: SourceCatalog,
    ingest_results: dict[str, IngestResult],
    recon_result: ReconciliationResult,
    dq_checks: list[DQCheckResult],
    run_id: str,
) -> dict[str, Any]:
    """Compute comprehensive data quality metrics dictionary for a single run."""
    q_df = recon_result.quarantine_df
    per_source: dict[str, dict[str, Any]] = {}

    total_rows = 0
    total_passed = 0
    total_quarantined = 0

    for source_name in catalog.sources:
        raw_count = ingest_results[source_name].row_count
        clean_count = len(recon_result.clean_frames[source_name])
        src_q = q_df[q_df["source_name"] == source_name] if not q_df.empty else pd.DataFrame()
        q_count = len(src_q)

        orphan_count = (
            int((src_q["failure_reason"] == "ORPHAN_SKU").sum())
            if not src_q.empty
            else 0
        )
        reason_counts = (
            src_q["failure_reason"].value_counts().sort_index().to_dict()
            if not src_q.empty
            else {}
        )

        match_stats = recon_result.match_stats.get(source_name, {})
        pass_rate = (clean_count / raw_count * 100.0) if raw_count else 0.0
        orphan_pct = (orphan_count / raw_count * 100.0) if raw_count else 0.0

        per_source[source_name] = {
            "total_rows": raw_count,
            "passed_rows": clean_count,
            "quarantined_rows": q_count,
            "pass_rate_pct": round(pass_rate, 2),
            "orphan_count": orphan_count,
            "orphan_pct": round(orphan_pct, 2),
            "row_conservation_ok": (raw_count == clean_count + q_count),
            "quarantine_by_reason": {k: int(v) for k, v in reason_counts.items()},
            "match_breakdown": {k: int(v) for k, v in match_stats.items()},
        }

        total_rows += raw_count
        total_passed += clean_count
        total_quarantined += q_count

    quarantine_by_reason_total = (
        {k: int(v) for k, v in q_df["failure_reason"].value_counts().sort_index().items()}
        if not q_df.empty
        else {}
    )

    overall_pass_rate = (total_passed / total_rows * 100.0) if total_rows else 0.0
    sim_coverage = (
        (recon_result.matched_sim_sku_count / recon_result.bench_sku_count * 100.0)
        if recon_result.bench_sku_count
        else 0.0
    )

    # Pull sim-vs-bench drift statistics from analytics view if available
    drift_stats: dict[str, Any] = {
        "sku_pairs_evaluated": 0,
        "mean_abs_drift_pct": None,
        "median_abs_drift_pct": None,
        "aligned_count": 0,
        "over_predict_count": 0,
        "under_predict_count": 0,
    }
    try:
        drift_df = conn.execute("SELECT * FROM v_sim_vs_bench_drift").fetchdf()
        if not drift_df.empty:
            abs_drift = drift_df["drift_pct"].abs()
            drift_stats = {
                "sku_pairs_evaluated": int(len(drift_df)),
                "mean_abs_drift_pct": round(float(abs_drift.mean()), 2),
                "median_abs_drift_pct": round(float(abs_drift.median()), 2),
                "aligned_count": int((drift_df["drift_status"] == "ALIGNED").sum()),
                "over_predict_count": int((drift_df["drift_status"] == "OVER_PREDICT").sum()),
                "under_predict_count": int((drift_df["drift_status"] == "UNDER_PREDICT").sum()),
            }
    except duckdb.Error:
        logger.debug("v_sim_vs_bench_drift view not yet available during scorecard calculation.")

    dq_summary = {
        "total_checks": len(dq_checks),
        "passed": sum(1 for c in dq_checks if c.status == "PASS"),
        "warnings": sum(1 for c in dq_checks if c.status == "WARN"),
        "failed": sum(1 for c in dq_checks if c.status == "FAIL"),
        "details": [c.__dict__ for c in dq_checks],
    }

    return {
        "run_id": run_id,
        "pipeline_name": catalog.pipeline_name,
        "catalog_version": catalog.schema_version,
        "as_of_date": catalog.as_of_date.isoformat(),
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "overall": {
            "total_rows": total_rows,
            "passed_rows": total_passed,
            "quarantined_rows": total_quarantined,
            "pass_rate_pct": round(overall_pass_rate, 2),
            "row_conservation_verified": all(
                s["row_conservation_ok"] for s in per_source.values()
            ),
            "bench_sku_count": recon_result.bench_sku_count,
            "matched_sim_sku_count": recon_result.matched_sim_sku_count,
            "sim_vs_bench_coverage_pct": round(sim_coverage, 2),
        },
        "quarantine_by_reason": quarantine_by_reason_total,
        "sources": per_source,
        "sim_vs_bench_drift": drift_stats,
        "dq_checks": dq_summary,
    }


def write_scorecard_markdown(scorecard: dict[str, Any], path: Path) -> Path:
    """Render an executive-ready Markdown summary scorecard."""
    overall = scorecard["overall"]
    drift = scorecard["sim_vs_bench_drift"]
    dq = scorecard["dq_checks"]

    lines = [
        f"# Data Quality Scorecard — Run `{scorecard['run_id']}`",
        "",
        f"**Pipeline:** {scorecard['pipeline_name']}  ",
        f"**Catalog Version:** `{scorecard['catalog_version']}` | **As-Of Date:** `{scorecard['as_of_date']}`  ",
        f"**Generated (UTC):** `{scorecard['generated_at']}`",
        "",
        "## Executive KPIs",
        "",
        "| Metric | Value |",
        "| :--- | ---: |",
        f"| Total Raw Rows Processed | {overall['total_rows']} |",
        f"| Clean Reconciled Rows | {overall['passed_rows']} |",
        f"| Quarantined Rows (Auditable) | {overall['quarantined_rows']} |",
        f"| Overall Pass Rate | **{overall['pass_rate_pct']:.2f}%** |",
        f"| Row Conservation Verified | {'YES' if overall['row_conservation_verified'] else 'NO'} |",
        f"| Sim-vs-Bench SKU Coverage | **{overall['sim_vs_bench_coverage_pct']:.2f}%** ({overall['matched_sim_sku_count']}/{overall['bench_sku_count']} SKUs) |",
        f"| Automated DQ Checks | {dq['passed']} PASS / {dq['warnings']} WARN / {dq['failed']} FAIL |",
        "",
        "## Source-Level Breakdown",
        "",
        "| Source | Raw Rows | Clean | Quarantined | Pass Rate | Orphan % | Exact / Norm / Fuzzy |",
        "| :--- | ---: | ---: | ---: | ---: | ---: | :--- |",
    ]

    for src_name, stats in scorecard["sources"].items():
        mb = stats["match_breakdown"]
        match_str = f"{mb.get('EXACT', 0)} / {mb.get('NORMALIZED', 0)} / {mb.get('FUZZY', 0)}"
        lines.append(
            f"| `{src_name}` | {stats['total_rows']} | {stats['passed_rows']} | "
            f"{stats['quarantined_rows']} | {stats['pass_rate_pct']:.2f}% | "
            f"{stats['orphan_pct']:.2f}% | {match_str} |"
        )

    lines.extend(
        [
            "",
            "## Quarantine Breakdown by Failure Reason",
            "",
            "| Failure Reason | Count | Share of Quarantined |",
            "| :--- | ---: | ---: |",
        ]
    )

    q_total = max(overall["quarantined_rows"], 1)
    for reason, count in sorted(
        scorecard["quarantine_by_reason"].items(),
        key=lambda kv: (-kv[1], kv[0]),
    ):
        share = count / q_total * 100.0
        lines.append(f"| `{reason}` | {count} | {share:.1f}% |")

    lines.extend(
        [
            "",
            "## Simulation vs. Bench Drift Summary",
            "",
            "| Metric | Value |",
            "| :--- | ---: |",
            f"| SKU Pairs Evaluated | {drift['sku_pairs_evaluated']} |",
            f"| Mean Absolute Drift | {drift['mean_abs_drift_pct'] if drift['mean_abs_drift_pct'] is not None else 'N/A'}% |",
            f"| Median Absolute Drift | {drift['median_abs_drift_pct'] if drift['median_abs_drift_pct'] is not None else 'N/A'}% |",
            f"| Aligned / Over-Predict / Under-Predict | {drift['aligned_count']} / {drift['over_predict_count']} / {drift['under_predict_count']} |",
            "",
            "## DQ Rule Warnings & Failures",
            "",
        ]
    )

    issues = [c for c in dq["details"] if c["status"] != "PASS"]
    if not issues:
        lines.append("All automated data quality checks passed.")
    else:
        lines.append("| Source | Check | Status | Observed | Threshold |")
        lines.append("| :--- | :--- | :--- | :--- | :--- |")
        for item in issues:
            lines.append(
                f"| `{item['source_name']}` | `{item['check_name']}` | **{item['status']}** | "
                f"{item['observed_value']} | {item['threshold_value']} |"
            )

    lines.extend(
        [
            "",
            "---",
            "_Every quarantined record is retained in DuckDB table `quarantine_records` "
            "(view `v_quarantine_audit`) with its `_raw_row_hash`, source file, and full JSON payload._",
            "",
        ]
    )

    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text("\n".join(lines), encoding="utf-8")
    logger.info("Wrote Markdown scorecard to %s", path)
    return path


def render_dq_summary_chart(scorecard: dict[str, Any], path: Path) -> Path:
    """Render a clean multi-panel matplotlib DQ summary chart."""
    plt.rcParams.update(
        {
            "font.family": "DejaVu Sans",
            "axes.edgecolor": "#CBD5E1",
            "axes.linewidth": 0.8,
        }
    )

    sources = list(scorecard["sources"].keys())
    source_labels = [s.replace("_", " ").title() for s in sources]
    passed_vals = [scorecard["sources"][s]["passed_rows"] for s in sources]
    quar_vals = [scorecard["sources"][s]["quarantined_rows"] for s in sources]

    # Collect stacked failure reason counts by source
    all_reasons = sorted(
        scorecard["quarantine_by_reason"].keys(),
        key=lambda r: (scorecard["quarantine_by_reason"][r], r),
    )

    source_colors = {
        "bench_tests": "#2563EB",
        "sim_exports": "#7C3AED",
        "field_claims": "#D97706",
    }

    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(13.5, 5.6), gridspec_kw={"width_ratios": [1.0, 1.35]})
    fig.patch.set_facecolor("#FFFFFF")

    # Left panel: Pass vs Quarantine stacked bars per source
    x = np.arange(len(sources))
    bar_w = 0.54
    ax1.bar(x, passed_vals, width=bar_w, color="#059669", label="Clean / Passed", zorder=3)
    ax1.bar(x, quar_vals, width=bar_w, bottom=passed_vals, color="#DC2626", label="Quarantined", zorder=3)

    for i, src in enumerate(sources):
        total = passed_vals[i] + quar_vals[i]
        pct = scorecard["sources"][src]["pass_rate_pct"]
        ax1.text(
            i,
            total + max(total * 0.025, 1.2),
            f"{pct:.1f}% pass\n({passed_vals[i]}/{total})",
            ha="center",
            va="bottom",
            fontsize=9,
            fontweight="bold",
            color="#1E293B",
        )

    ax1.set_xticks(x)
    ax1.set_xticklabels(source_labels, fontsize=10, color="#1E293B")
    ax1.set_ylabel("Row Count", fontsize=10, color="#334155")
    ax1.set_title("Pass vs. Quarantine by Source", fontsize=12, fontweight="bold", color="#0F172A", pad=26)
    ax1.grid(axis="y", linestyle="--", alpha=0.4, color="#94A3B8", zorder=0)
    ax1.spines["top"].set_visible(False)
    ax1.spines["right"].set_visible(False)
    max_y = max((p + q for p, q in zip(passed_vals, quar_vals)), default=10)
    ax1.set_ylim(0, max_y * 1.24)
    ax1.legend(
        frameon=False,
        loc="lower center",
        bbox_to_anchor=(0.5, 1.0),
        ncol=2,
        fontsize=9,
    )

    # Right panel: Horizontal stacked bar of quarantine counts by failure reason & source
    if all_reasons:
        y = np.arange(len(all_reasons))
        left_acc = np.zeros(len(all_reasons), dtype=float)
        for src in sources:
            src_counts = np.array(
                [scorecard["sources"][src]["quarantine_by_reason"].get(r, 0) for r in all_reasons],
                dtype=float,
            )
            ax2.barh(
                y,
                src_counts,
                left=left_acc,
                height=0.62,
                color=source_colors.get(src, "#475569"),
                label=src.replace("_", " ").title(),
                zorder=3,
            )
            left_acc += src_counts

        for i, total_c in enumerate(left_acc):
            ax2.text(
                total_c + 0.25,
                i,
                f"{int(total_c)}",
                va="center",
                ha="left",
                fontsize=9,
                fontweight="bold",
                color="#1E293B",
            )

        ax2.set_yticks(y)
        ax2.set_yticklabels(all_reasons, fontsize=9, color="#1E293B")
        ax2.set_xlim(0, max(float(left_acc.max()) * 1.2, 2.0))
        ax2.legend(frameon=False, loc="lower right", fontsize=9)
    else:
        ax2.text(0.5, 0.5, "Zero Quarantined Records", ha="center", va="center", fontsize=12, color="#059669")
        ax2.set_yticks([])

    ax2.set_xlabel("Quarantined Rows", fontsize=10, color="#334155")
    ax2.set_title("Quarantine Breakdown by Failure Reason", fontsize=12, fontweight="bold", color="#0F172A", pad=26)
    ax2.grid(axis="x", linestyle="--", alpha=0.4, color="#94A3B8", zorder=0)
    ax2.spines["top"].set_visible(False)
    ax2.spines["right"].set_visible(False)

    overall = scorecard["overall"]
    fig.suptitle(
        f"Engineering Data Quality Summary — Run {scorecard['run_id']}",
        fontsize=14,
        fontweight="bold",
        color="#0F172A",
        y=0.98,
    )
    fig.text(
        0.5,
        0.915,
        (
            f"Total Rows: {overall['total_rows']}   |   "
            f"Pass Rate: {overall['pass_rate_pct']:.1f}%   |   "
            f"Quarantined: {overall['quarantined_rows']}   |   "
            f"Sim-vs-Bench Coverage: {overall['sim_vs_bench_coverage_pct']:.1f}%"
        ),
        ha="center",
        fontsize=9.5,
        color="#475569",
    )

    plt.tight_layout(rect=[0, 0.02, 1, 0.89])
    path.parent.mkdir(parents=True, exist_ok=True)
    fig.savefig(path, dpi=160, facecolor="#FFFFFF")
    plt.close(fig)
    logger.info("Rendered DQ summary chart to %s", path)
    return path


def generate_scorecard_artifacts(
    conn: duckdb.DuckDBPyConnection,
    catalog: SourceCatalog,
    ingest_results: dict[str, IngestResult],
    recon_result: ReconciliationResult,
    dq_checks: list[DQCheckResult],
    run_id: str,
    reports_dir: Path | None = None,
) -> tuple[dict[str, Any], dict[str, Path]]:
    """Compute scorecard and write JSON, Markdown, and PNG artifacts."""
    out_dir = reports_dir or DEFAULT_REPORTS_DIR
    out_dir.mkdir(parents=True, exist_ok=True)

    scorecard = build_scorecard_data(
        conn=conn,
        catalog=catalog,
        ingest_results=ingest_results,
        recon_result=recon_result,
        dq_checks=dq_checks,
        run_id=run_id,
    )

    json_path = out_dir / "quality_scorecard.json"
    md_path = out_dir / "quality_scorecard.md"
    png_path = out_dir / "dq_summary.png"

    json_path.write_text(json.dumps(scorecard, indent=2), encoding="utf-8")
    logger.info("Wrote JSON scorecard to %s", json_path)
    write_scorecard_markdown(scorecard, md_path)
    render_dq_summary_chart(scorecard, png_path)

    return scorecard, {"json": json_path, "markdown": md_path, "chart": png_path}

