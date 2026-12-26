"""CLI entrypoint for the Multi-Source Engineering Data Reconciliation & Quality Pipeline."""

from __future__ import annotations

import argparse
import logging
import sys
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from src.config import (
    DEFAULT_CATALOG_PATH,
    DEFAULT_DB_PATH,
    DEFAULT_REPORTS_DIR,
    DEFAULT_SQL_VIEWS_PATH,
    load_catalog,
)
from src.db import apply_analytics_views, connect_warehouse, init_warehouse_tables
from src.generate_data import generate_all
from src.ingest import SchemaDriftError, ingest_all_sources
from src.normalize import normalize_all_sources
from src.reconcile import reconcile_all
from src.scorecard import generate_scorecard_artifacts
from src.validate import run_quality_checks

logger = logging.getLogger(__name__)


def _new_run_id() -> str:
    return datetime.now(timezone.utc).strftime("run_%Y%m%dT%H%M%S_%fZ")


def run_pipeline(
    catalog_path: Path = DEFAULT_CATALOG_PATH,
    db_path: Path = DEFAULT_DB_PATH,
    reports_dir: Path = DEFAULT_REPORTS_DIR,
    sql_views_path: Path = DEFAULT_SQL_VIEWS_PATH,
    base_dir: Path | None = None,
    strict_extra_columns: bool = False,
) -> dict[str, Any]:
    """Execute the full end-to-end reconciliation and quality pipeline."""
    catalog = load_catalog(catalog_path)
    run_id = _new_run_id()
    started_at = datetime.now(timezone.utc)

    logger.info("Starting pipeline '%s' (run_id=%s)", catalog.pipeline_name, run_id)
    conn = connect_warehouse(db_path)
    try:
        init_warehouse_tables(conn)
        conn.execute(
            """
            INSERT INTO pipeline_runs (
                run_id, started_at, completed_at, status, catalog_version,
                total_rows, passed_rows, quarantined_rows, pass_rate_pct
            ) VALUES (?, ?, NULL, 'RUNNING', ?, 0, 0, 0, 0.0)
            """,
            [run_id, started_at, catalog.schema_version],
        )

        # 1. Immutable staging ingestion (fails loudly on critical schema drift)
        ingest_results = ingest_all_sources(
            conn=conn,
            catalog=catalog,
            run_id=run_id,
            base_dir=base_dir,
            strict_extra_columns=strict_extra_columns,
        )

        # 2. Schema normalization & unit standardization with provenance
        normalized_frames = normalize_all_sources(conn=conn, catalog=catalog, run_id=run_id)

        # 3. Deterministic + fuzzy reconciliation & quarantine routing
        recon_result = reconcile_all(
            conn=conn,
            catalog=catalog,
            normalized_frames=normalized_frames,
            run_id=run_id,
        )

        # 4. Automated data quality rules
        dq_checks = run_quality_checks(
            conn=conn,
            catalog=catalog,
            ingest_results=ingest_results,
            recon_result=recon_result,
            run_id=run_id,
        )

        # 5. Refresh SQL analytics views so scorecard can read drift stats directly from SQL
        view_names = apply_analytics_views(conn=conn, sql_path=sql_views_path)

        # 6. Compute scorecard and render JSON, Markdown, and matplotlib summary chart
        scorecard, artifact_paths = generate_scorecard_artifacts(
            conn=conn,
            catalog=catalog,
            ingest_results=ingest_results,
            recon_result=recon_result,
            dq_checks=dq_checks,
            run_id=run_id,
            reports_dir=reports_dir,
        )

        overall = scorecard["overall"]
        completed_at = datetime.now(timezone.utc)
        conn.execute(
            """
            UPDATE pipeline_runs
            SET completed_at = ?,
                status = 'SUCCESS',
                total_rows = ?,
                passed_rows = ?,
                quarantined_rows = ?,
                pass_rate_pct = ?
            WHERE run_id = ?
            """,
            [
                completed_at,
                overall["total_rows"],
                overall["passed_rows"],
                overall["quarantined_rows"],
                overall["pass_rate_pct"],
                run_id,
            ],
        )

        scorecard["artifacts"] = {k: str(v) for k, v in artifact_paths.items()}
        scorecard["views"] = view_names
        scorecard["db_path"] = str(db_path)
        return scorecard

    except Exception:
        conn.execute(
            "UPDATE pipeline_runs SET completed_at = ?, status = 'FAILED' WHERE run_id = ?",
            [datetime.now(timezone.utc), run_id],
        )
        raise
    finally:
        conn.close()


def _print_summary(scorecard: dict[str, Any]) -> None:
    overall = scorecard["overall"]
    dq = scorecard["dq_checks"]
    drift = scorecard["sim_vs_bench_drift"]

    print("\n" + "=" * 72)
    print(f"RECONCILIATION SUMMARY  |  run_id: {scorecard['run_id']}")
    print("=" * 72)
    print(
        f"Total Rows: {overall['total_rows']}  |  "
        f"Passed: {overall['passed_rows']}  |  "
        f"Quarantined: {overall['quarantined_rows']}  |  "
        f"Pass Rate: {overall['pass_rate_pct']:.2f}%"
    )
    print(
        f"Row Conservation: {'VERIFIED' if overall['row_conservation_verified'] else 'FAILED'}  |  "
        f"Sim-vs-Bench Coverage: {overall['sim_vs_bench_coverage_pct']:.1f}% "
        f"({overall['matched_sim_sku_count']}/{overall['bench_sku_count']} SKUs)"
    )
    print(
        f"DQ Checks: {dq['passed']} PASS / {dq['warnings']} WARN / {dq['failed']} FAIL  |  "
        f"Median |Sim Drift|: {drift['median_abs_drift_pct']}%"
    )
    print("-" * 72)
    print(f"{'Source':<16} {'Raw':>6} {'Clean':>7} {'Quar.':>7} {'Pass %':>8} {'Orphan %':>9}")
    for name, s in scorecard["sources"].items():
        print(
            f"{name:<16} {s['total_rows']:>6} {s['passed_rows']:>7} "
            f"{s['quarantined_rows']:>7} {s['pass_rate_pct']:>7.1f}% {s['orphan_pct']:>8.1f}%"
        )
    print("-" * 72)
    print("Top Quarantine Reasons:")
    for reason, count in sorted(
        scorecard["quarantine_by_reason"].items(),
        key=lambda kv: (-kv[1], kv[0]),
    ):
        print(f"  - {reason:<28} {count:>4}")
    print("-" * 72)
    print(f"Warehouse : {scorecard.get('db_path')}")
    print(f"Views     : {', '.join(scorecard.get('views', []))}")
    for label, p in scorecard.get("artifacts", {}).items():
        print(f"Report    : [{label}] {p}")
    print("=" * 72 + "\n")


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="python -m src.cli",
        description="Multi-Source Engineering Data Reconciliation & Quality Pipeline CLI",
    )
    parser.add_argument(
        "--log-level",
        default="INFO",
        choices=["DEBUG", "INFO", "WARNING", "ERROR"],
        help="Logging verbosity level",
    )
    sub = parser.add_subparsers(dest="command", required=True)

    run_cmd = sub.add_parser("run", help="Execute the full reconciliation & quality pipeline")
    run_cmd.add_argument("--catalog", type=Path, default=DEFAULT_CATALOG_PATH)
    run_cmd.add_argument("--db", type=Path, default=DEFAULT_DB_PATH)
    run_cmd.add_argument("--reports-dir", type=Path, default=DEFAULT_REPORTS_DIR)
    run_cmd.add_argument("--strict-extra-columns", action="store_true")

    gen_cmd = sub.add_parser("generate", help="Generate synthetic raw R&D datasets")
    gen_cmd.add_argument("--seed", type=int, default=42)
    gen_cmd.add_argument("--output-dir", type=Path, default=None)

    view_cmd = sub.add_parser("views", help="Apply SQL analytics views to DuckDB warehouse")
    view_cmd.add_argument("--db", type=Path, default=DEFAULT_DB_PATH)
    view_cmd.add_argument("--sql", type=Path, default=DEFAULT_SQL_VIEWS_PATH)

    ui_cmd = sub.add_parser("ui", help="Start the local web UI")
    ui_cmd.add_argument("--host", default="127.0.0.1")
    ui_cmd.add_argument("--port", type=int, default=8000)

    return parser


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)

    logging.basicConfig(
        level=getattr(logging, args.log_level),
        format="%(asctime)s | %(levelname)-7s | %(name)s | %(message)s",
    )

    try:
        if args.command == "generate":
            generate_all(output_dir=args.output_dir, seed=args.seed)
            return 0

        if args.command == "views":
            conn = connect_warehouse(args.db)
            try:
                views = apply_analytics_views(conn, args.sql)
                print(f"Applied {len(views)} views: {', '.join(views)}")
            finally:
                conn.close()
            return 0

        if args.command == "ui":
            import uvicorn

            print(f"Open in browser: http://{args.host}:{args.port}")
            uvicorn.run("src.ui.app:app", host=args.host, port=args.port, reload=False)
            return 0

        if args.command == "run":
            scorecard = run_pipeline(
                catalog_path=args.catalog,
                db_path=args.db,
                reports_dir=args.reports_dir,
                strict_extra_columns=args.strict_extra_columns,
            )
            _print_summary(scorecard)
            return 0

        parser.error(f"Unknown command: {args.command}")
        return 2
    except SchemaDriftError as exc:
        logger.error("PIPELINE ABORTED — %s", exc)
        return 1
    except Exception as exc:
        logger.exception("PIPELINE FAILED: %s", exc)
        return 1


if __name__ == "__main__":
    sys.exit(main())

