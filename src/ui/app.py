"""FastAPI backend serving the local Engineering Data Reconciliation UI."""

from __future__ import annotations

import csv
import io
import json
import logging
import math
import shutil
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import duckdb
import yaml
from fastapi import FastAPI, File, Form, HTTPException, UploadFile
from fastapi.responses import FileResponse, HTMLResponse, JSONResponse, StreamingResponse

from src.cli import run_pipeline
from src.config import (
    DEFAULT_CATALOG_PATH,
    DEFAULT_DB_PATH,
    DEFAULT_REPORTS_DIR,
    DEFAULT_SQL_VIEWS_PATH,
    PROJECT_ROOT,
    load_catalog,
)
from src.ingest import SchemaDriftError

logger = logging.getLogger(__name__)

STATIC_DIR = Path(__file__).resolve().parent / "static"
UPLOADS_DIR = PROJECT_ROOT / "data" / "uploads"

SUPPORTED_UNITS_BY_DIMENSION: dict[str, list[str]] = {
    "load": ["kN", "N", "lbf"],
    "pressure": ["psi", "bar", "kPa", "MPa"],
    "temperature": ["C", "F", "K"],
    "mileage": ["km", "mi"],
}

CANONICAL_UNIT_DIMENSION: dict[str, str] = {
    "load_orig_value": "load",
    "pressure_orig_value": "pressure",
    "temp_orig_value": "temperature",
    "mileage_km": "mileage",
}

app = FastAPI(title="Engineering Data Reconciliation", docs_url=None, redoc_url=None)


def _json_safe(value: Any) -> Any:
    if value is None:
        return None
    if isinstance(value, float) and (math.isnan(value) or math.isinf(value)):
        return None
    if isinstance(value, (datetime,)):
        return value.isoformat()
    return value


def _rows_from_query(conn: duckdb.DuckDBPyConnection, query: str) -> tuple[list[str], list[dict[str, Any]]]:
    cur = conn.execute(query)
    cols = [desc[0] for desc in cur.description]
    raw_rows = cur.fetchall()
    rows = [{col: _json_safe(val) for col, val in zip(cols, row)} for row in raw_rows]
    return cols, rows


def _table_exists(conn: duckdb.DuckDBPyConnection, name: str) -> bool:
    rows = conn.execute(
        """
        SELECT COUNT(*)
        FROM information_schema.tables
        WHERE table_schema = 'main' AND table_name = ?
        """,
        [name],
    ).fetchall()
    return bool(rows and rows[0][0] > 0)


@app.get("/", response_class=HTMLResponse)
def index() -> HTMLResponse:
    html_path = STATIC_DIR / "index.html"
    if not html_path.exists():
        raise HTTPException(status_code=500, detail="UI template index.html is missing.")
    return HTMLResponse(
        content=html_path.read_text(encoding="utf-8"),
        headers={"Cache-Control": "no-store"},
    )


@app.get("/api/catalog")
def get_catalog() -> dict[str, Any]:
    catalog = load_catalog(DEFAULT_CATALOG_PATH)
    sources = []
    for name, src in catalog.sources.items():
        raw_path = src.resolve_file_path(PROJECT_ROOT)
        row_count = 0
        if raw_path.exists():
            try:
                with raw_path.open("r", encoding="utf-8", errors="replace") as fh:
                    row_count = max(sum(1 for _ in fh) - 1, 0)
            except OSError:
                row_count = 0

        # Canonical field metadata for optional UI remapping
        canonical_fields = []
        for raw_col, canonical_col in src.column_mapping.items():
            unit = src.unit_specs.get(raw_col)
            dim = CANONICAL_UNIT_DIMENSION.get(canonical_col)
            canonical_fields.append(
                {
                    "canonical": canonical_col,
                    "default_raw": raw_col,
                    "default_unit": unit,
                    "unit_options": SUPPORTED_UNITS_BY_DIMENSION.get(dim, []) if dim else [],
                }
            )

        sources.append(
            {
                "name": name,
                "description": src.description,
                "file_path": str(src.file_path),
                "exists": raw_path.exists(),
                "row_count": row_count,
                "expected_columns": src.expected_columns,
                "unit_specs": src.unit_specs,
                "canonical_fields": canonical_fields,
            }
        )

    return {
        "pipeline_name": catalog.pipeline_name,
        "schema_version": catalog.schema_version,
        "as_of_date": catalog.as_of_date.isoformat(),
        "canonical_units": catalog.canonical_units,
        "sources": sources,
    }


@app.get("/api/results")
def get_results() -> dict[str, Any]:
    scorecard_path = DEFAULT_REPORTS_DIR / "quality_scorecard.json"
    scorecard = None
    if scorecard_path.exists():
        try:
            scorecard = json.loads(scorecard_path.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError):
            scorecard = None

    if not DEFAULT_DB_PATH.exists():
        return {
            "has_data": False,
            "scorecard": scorecard,
            "clean_runs": [],
            "drift": [],
            "quarantine": [],
            "dq_checks": [],
            "run_history": [],
        }

    conn = duckdb.connect(str(DEFAULT_DB_PATH), read_only=True)
    try:
        clean_runs = (
            _rows_from_query(conn, "SELECT * FROM v_clean_reconciled_runs")[1]
            if _table_exists(conn, "v_clean_reconciled_runs")
            else []
        )
        drift = (
            _rows_from_query(conn, "SELECT * FROM v_sim_vs_bench_drift")[1]
            if _table_exists(conn, "v_sim_vs_bench_drift")
            else []
        )
        quarantine = (
            _rows_from_query(conn, "SELECT * FROM v_quarantine_audit")[1]
            if _table_exists(conn, "v_quarantine_audit")
            else []
        )
        dq_checks = []
        if _table_exists(conn, "dq_check_results") and _table_exists(conn, "pipeline_runs"):
            _, dq_checks = _rows_from_query(
                conn,
                """
                SELECT source_name, check_name, check_category, status,
                       observed_value, threshold_value, details
                FROM dq_check_results
                WHERE run_id = (
                    SELECT run_id FROM pipeline_runs
                    WHERE status = 'SUCCESS'
                    ORDER BY started_at DESC
                    LIMIT 1
                )
                ORDER BY
                    CASE status WHEN 'FAIL' THEN 0 WHEN 'WARN' THEN 1 ELSE 2 END,
                    source_name,
                    check_name
                """,
            )
        run_history = (
            _rows_from_query(
                conn,
                """
                SELECT run_id, started_at, completed_at, status,
                       total_rows, passed_rows, quarantined_rows, pass_rate_pct
                FROM pipeline_runs
                ORDER BY started_at DESC
                LIMIT 10
                """,
            )[1]
            if _table_exists(conn, "pipeline_runs")
            else []
        )
    finally:
        conn.close()

    return {
        "has_data": bool(scorecard or clean_runs or quarantine),
        "scorecard": scorecard,
        "clean_runs": clean_runs,
        "drift": drift,
        "quarantine": quarantine,
        "dq_checks": dq_checks,
        "run_history": run_history,
        "chart_available": (DEFAULT_REPORTS_DIR / "dq_summary.png").exists(),
    }


@app.get("/api/chart")
def get_chart() -> FileResponse:
    chart_path = DEFAULT_REPORTS_DIR / "dq_summary.png"
    if not chart_path.exists():
        raise HTTPException(status_code=404, detail="Chart not generated yet.")
    return FileResponse(
        path=chart_path,
        media_type="image/png",
        headers={"Cache-Control": "no-store"},
    )


@app.get("/api/export/{dataset}")
def export_csv(dataset: str) -> StreamingResponse:
    query_map = {
        "clean": ("SELECT * FROM v_clean_reconciled_runs", "clean_reconciled_runs.csv"),
        "drift": ("SELECT * FROM v_sim_vs_bench_drift", "sim_vs_bench_drift.csv"),
        "quarantine": ("SELECT * FROM v_quarantine_audit", "quarantine_audit.csv"),
        "dq": (
            """
            SELECT run_id, source_name, check_name, check_category, status,
                   observed_value, threshold_value, details
            FROM dq_check_results
            WHERE run_id = (
                SELECT run_id FROM pipeline_runs
                WHERE status = 'SUCCESS'
                ORDER BY started_at DESC
                LIMIT 1
            )
            ORDER BY source_name, check_name
            """,
            "dq_checks.csv",
        ),
    }
    if dataset not in query_map:
        raise HTTPException(status_code=404, detail=f"Unknown export dataset: {dataset}")
    if not DEFAULT_DB_PATH.exists():
        raise HTTPException(status_code=404, detail="No processed database found yet.")

    sql, filename = query_map[dataset]
    conn = duckdb.connect(str(DEFAULT_DB_PATH), read_only=True)
    try:
        cols, rows = _rows_from_query(conn, sql)
    finally:
        conn.close()

    buffer = io.StringIO()
    writer = csv.DictWriter(buffer, fieldnames=cols)
    writer.writeheader()
    writer.writerows(rows)
    buffer.seek(0)

    return StreamingResponse(
        iter([buffer.getvalue()]),
        media_type="text/csv; charset=utf-8",
        headers={"Content-Disposition": f'attachment; filename="{filename}"'},
    )


def _apply_override_mapping(
    src_dict: dict[str, Any],
    override: dict[str, Any],
) -> None:
    """Apply user-specified column/unit overrides from the UI to a catalog source entry."""
    col_overrides: dict[str, str] = override.get("columns", {}) or {}
    unit_overrides: dict[str, str] = override.get("units", {}) or {}

    if not col_overrides:
        return

    new_expected: list[str] = []
    new_mapping: dict[str, str] = {}
    new_units: dict[str, str] = {}
    new_null_thresholds: dict[str, float] = {}
    old_nulls = src_dict.get("null_thresholds", {}) or {}
    old_units = src_dict.get("unit_specs", {}) or {}

    old_primary_canonical = None
    if src_dict.get("primary_keys"):
        old_pk = src_dict["primary_keys"][0]
        old_primary_canonical = src_dict["column_mapping"].get(old_pk)

    new_pk = None
    for old_raw, canonical in src_dict["column_mapping"].items():
        chosen_raw = str(col_overrides.get(canonical, old_raw)).strip()
        if not chosen_raw:
            raise ValueError(f"Missing column selection for '{canonical}' in {src_dict['name']}.")
        if chosen_raw in new_mapping:
            raise ValueError(
                f"Column '{chosen_raw}' is mapped twice in {src_dict['name']} "
                f"(for '{new_mapping[chosen_raw]}' and '{canonical}')."
            )
        new_expected.append(chosen_raw)
        new_mapping[chosen_raw] = canonical
        if old_raw in old_nulls:
            new_null_thresholds[chosen_raw] = old_nulls[old_raw]
        if canonical in unit_overrides and unit_overrides[canonical]:
            new_units[chosen_raw] = str(unit_overrides[canonical]).strip()
        elif old_raw in old_units:
            new_units[chosen_raw] = old_units[old_raw]
        if canonical == old_primary_canonical:
            new_pk = chosen_raw

    src_dict["expected_columns"] = new_expected
    src_dict["required_columns"] = list(new_expected)
    src_dict["column_mapping"] = new_mapping
    src_dict["unit_specs"] = new_units
    src_dict["null_thresholds"] = new_null_thresholds
    if new_pk:
        src_dict["primary_keys"] = [new_pk]


@app.post("/api/run")
async def run_with_uploads(
    bench_tests: UploadFile | None = File(default=None),
    sim_exports: UploadFile | None = File(default=None),
    field_claims: UploadFile | None = File(default=None),
    overrides: str = Form(default="{}"),
    strict_extra_columns: bool = Form(default=False),
) -> JSONResponse:
    """Save any uploaded CSVs to a timestamped folder and execute the full pipeline."""
    try:
        parsed_overrides = json.loads(overrides) if overrides else {}
        if not isinstance(parsed_overrides, dict):
            parsed_overrides = {}
    except json.JSONDecodeError as exc:
        return JSONResponse(status_code=400, content={"error": f"Invalid overrides JSON: {exc}"})

    with DEFAULT_CATALOG_PATH.open("r", encoding="utf-8") as fh:
        catalog_dict = yaml.safe_load(fh)

    uploaded_files = {
        "bench_tests": bench_tests,
        "sim_exports": sim_exports,
        "field_claims": field_claims,
    }

    has_upload = any(f is not None and bool(f.filename) for f in uploaded_files.values())
    has_override = bool(parsed_overrides)

    # Always write run-scoped catalog into data/uploads/<ts> when uploads or overrides are provided
    # so the original sample files in data/raw/ and config/source_catalog.yaml stay untouched.
    run_catalog_path = DEFAULT_CATALOG_PATH
    upload_batch_dir: Path | None = None

    try:
        if has_upload or has_override:
            stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S_%fZ")
            upload_batch_dir = UPLOADS_DIR / stamp
            upload_batch_dir.mkdir(parents=True, exist_ok=True)

            for source_name, upload in uploaded_files.items():
                src_dict = catalog_dict["sources"][source_name]
                if upload is not None and upload.filename:
                    if not upload.filename.lower().endswith(".csv"):
                        return JSONResponse(
                            status_code=400,
                            content={"error": f"[{source_name}] Only CSV files are supported (got '{upload.filename}')."},
                        )
                    dest = upload_batch_dir / f"{source_name}.csv"
                    content = await upload.read()
                    if not content:
                        return JSONResponse(
                            status_code=400,
                            content={"error": f"[{source_name}] Uploaded file '{upload.filename}' is empty."},
                        )
                    dest.write_bytes(content)
                    src_dict["file_path"] = str(dest.resolve())
                else:
                    # Keep pointing to existing baseline file
                    existing = (PROJECT_ROOT / src_dict["file_path"]).resolve()
                    src_dict["file_path"] = str(existing)

                if source_name in parsed_overrides and isinstance(parsed_overrides[source_name], dict):
                    _apply_override_mapping(src_dict, parsed_overrides[source_name])

            run_catalog_path = upload_batch_dir / "source_catalog.yaml"
            run_catalog_path.write_text(yaml.safe_dump(catalog_dict), encoding="utf-8")

        scorecard = run_pipeline(
            catalog_path=run_catalog_path,
            db_path=DEFAULT_DB_PATH,
            reports_dir=DEFAULT_REPORTS_DIR,
            sql_views_path=DEFAULT_SQL_VIEWS_PATH,
            base_dir=PROJECT_ROOT,
            strict_extra_columns=strict_extra_columns,
        )
        return JSONResponse(
            status_code=200,
            content={
                "status": "ok",
                "run_id": scorecard["run_id"],
                "overall": scorecard["overall"],
                "used_uploads": has_upload,
            },
        )
    except (SchemaDriftError, ValueError, FileNotFoundError) as exc:
        logger.warning("UI pipeline run rejected: %s", exc)
        return JSONResponse(status_code=400, content={"error": str(exc)})
    except Exception as exc:
        logger.exception("UI pipeline run failed: %s", exc)
        return JSONResponse(status_code=500, content={"error": f"Pipeline failed: {exc}"})
    finally:
        # Avoid leaking empty batch dirs on early errors? Keep only if CSVs were actually saved.
        if upload_batch_dir is not None and upload_batch_dir.exists() and not any(upload_batch_dir.glob("*.csv")):
            shutil.rmtree(upload_batch_dir, ignore_errors=True)
