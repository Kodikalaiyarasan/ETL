"""Tests for the FastAPI local web UI endpoints."""

from __future__ import annotations

import json
from pathlib import Path

from fastapi.testclient import TestClient

from src.config import DEFAULT_SQL_VIEWS_PATH
from src.generate_data import generate_all
from src.ui import app as ui_app


def _patch_ui_paths(monkeypatch, tmp_path: Path) -> Path:
    db_path = tmp_path / "data" / "warehouse.duckdb"
    reports_dir = tmp_path / "reports"
    uploads_dir = tmp_path / "data" / "uploads"
    raw_dir = tmp_path / "data" / "raw"
    generate_all(output_dir=raw_dir, seed=42)

    # Write catalog pointing to tmp raw dir
    import yaml
    from src.config import DEFAULT_CATALOG_PATH

    cat_dict = yaml.safe_load(DEFAULT_CATALOG_PATH.read_text(encoding="utf-8"))
    for name in ("bench_tests", "sim_exports", "field_claims"):
        cat_dict["sources"][name]["file_path"] = str((raw_dir / f"{name}.csv").resolve())
    cat_path = tmp_path / "source_catalog.yaml"
    cat_path.write_text(yaml.safe_dump(cat_dict), encoding="utf-8")

    monkeypatch.setattr(ui_app, "DEFAULT_CATALOG_PATH", cat_path)
    monkeypatch.setattr(ui_app, "DEFAULT_DB_PATH", db_path)
    monkeypatch.setattr(ui_app, "DEFAULT_REPORTS_DIR", reports_dir)
    monkeypatch.setattr(ui_app, "DEFAULT_SQL_VIEWS_PATH", DEFAULT_SQL_VIEWS_PATH)
    monkeypatch.setattr(ui_app, "UPLOADS_DIR", uploads_dir)
    monkeypatch.setattr(ui_app, "PROJECT_ROOT", tmp_path)
    return raw_dir


def test_ui_index_and_catalog(monkeypatch, tmp_path: Path) -> None:
    _patch_ui_paths(monkeypatch, tmp_path)
    client = TestClient(ui_app.app)

    home = client.get("/")
    assert home.status_code == 200
    assert "Engineering Data Reconciliation" in home.text

    cat = client.get("/api/catalog")
    assert cat.status_code == 200
    body = cat.json()
    assert len(body["sources"]) == 3
    assert all(s["exists"] for s in body["sources"])


def test_ui_run_results_and_csv_exports(monkeypatch, tmp_path: Path) -> None:
    _patch_ui_paths(monkeypatch, tmp_path)
    client = TestClient(ui_app.app)

    # Run with baseline datasets
    run_resp = client.post("/api/run")
    assert run_resp.status_code == 200
    payload = run_resp.json()
    assert payload["status"] == "ok"
    assert payload["overall"]["total_rows"] == 191

    # Inspect results payload
    res = client.get("/api/results")
    assert res.status_code == 200
    data = res.json()
    assert data["has_data"] is True
    assert len(data["clean_runs"]) == 71
    assert len(data["drift"]) == 14
    assert len(data["quarantine"]) == 41
    assert len(data["dq_checks"]) == 43
    assert data["chart_available"] is True

    # Chart & CSV exports
    assert client.get("/api/chart").status_code == 200
    for kind in ("clean", "drift", "quarantine", "dq"):
        exp = client.get(f"/api/export/{kind}")
        assert exp.status_code == 200
        assert "text/csv" in exp.headers["content-type"]
        assert len(exp.text.splitlines()) > 1


def test_ui_upload_renamed_columns_with_override(monkeypatch, tmp_path: Path) -> None:
    _patch_ui_paths(monkeypatch, tmp_path)
    client = TestClient(ui_app.app)

    bench_csv = (
        "test_id,sku,lot,dt,force_kn,press_bar,temp_c,life\n"
        "BT-1,TR-101-A,L1,2025-05-01,8.5,2.4,62.0,48000\n"
    )
    overrides = {
        "bench_tests": {
            "columns": {
                "record_id": "test_id",
                "raw_sku": "sku",
                "batch_id": "lot",
                "event_date": "dt",
                "load_orig_value": "force_kn",
                "pressure_orig_value": "press_bar",
                "temp_orig_value": "temp_c",
                "cycles": "life",
            },
            "units": {
                "load_orig_value": "kN",
                "pressure_orig_value": "bar",
                "temp_orig_value": "C",
            },
        }
    }

    resp = client.post(
        "/api/run",
        files={"bench_tests": ("custom_bench.csv", bench_csv.encode("utf-8"), "text/csv")},
        data={"overrides": json.dumps(overrides)},
    )
    assert resp.status_code == 200
    assert resp.json()["used_uploads"] is True
    assert resp.json()["overall"]["passed_rows"] >= 1


def test_ui_upload_bad_schema_returns_400(monkeypatch, tmp_path: Path) -> None:
    _patch_ui_paths(monkeypatch, tmp_path)
    client = TestClient(ui_app.app)

    resp = client.post(
        "/api/run",
        files={"bench_tests": ("broken.csv", b"col_a,col_b\n1,2\n", "text/csv")},
    )
    assert resp.status_code == 400
    assert "schema drift" in resp.json()["error"].lower()

