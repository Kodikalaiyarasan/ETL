"""Tests verifying normalization is fully driven by config/source_catalog.yaml."""

from __future__ import annotations

from pathlib import Path

import duckdb
import pytest
import yaml

from src.cli import run_pipeline
from src.config import DEFAULT_SQL_VIEWS_PATH
from src.normalize import get_unit_converter


def test_unsupported_unit_conversion_raises_clear_error() -> None:
    with pytest.raises(ValueError, match="Unsupported unit conversion"):
        get_unit_converter("lightyears", "psi")


def test_renamed_columns_and_custom_units_work_with_yaml_only(tmp_path: Path) -> None:
    """Renaming every CSV column and switching units via YAML requires zero code changes."""
    raw_dir = tmp_path / "data" / "raw"
    raw_dir.mkdir(parents=True)

    # Custom column names + alternate units (MPa, K, kN, bar, mi)
    (raw_dir / "bench_custom.csv").write_text(
        "test_id,product_id,lot_no,dt,force_lbf,press_mpa,temp_k,life_cycles\n"
        "BT-1,TR-101-A,LOT1,2025-05-01,2000,0.24,335.15,48000\n",
        encoding="utf-8",
    )
    (raw_dir / "sim_custom.csv").write_text(
        "export_id,part_num,ver,exec_dt,force_kn,press_bar,temp_c,est_life\n"
        "SIM-1,tr_101_a,v3.0,2025-06-01,8.9,2.4,62.0,49000\n",
        encoding="utf-8",
    )
    (raw_dir / "claims_custom.csv").write_text(
        "ticket_no,item_code,reported_on,distance_mi,defect,level\n"
        "CLM-1,TR-101-A,2026-01-10,10000,TREAD_SEPARATION,HIGH\n",
        encoding="utf-8",
    )

    custom_catalog = {
        "schema_version": "2.0.0",
        "pipeline_name": "Custom Schema Test Pipeline",
        "as_of_date": "2026-12-24",
        "canonical_units": {
            "load": "kN",
            "pressure": "psi",
            "temperature": "C",
            "cycles": "cycles",
            "mileage": "km",
        },
        "reconciliation": {
            "fuzzy_match_threshold": 0.85,
            "fuzzy_auto_accept_threshold": 0.88,
            "operating_condition_tolerance": {
                "load_kn_rel": 0.15,
                "pressure_psi_rel": 0.15,
                "temp_c_abs": 10.0,
            },
            "drift_tolerance_pct": 15.0,
        },
        "sources": {
            "bench_tests": {
                "name": "bench_tests",
                "description": "Custom bench schema",
                "file_path": "data/raw/bench_custom.csv",
                "staging_table": "stg_bench_tests",
                "normalized_table": "norm_bench_tests",
                "clean_table": "clean_bench_tests",
                "primary_keys": ["test_id"],
                "refresh_sla_hours": 24,
                "expected_columns": ["test_id", "product_id", "lot_no", "dt", "force_lbf", "press_mpa", "temp_k", "life_cycles"],
                "required_columns": ["test_id", "product_id", "lot_no", "dt", "force_lbf", "press_mpa", "temp_k", "life_cycles"],
                "column_mapping": {
                    "test_id": "record_id",
                    "product_id": "raw_sku",
                    "lot_no": "batch_id",
                    "dt": "event_date",
                    "force_lbf": "load_orig_value",
                    "press_mpa": "pressure_orig_value",
                    "temp_k": "temp_orig_value",
                    "life_cycles": "cycles",
                },
                "data_types": {},
                "unit_specs": {
                    "force_lbf": "lbf",
                    "press_mpa": "MPa",
                    "temp_k": "K",
                    "life_cycles": "cycles",
                },
                "null_thresholds": {"test_id": 0.0, "product_id": 0.0},
                "bounds": {"load_kn": [2.0, 25.0], "pressure_psi": [18.0, 140.0], "temp_c": [-20.0, 140.0], "cycles": [500.0, 500000.0]},
            },
            "sim_exports": {
                "name": "sim_exports",
                "description": "Custom sim schema",
                "file_path": "data/raw/sim_custom.csv",
                "staging_table": "stg_sim_exports",
                "normalized_table": "norm_sim_exports",
                "clean_table": "clean_sim_exports",
                "primary_keys": ["export_id"],
                "refresh_sla_hours": 48,
                "expected_columns": ["export_id", "part_num", "ver", "exec_dt", "force_kn", "press_bar", "temp_c", "est_life"],
                "required_columns": ["export_id", "part_num", "ver", "exec_dt", "force_kn", "press_bar", "temp_c", "est_life"],
                "column_mapping": {
                    "export_id": "record_id",
                    "part_num": "raw_sku",
                    "ver": "sim_version",
                    "exec_dt": "event_date",
                    "force_kn": "load_orig_value",
                    "press_bar": "pressure_orig_value",
                    "temp_c": "temp_orig_value",
                    "est_life": "cycles",
                },
                "data_types": {},
                "unit_specs": {
                    "force_kn": "kN",
                    "press_bar": "bar",
                    "temp_c": "C",
                    "est_life": "cycles",
                },
                "null_thresholds": {"export_id": 0.0, "part_num": 0.0},
                "bounds": {"load_kn": [2.0, 25.0], "pressure_psi": [18.0, 140.0], "temp_c": [-20.0, 140.0], "cycles": [500.0, 500000.0]},
            },
            "field_claims": {
                "name": "field_claims",
                "description": "Custom field claims schema",
                "file_path": "data/raw/claims_custom.csv",
                "staging_table": "stg_field_claims",
                "normalized_table": "norm_field_claims",
                "clean_table": "clean_field_claims",
                "primary_keys": ["ticket_no"],
                "refresh_sla_hours": 12,
                "expected_columns": ["ticket_no", "item_code", "reported_on", "distance_mi", "defect", "level"],
                "required_columns": ["ticket_no", "item_code", "reported_on", "distance_mi", "defect", "level"],
                "column_mapping": {
                    "ticket_no": "record_id",
                    "item_code": "raw_sku",
                    "reported_on": "event_date",
                    "distance_mi": "mileage_km",
                    "defect": "failure_mode",
                    "level": "severity",
                },
                "data_types": {},
                "unit_specs": {"distance_mi": "mi"},
                "null_thresholds": {"ticket_no": 0.0, "item_code": 0.0},
                "bounds": {"mileage_km": [0.0, 400000.0]},
                "allowed_values": {"severity": ["LOW", "MEDIUM", "HIGH", "CRITICAL"]},
            },
        },
    }

    catalog_path = tmp_path / "source_catalog.yaml"
    catalog_path.write_text(yaml.safe_dump(custom_catalog), encoding="utf-8")
    db_path = tmp_path / "data" / "warehouse.duckdb"
    reports_dir = tmp_path / "reports"

    scorecard = run_pipeline(
        catalog_path=catalog_path,
        db_path=db_path,
        reports_dir=reports_dir,
        sql_views_path=DEFAULT_SQL_VIEWS_PATH,
        base_dir=tmp_path,
    )

    assert scorecard["overall"]["total_rows"] == 3
    assert scorecard["overall"]["passed_rows"] == 3
    assert scorecard["overall"]["quarantined_rows"] == 0
    assert scorecard["dq_checks"]["failed"] == 0

    conn = duckdb.connect(str(db_path), read_only=True)
    try:
        bench_row = conn.execute(
            "SELECT load_kn, pressure_psi, temp_c, load_orig_unit, pressure_orig_unit, temp_orig_unit FROM clean_bench_tests"
        ).fetchone()
        assert bench_row[0] == pytest.approx(8.8964, abs=1e-3)  # 2000 lbf -> kN
        assert bench_row[1] == pytest.approx(34.8091, abs=1e-3)  # 0.24 MPa -> psi
        assert bench_row[2] == pytest.approx(62.0, abs=1e-3)  # 335.15 K -> C
        assert bench_row[3:] == ("lbf", "MPa", "K")

        sim_row = conn.execute(
            "SELECT load_kn, pressure_psi, temp_c, load_orig_unit, pressure_orig_unit, temp_orig_unit FROM clean_sim_exports"
        ).fetchone()
        assert sim_row[0] == pytest.approx(8.9, abs=1e-3)
        assert sim_row[1] == pytest.approx(34.8091, abs=1e-3)  # 2.4 bar -> psi
        assert sim_row[2] == pytest.approx(62.0, abs=1e-3)
        assert sim_row[3:] == ("kN", "bar", "C")

        claim_row = conn.execute(
            "SELECT mileage_km, mileage_orig_unit FROM clean_field_claims"
        ).fetchone()
        assert claim_row[0] == pytest.approx(16093.44, abs=0.05)  # 10000 mi -> km
        assert claim_row[1] == "mi"
    finally:
        conn.close()

