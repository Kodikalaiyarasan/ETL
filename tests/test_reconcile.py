"""Unit tests for deduplication, SKU matching, and quarantine routing."""

from __future__ import annotations

import pandas as pd

from src.config import SourceCatalog
from src.reconcile import (
    _reconcile_field_claims,
    _reconcile_sim_exports,
    _split_duplicates,
    match_sku_to_bench,
)


def _base_row(
    record_id: str,
    raw_hash: str,
    raw_sku: str = "TR-101-A",
    norm_sku: str = "TR-101-A",
    source_name: str = "bench_tests",
    row_num: int = 1,
) -> dict:
    return {
        "run_id": "test_run",
        "source_name": source_name,
        "record_id": record_id,
        "raw_sku": raw_sku,
        "normalized_sku": norm_sku,
        "_raw_row_hash": raw_hash,
        "_source_file": f"{source_name}.csv",
        "_raw_row_number": row_num,
        "_ingested_at": "2026-12-24T00:00:00+00:00",
        "raw_payload_json": "{}",
    }


def test_split_duplicates_exact_and_conflict() -> None:
    rows = [
        _base_row("BT-1", "hash_a", row_num=1),
        _base_row("BT-1", "hash_a", row_num=2),  # exact duplicate
        _base_row("BT-2", "hash_b1", row_num=3),
        _base_row("BT-2", "hash_b2", row_num=4),  # conflicting duplicate
        _base_row("BT-3", "hash_c", row_num=5),  # unique clean
    ]
    kept, quarantined = _split_duplicates(rows)

    kept_ids = [r["record_id"] for r in kept]
    assert sorted(kept_ids) == ["BT-1", "BT-3"]

    reasons = {(q["record_id"], q["failure_reason"]) for q in quarantined}
    assert ("BT-1", "DUP_EXACT_ROW") in reasons
    assert ("BT-2", "DUP_KEY_CONFLICT") in reasons
    # Both conflicting copies of BT-2 must be quarantined
    assert sum(1 for q in quarantined if q["record_id"] == "BT-2") == 2


def test_match_sku_exact_normalized_fuzzy_and_orphan() -> None:
    bench_skus = ["TR-101-A", "TR-104-B", "TR-201-EV"]

    matched, method, conf, _ = match_sku_to_bench("TR-101-A", "TR-101-A", bench_skus, 0.88, 0.85)
    assert (matched, method, conf) == ("TR-101-A", "EXACT", 1.0)

    matched, method, conf, _ = match_sku_to_bench("  tr_104_b ", "TR-104-B", bench_skus, 0.88, 0.85)
    assert (matched, method, conf) == ("TR-104-B", "NORMALIZED", 1.0)

    matched, method, conf, _ = match_sku_to_bench("TR-104-B1", "TR-104-B1", bench_skus, 0.88, 0.85)
    assert matched == "TR-104-B"
    assert method == "FUZZY"
    assert conf >= 0.88

    matched, method, _conf, _cand = match_sku_to_bench("LEGACY-999", "LEGACY-999", bench_skus, 0.88, 0.85)
    assert matched is None
    assert method == "UNMATCHED"


def test_sim_reconciliation_routes_unit_mismatch_stale_and_conflict(catalog: SourceCatalog) -> None:
    bench_refs = {
        "TR-101-A": {
            "earliest_date": pd.Timestamp("2025-01-16").date(),
            "mean_load_kn": 8.5,
            "mean_pressure_psi": 34.8,
            "mean_temp_c": 62.0,
            "mean_cycles": 48000.0,
            "run_count": 5,
        }
    }
    sim_df = pd.DataFrame(
        [
            # Valid older version -> STALE_SIM_VERSION
            {
                **_base_row("SIM-1", "h1", source_name="sim_exports", row_num=1),
                "sim_version": "v1.2",
                "event_date": "2025-02-01",
                "load_kn": 8.5,
                "pressure_psi": 35.0,
                "temp_c": 62.0,
                "cycles": 47000.0,
                "load_orig_value": 8500.0,
                "pressure_orig_value": 35.0,
                "parse_error_code": None,
                "parse_error_detail": None,
            },
            # Valid latest version -> clean winner
            {
                **_base_row("SIM-2", "h2", source_name="sim_exports", row_num=2),
                "sim_version": "v2.4",
                "event_date": "2025-03-01",
                "load_kn": 8.6,
                "pressure_psi": 35.2,
                "temp_c": 63.0,
                "cycles": 49000.0,
                "load_orig_value": 8600.0,
                "pressure_orig_value": 35.2,
                "parse_error_code": None,
                "parse_error_detail": None,
            },
            # Unit mismatch (kN passed as N) -> UNIT_MISMATCH_SUSPECTED
            {
                **_base_row("SIM-3", "h3", source_name="sim_exports", row_num=3),
                "sim_version": "v2.5",
                "event_date": "2025-03-15",
                "load_kn": 0.0085,
                "pressure_psi": 35.0,
                "temp_c": 62.0,
                "cycles": 48500.0,
                "load_orig_value": 8.5,
                "pressure_orig_value": 35.0,
                "parse_error_code": None,
                "parse_error_detail": None,
            },
            # Operating condition value conflict -> VALUE_CONFLICT
            {
                **_base_row("SIM-4", "h4", source_name="sim_exports", row_num=4),
                "sim_version": "v2.6",
                "event_date": "2025-04-01",
                "load_kn": 16.0,
                "pressure_psi": 60.0,
                "temp_c": 95.0,
                "cycles": 30000.0,
                "load_orig_value": 16000.0,
                "pressure_orig_value": 60.0,
                "parse_error_code": None,
                "parse_error_detail": None,
            },
        ]
    )

    clean, quarantined, _stats = _reconcile_sim_exports(sim_df, bench_refs, catalog)
    assert list(clean["record_id"]) == ["SIM-2"]

    q_map = {q["record_id"]: q["failure_reason"] for q in quarantined}
    assert q_map["SIM-1"] == "STALE_SIM_VERSION"
    assert q_map["SIM-3"] == "UNIT_MISMATCH_SUSPECTED"
    assert q_map["SIM-4"] == "VALUE_CONFLICT"


def test_field_claims_monotonic_and_orphan_routing(catalog: SourceCatalog) -> None:
    bench_refs = {
        "TR-201-EV": {
            "earliest_date": pd.Timestamp("2025-08-01").date(),
            "mean_load_kn": 12.2,
            "mean_pressure_psi": 46.4,
            "mean_temp_c": 68.0,
            "mean_cycles": 46000.0,
            "run_count": 4,
        }
    }
    claims_df = pd.DataFrame(
        [
            # Clean normalized match
            {
                **_base_row("CLM-1", "c1", raw_sku="  tr_201_ev ", norm_sku="TR-201-EV", source_name="field_claims", row_num=1),
                "event_date": "2026-01-10",
                "mileage_km": 21000.0,
                "failure_mode": "SIDEWALL_CRACK",
                "severity": "MEDIUM",
                "parse_error_code": None,
                "parse_error_detail": None,
            },
            # Claim date before bench test -> MONOTONIC_DATE_VIOLATION
            {
                **_base_row("CLM-2", "c2", raw_sku="TR-201-EV", norm_sku="TR-201-EV", source_name="field_claims", row_num=2),
                "event_date": "2025-01-10",
                "mileage_km": 5000.0,
                "failure_mode": "HEAT_BLISTER",
                "severity": "HIGH",
                "parse_error_code": None,
                "parse_error_detail": None,
            },
            # Orphan SKU -> ORPHAN_SKU
            {
                **_base_row("CLM-3", "c3", raw_sku="TR-999-OBS", norm_sku="TR-999-OBS", source_name="field_claims", row_num=3),
                "event_date": "2026-02-10",
                "mileage_km": 40000.0,
                "failure_mode": "UNEVEN_WEAR",
                "severity": "LOW",
                "parse_error_code": None,
                "parse_error_detail": None,
            },
            # Future timestamp -> LATE_FUTURE_TIMESTAMP
            {
                **_base_row("CLM-4", "c4", raw_sku="TR-201-EV", norm_sku="TR-201-EV", source_name="field_claims", row_num=4),
                "event_date": "2027-03-10",
                "mileage_km": 15000.0,
                "failure_mode": "UNEVEN_WEAR",
                "severity": "LOW",
                "parse_error_code": None,
                "parse_error_detail": None,
            },
        ]
    )

    clean, quarantined, stats = _reconcile_field_claims(claims_df, bench_refs, catalog)
    assert list(clean["record_id"]) == ["CLM-1"]
    assert stats["NORMALIZED"] == 1
    assert stats["UNMATCHED"] == 1

    q_map = {q["record_id"]: q["failure_reason"] for q in quarantined}
    assert q_map["CLM-2"] == "MONOTONIC_DATE_VIOLATION"
    assert q_map["CLM-3"] == "ORPHAN_SKU"
    assert q_map["CLM-4"] == "LATE_FUTURE_TIMESTAMP"


def test_reconcile_treats_nan_parse_error_code_as_absent(catalog: SourceCatalog) -> None:
    """Regression test for pandas 3.x turning None string cells into float('nan')."""
    from src.reconcile import _reconcile_bench_tests

    df = pd.DataFrame(
        [
            {
                **_base_row("BT-OK", "h_ok", source_name="bench_tests", row_num=1),
                "batch_id": "B202501-01",
                "event_date": "2025-05-01",
                "load_kn": 8.5,
                "pressure_psi": 34.8,
                "temp_c": 62.0,
                "cycles": 48000.0,
                "parse_error_code": float("nan"),
                "parse_error_detail": float("nan"),
            }
        ]
    )
    clean, quarantined, _stats = _reconcile_bench_tests(df, catalog)
    assert list(clean["record_id"]) == ["BT-OK"]
    assert quarantined == []

