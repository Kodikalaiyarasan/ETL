"""Cross-source reconciliation, deterministic + fuzzy SKU matching, and quarantine routing."""

from __future__ import annotations

import json
import logging
from dataclasses import dataclass, field
from datetime import date
from difflib import SequenceMatcher
from typing import Any

import duckdb
import pandas as pd

from src.config import SourceCatalog
from src.normalize import parse_semver_tuple

logger = logging.getLogger(__name__)


@dataclass
class ReconciliationResult:
    clean_frames: dict[str, pd.DataFrame]
    quarantine_df: pd.DataFrame
    match_stats: dict[str, dict[str, int]] = field(default_factory=dict)
    bench_sku_count: int = 0
    matched_sim_sku_count: int = 0


def _make_quarantine_entry(
    row: dict[str, Any],
    reasons: list[tuple[str, str]],
    candidate_sku: str | None = None,
    match_confidence: float | None = None,
) -> dict[str, Any]:
    primary_reason, primary_detail = reasons[0]
    all_reasons = [{"reason": r, "detail": d} for r, d in reasons]
    return {
        "run_id": row["run_id"],
        "source_name": row["source_name"],
        "record_id": str(row.get("record_id", "")),
        "failure_reason": primary_reason,
        "failure_detail": primary_detail,
        "all_reasons_json": json.dumps(all_reasons, separators=(",", ":")),
        "raw_sku": str(row.get("raw_sku", "")),
        "normalized_sku": str(row.get("normalized_sku", "")),
        "candidate_sku": candidate_sku,
        "match_confidence": round(float(match_confidence), 4) if match_confidence is not None else None,
        "_raw_row_hash": str(row["_raw_row_hash"]),
        "_source_file": str(row["_source_file"]),
        "_raw_row_number": int(row["_raw_row_number"]),
        "_ingested_at": str(row["_ingested_at"]),
        "raw_payload_json": str(row["raw_payload_json"]),
    }


def _is_present(value: Any) -> bool:
    """Return True only for non-null, non-NaN, non-empty values (safe across pandas 2.x/3.x)."""
    if value is None:
        return False
    try:
        if pd.isna(value):
            return False
    except (TypeError, ValueError):
        pass
    return str(value).strip() != ""


def _check_date_future(event_date_str: Any, as_of: date) -> tuple[str, str] | None:
    if not _is_present(event_date_str):
        return None
    try:
        dt = date.fromisoformat(str(event_date_str).strip())
    except ValueError:
        return ("INVALID_DATA_TYPE", f"Unparseable date: {event_date_str}")
    if dt > as_of:
        return (
            "LATE_FUTURE_TIMESTAMP",
            f"event_date {dt.isoformat()} is after pipeline as_of_date {as_of.isoformat()}",
        )
    return None


def _check_bounds(
    row: dict[str, Any],
    bounds: dict[str, tuple[float, float]],
) -> list[tuple[str, str]]:
    issues: list[tuple[str, str]] = []
    for col, (low, high) in bounds.items():
        val = row.get(col)
        if val is None or pd.isna(val):
            continue
        fval = float(val)
        if fval < low or fval > high:
            issues.append(
                (
                    "OUT_OF_BOUNDS",
                    f"{col}={fval:.4g} outside configured bounds [{low:g}, {high:g}]",
                )
            )
    return issues


def _check_sim_unit_mismatch(row: dict[str, Any]) -> list[tuple[str, str]]:
    """Detect probable unit-label mismatches before generic bounds checks."""
    issues: list[tuple[str, str]] = []
    load_unit = str(row.get("load_orig_unit", "N")).strip().lower()
    load_orig = row.get("load_orig_value")
    if load_unit == "n" and load_orig is not None and not pd.isna(load_orig):
        f_load = float(load_orig)
        if 0.5 <= f_load <= 50.0:
            issues.append(
                (
                    "UNIT_MISMATCH_SUSPECTED",
                    f"load_n={f_load:g} looks like kN scale instead of Newtons (expected 2000-25000 N)",
                )
            )
    pressure_unit = str(row.get("pressure_orig_unit", "psi")).strip().lower()
    pressure_orig = row.get("pressure_orig_value")
    if pressure_unit == "psi" and pressure_orig is not None and not pd.isna(pressure_orig):
        f_press = float(pressure_orig)
        if 0.5 <= f_press <= 10.0:
            issues.append(
                (
                    "UNIT_MISMATCH_SUSPECTED",
                    f"pressure_psi={f_press:g} looks like bar scale instead of psi (expected 18-140 psi)",
                )
            )
    return issues


def match_sku_to_bench(
    raw_sku: str,
    normalized_sku: str,
    bench_skus: list[str],
    fuzzy_auto_accept: float,
    fuzzy_candidate_floor: float,
) -> tuple[str | None, str, float, str | None]:
    """Match a SKU to canonical bench SKUs.

    Returns (matched_sku, match_method, confidence, best_candidate).
    """
    if not normalized_sku or not bench_skus:
        return (None, "UNMATCHED", 0.0, None)

    bench_set = set(bench_skus)
    if raw_sku == normalized_sku and normalized_sku in bench_set:
        return (normalized_sku, "EXACT", 1.0, normalized_sku)
    if normalized_sku in bench_set:
        return (normalized_sku, "NORMALIZED", 1.0, normalized_sku)

    best_sku: str | None = None
    best_ratio = 0.0
    for candidate in bench_skus:
        ratio = SequenceMatcher(None, normalized_sku, candidate).ratio()
        if ratio > best_ratio:
            best_ratio = ratio
            best_sku = candidate

    if best_sku is not None and best_ratio >= fuzzy_auto_accept:
        return (best_sku, "FUZZY", best_ratio, best_sku)

    hint = best_sku if best_ratio >= fuzzy_candidate_floor * 0.65 else None
    return (None, "UNMATCHED", best_ratio, hint)


def _split_duplicates(
    rows: list[dict[str, Any]],
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """Separate unique rows from exact and conflicting primary-key duplicates.

    - Exact duplicates (same record_id & identical _raw_row_hash): keep first copy,
      quarantine subsequent copies with DUP_EXACT_ROW.
    - Conflicting duplicates (same record_id & differing _raw_row_hash): quarantine
      ALL copies with DUP_KEY_CONFLICT so ambiguous measurements are never guessed.
    """
    grouped: dict[str, list[dict[str, Any]]] = {}
    for row in rows:
        raw_key = row.get("record_id", "")
        key = str(raw_key).strip() if _is_present(raw_key) else ""
        grouped.setdefault(key, []).append(row)

    kept: list[dict[str, Any]] = []
    quarantined: list[dict[str, Any]] = []

    for key, group in grouped.items():
        if key == "":
            for row in group:
                quarantined.append(
                    _make_quarantine_entry(
                        row,
                        [("MISSING_REQUIRED_VALUE", "Primary key record_id is empty")],
                    )
                )
            continue

        distinct_hashes = {str(r["_raw_row_hash"]) for r in group}
        if len(distinct_hashes) > 1:
            detail = (
                f"Conflicting duplicate key '{key}' has {len(distinct_hashes)} distinct payloads "
                f"across {len(group)} rows; all copies quarantined pending manual resolution"
            )
            for row in group:
                quarantined.append(
                    _make_quarantine_entry(row, [("DUP_KEY_CONFLICT", detail)])
                )
        else:
            kept.append(group[0])
            for dup in group[1:]:
                quarantined.append(
                    _make_quarantine_entry(
                        dup,
                        [
                            (
                                "DUP_EXACT_ROW",
                                f"Exact duplicate of key '{key}' (row_hash={dup['_raw_row_hash'][:12]})",
                            )
                        ],
                    )
                )

    return kept, quarantined


def _reconcile_bench_tests(
    df: pd.DataFrame,
    catalog: SourceCatalog,
) -> tuple[pd.DataFrame, list[dict[str, Any]], dict[str, int]]:
    src = catalog.sources["bench_tests"]
    rows = df.to_dict(orient="records")
    deduped, quarantined = _split_duplicates(rows)

    clean_rows: list[dict[str, Any]] = []
    stats = {"EXACT": 0, "NORMALIZED": 0, "FUZZY": 0, "UNMATCHED": 0}

    for row in deduped:
        reasons: list[tuple[str, str]] = []
        if _is_present(row.get("parse_error_code")):
            reasons.append((str(row["parse_error_code"]), str(row["parse_error_detail"])))
        future_issue = _check_date_future(row.get("event_date"), catalog.as_of_date)
        if future_issue:
            reasons.append(future_issue)
        reasons.extend(_check_bounds(row, src.bounds))

        if reasons:
            quarantined.append(_make_quarantine_entry(row, reasons))
            continue

        raw_sku = str(row["raw_sku"])
        norm_sku = str(row["normalized_sku"])
        match_method = "EXACT" if raw_sku == norm_sku else "NORMALIZED"
        stats[match_method] += 1

        clean = dict(row)
        clean["canonical_sku"] = norm_sku
        clean["sku_match_method"] = match_method
        clean["match_confidence"] = 1.0
        clean_rows.append(clean)

    return pd.DataFrame(clean_rows), quarantined, stats


def _build_bench_reference(clean_bench_df: pd.DataFrame) -> dict[str, dict[str, Any]]:
    if clean_bench_df.empty:
        return {}
    refs: dict[str, dict[str, Any]] = {}
    for sku, grp in clean_bench_df.groupby("canonical_sku"):
        refs[str(sku)] = {
            "earliest_date": date.fromisoformat(str(grp["event_date"].min())),
            "mean_load_kn": float(grp["load_kn"].mean()),
            "mean_pressure_psi": float(grp["pressure_psi"].mean()),
            "mean_temp_c": float(grp["temp_c"].mean()),
            "mean_cycles": float(grp["cycles"].mean()),
            "run_count": int(len(grp)),
        }
    return refs


def _check_operating_condition_conflict(
    sim_row: dict[str, Any],
    bench_ref: dict[str, Any],
    catalog: SourceCatalog,
) -> list[tuple[str, str]]:
    tol = catalog.reconciliation.operating_condition_tolerance
    issues: list[tuple[str, str]] = []

    b_load = bench_ref["mean_load_kn"]
    b_press = bench_ref["mean_pressure_psi"]
    b_temp = bench_ref["mean_temp_c"]

    s_load = float(sim_row["load_kn"])
    s_press = float(sim_row["pressure_psi"])
    s_temp = float(sim_row["temp_c"])

    load_rel = abs(s_load - b_load) / b_load if b_load else 0.0
    press_rel = abs(s_press - b_press) / b_press if b_press else 0.0
    temp_abs = abs(s_temp - b_temp)

    mismatches = []
    if load_rel > tol.load_kn_rel:
        mismatches.append(f"load {s_load:.2f} vs bench {b_load:.2f} kN ({load_rel*100:.1f}% diff)")
    if press_rel > tol.pressure_psi_rel:
        mismatches.append(f"pressure {s_press:.1f} vs bench {b_press:.1f} psi ({press_rel*100:.1f}% diff)")
    if temp_abs > tol.temp_c_abs:
        mismatches.append(f"temp {s_temp:.1f} vs bench {b_temp:.1f} C ({temp_abs:.1f} C diff)")

    if mismatches:
        issues.append(
            (
                "VALUE_CONFLICT",
                "Simulation test conditions diverge from bench baseline: " + "; ".join(mismatches),
            )
        )
    return issues


def _reconcile_sim_exports(
    df: pd.DataFrame,
    bench_refs: dict[str, dict[str, Any]],
    catalog: SourceCatalog,
) -> tuple[pd.DataFrame, list[dict[str, Any]], dict[str, int]]:
    src = catalog.sources["sim_exports"]
    bench_skus = sorted(bench_refs.keys())
    rows = df.to_dict(orient="records")
    deduped, quarantined = _split_duplicates(rows)

    candidates: list[dict[str, Any]] = []
    stats = {"EXACT": 0, "NORMALIZED": 0, "FUZZY": 0, "UNMATCHED": 0}

    for row in deduped:
        reasons: list[tuple[str, str]] = []
        if _is_present(row.get("parse_error_code")):
            reasons.append((str(row["parse_error_code"]), str(row["parse_error_detail"])))

        # Flag probable unit mismatches before generic bounds checks
        reasons.extend(_check_sim_unit_mismatch(row))
        future_issue = _check_date_future(row.get("event_date"), catalog.as_of_date)
        if future_issue:
            reasons.append(future_issue)
        reasons.extend(_check_bounds(row, src.bounds))

        matched_sku, match_method, confidence, best_candidate = match_sku_to_bench(
            raw_sku=str(row["raw_sku"]),
            normalized_sku=str(row["normalized_sku"]),
            bench_skus=bench_skus,
            fuzzy_auto_accept=catalog.reconciliation.fuzzy_auto_accept_threshold,
            fuzzy_candidate_floor=catalog.reconciliation.fuzzy_match_threshold,
        )

        if matched_sku is None:
            reasons.append(
                (
                    "ORPHAN_SKU",
                    f"No bench SKU match for '{row['raw_sku']}' (best candidate={best_candidate}, score={confidence:.2f})",
                )
            )
            stats["UNMATCHED"] += 1
        elif not reasons:
            # Only check cross-source value conflicts when numeric values are clean
            reasons.extend(_check_operating_condition_conflict(row, bench_refs[matched_sku], catalog))

        if reasons:
            quarantined.append(
                _make_quarantine_entry(
                    row,
                    reasons,
                    candidate_sku=best_candidate,
                    match_confidence=confidence,
                )
            )
            continue

        enriched = dict(row)
        enriched["canonical_sku"] = matched_sku
        enriched["sku_match_method"] = match_method
        enriched["match_confidence"] = round(confidence, 4)
        enriched["_ver_key"] = parse_semver_tuple(str(row.get("sim_version", "")))
        candidates.append(enriched)

    # Keep only the latest simulation version per canonical_sku; quarantine stale versions
    grouped: dict[str, list[dict[str, Any]]] = {}
    for cand in candidates:
        grouped.setdefault(str(cand["canonical_sku"]), []).append(cand)

    clean_rows: list[dict[str, Any]] = []
    for sku, group in grouped.items():
        group_sorted = sorted(
            group,
            key=lambda r: (r["_ver_key"], str(r["event_date"]), str(r["record_id"])),
            reverse=True,
        )
        winner = group_sorted[0]
        stats[str(winner["sku_match_method"])] += 1
        winner.pop("_ver_key", None)
        clean_rows.append(winner)

        for stale in group_sorted[1:]:
            stale.pop("_ver_key", None)
            quarantined.append(
                _make_quarantine_entry(
                    stale,
                    [
                        (
                            "STALE_SIM_VERSION",
                            f"Superseded by sim_version '{winner['sim_version']}' ({winner['record_id']}) for SKU {sku}",
                        )
                    ],
                    candidate_sku=sku,
                    match_confidence=float(stale["match_confidence"]),
                )
            )

    return pd.DataFrame(clean_rows), quarantined, stats


def _reconcile_field_claims(
    df: pd.DataFrame,
    bench_refs: dict[str, dict[str, Any]],
    catalog: SourceCatalog,
) -> tuple[pd.DataFrame, list[dict[str, Any]], dict[str, int]]:
    src = catalog.sources["field_claims"]
    bench_skus = sorted(bench_refs.keys())
    allowed_severity = set(src.allowed_values.get("severity", []))

    rows = df.to_dict(orient="records")
    deduped, quarantined = _split_duplicates(rows)

    clean_rows: list[dict[str, Any]] = []
    stats = {"EXACT": 0, "NORMALIZED": 0, "FUZZY": 0, "UNMATCHED": 0}

    for row in deduped:
        reasons: list[tuple[str, str]] = []
        if _is_present(row.get("parse_error_code")):
            reasons.append((str(row["parse_error_code"]), str(row["parse_error_detail"])))

        future_issue = _check_date_future(row.get("event_date"), catalog.as_of_date)
        if future_issue:
            reasons.append(future_issue)

        reasons.extend(_check_bounds(row, src.bounds))

        sev_raw = row.get("severity", "")
        sev = str(sev_raw).strip().upper() if _is_present(sev_raw) else ""
        if allowed_severity and sev and sev not in allowed_severity:
            reasons.append(
                (
                    "INVALID_ENUM_VALUE",
                    f"severity='{sev}' not in allowed values {sorted(allowed_severity)}",
                )
            )

        matched_sku, match_method, confidence, best_candidate = match_sku_to_bench(
            raw_sku=str(row["raw_sku"]),
            normalized_sku=str(row["normalized_sku"]),
            bench_skus=bench_skus,
            fuzzy_auto_accept=catalog.reconciliation.fuzzy_auto_accept_threshold,
            fuzzy_candidate_floor=catalog.reconciliation.fuzzy_match_threshold,
        )

        if matched_sku is None:
            reasons.append(
                (
                    "ORPHAN_SKU",
                    f"No bench SKU match for '{row['raw_sku']}' (best candidate={best_candidate}, score={confidence:.2f})",
                )
            )
            stats["UNMATCHED"] += 1
        elif _is_present(row.get("event_date")):
            try:
                claim_dt = date.fromisoformat(str(row["event_date"]).strip())
                earliest_bench_dt = bench_refs[matched_sku]["earliest_date"]
                if claim_dt < earliest_bench_dt:
                    reasons.append(
                        (
                            "MONOTONIC_DATE_VIOLATION",
                            f"claim_date {claim_dt.isoformat()} precedes earliest bench test "
                            f"{earliest_bench_dt.isoformat()} for SKU {matched_sku}",
                        )
                    )
            except ValueError:
                pass

        if reasons:
            quarantined.append(
                _make_quarantine_entry(
                    row,
                    reasons,
                    candidate_sku=best_candidate,
                    match_confidence=confidence,
                )
            )
            continue

        stats[match_method] += 1
        clean = dict(row)
        clean["canonical_sku"] = matched_sku
        clean["sku_match_method"] = match_method
        clean["match_confidence"] = round(confidence, 4)
        clean_rows.append(clean)

    return pd.DataFrame(clean_rows), quarantined, stats


def _write_clean_table(
    conn: duckdb.DuckDBPyConnection,
    table_name: str,
    df: pd.DataFrame,
    run_id: str,
    normalized_table: str | None = None,
) -> None:
    exists = conn.execute(
        """
        SELECT COUNT(*)
        FROM information_schema.tables
        WHERE table_schema = 'main' AND table_name = ?
        """,
        [table_name],
    ).fetchall()[0][0]

    if df.empty:
        if exists:
            conn.execute(f'DELETE FROM "{table_name}" WHERE run_id = ?', [run_id])
        elif normalized_table:
            conn.execute(
                f'CREATE TABLE "{table_name}" AS '
                f'SELECT *, CAST(NULL AS VARCHAR) AS canonical_sku, '
                f'CAST(NULL AS VARCHAR) AS sku_match_method, '
                f'CAST(NULL AS DOUBLE) AS match_confidence '
                f'FROM "{normalized_table}" WHERE 1 = 0'
            )
        return

    conn.register("_tmp_clean_df", df)
    try:
        if not exists:
            conn.execute(f'CREATE TABLE "{table_name}" AS SELECT * FROM _tmp_clean_df')
        else:
            conn.execute(f'DELETE FROM "{table_name}" WHERE run_id = ?', [run_id])
            conn.execute(f'INSERT INTO "{table_name}" SELECT * FROM _tmp_clean_df')
    finally:
        conn.unregister("_tmp_clean_df")


def _write_quarantine_table(
    conn: duckdb.DuckDBPyConnection,
    quarantine_df: pd.DataFrame,
    run_id: str,
) -> None:
    conn.execute("DELETE FROM quarantine_records WHERE run_id = ?", [run_id])
    if quarantine_df.empty:
        return
    conn.register("_tmp_quarantine_df", quarantine_df)
    try:
        conn.execute(
            """
            INSERT INTO quarantine_records (
                run_id, source_name, record_id, failure_reason, failure_detail,
                all_reasons_json, raw_sku, normalized_sku, candidate_sku,
                match_confidence, _raw_row_hash, _source_file, _raw_row_number,
                _ingested_at, raw_payload_json
            )
            SELECT
                run_id, source_name, record_id, failure_reason, failure_detail,
                all_reasons_json, raw_sku, normalized_sku, candidate_sku,
                match_confidence, _raw_row_hash, _source_file, _raw_row_number,
                _ingested_at, raw_payload_json
            FROM _tmp_quarantine_df
            """
        )
    finally:
        conn.unregister("_tmp_quarantine_df")


def reconcile_all(
    conn: duckdb.DuckDBPyConnection,
    catalog: SourceCatalog,
    normalized_frames: dict[str, pd.DataFrame],
    run_id: str,
) -> ReconciliationResult:
    """Reconcile all sources, write clean & quarantine tables, return summary."""
    clean_bench, q_bench, bench_stats = _reconcile_bench_tests(
        normalized_frames["bench_tests"], catalog
    )
    bench_refs = _build_bench_reference(clean_bench)

    clean_sim, q_sim, sim_stats = _reconcile_sim_exports(
        normalized_frames["sim_exports"], bench_refs, catalog
    )
    clean_claims, q_claims, claim_stats = _reconcile_field_claims(
        normalized_frames["field_claims"], bench_refs, catalog
    )

    all_quarantine = q_bench + q_sim + q_claims
    quarantine_cols = [
        "run_id", "source_name", "record_id", "failure_reason", "failure_detail",
        "all_reasons_json", "raw_sku", "normalized_sku", "candidate_sku",
        "match_confidence", "_raw_row_hash", "_source_file", "_raw_row_number",
        "_ingested_at", "raw_payload_json",
    ]
    quarantine_df = (
        pd.DataFrame(all_quarantine, columns=quarantine_cols)
        if all_quarantine
        else pd.DataFrame(columns=quarantine_cols)
    )

    _write_clean_table(
        conn,
        catalog.sources["bench_tests"].clean_table,
        clean_bench,
        run_id,
        normalized_table=catalog.sources["bench_tests"].normalized_table,
    )
    _write_clean_table(
        conn,
        catalog.sources["sim_exports"].clean_table,
        clean_sim,
        run_id,
        normalized_table=catalog.sources["sim_exports"].normalized_table,
    )
    _write_clean_table(
        conn,
        catalog.sources["field_claims"].clean_table,
        clean_claims,
        run_id,
        normalized_table=catalog.sources["field_claims"].normalized_table,
    )
    _write_quarantine_table(conn, quarantine_df, run_id)

    matched_sim_skus = (
        set(clean_sim["canonical_sku"].astype(str).unique())
        if not clean_sim.empty
        else set()
    )

    logger.info(
        "Reconciliation complete (run_id=%s): clean[bench=%d, sim=%d, claims=%d], quarantined=%d",
        run_id,
        len(clean_bench),
        len(clean_sim),
        len(clean_claims),
        len(quarantine_df),
    )

    return ReconciliationResult(
        clean_frames={
            "bench_tests": clean_bench,
            "sim_exports": clean_sim,
            "field_claims": clean_claims,
        },
        quarantine_df=quarantine_df,
        match_stats={
            "bench_tests": bench_stats,
            "sim_exports": sim_stats,
            "field_claims": claim_stats,
        },
        bench_sku_count=len(bench_refs),
        matched_sim_sku_count=len(matched_sim_skus & set(bench_refs.keys())),
    )

