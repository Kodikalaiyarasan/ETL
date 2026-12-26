# Data Quality Scorecard — Run `run_20261226T084720_202199Z`

**Pipeline:** Multi-Source Engineering Data Reconciliation & Quality Pipeline  
**Catalog Version:** `1.0.0` | **As-Of Date:** `2026-12-24`  
**Generated (UTC):** `2026-12-26T08:47:21.091097+00:00`

## Executive KPIs

| Metric | Value |
| :--- | ---: |
| Total Raw Rows Processed | 191 |
| Clean Reconciled Rows | 150 |
| Quarantined Rows (Auditable) | 41 |
| Overall Pass Rate | **78.53%** |
| Row Conservation Verified | YES |
| Sim-vs-Bench SKU Coverage | **93.33%** (14/15 SKUs) |
| Automated DQ Checks | 43 PASS / 0 WARN / 0 FAIL |

## Source-Level Breakdown

| Source | Raw Rows | Clean | Quarantined | Pass Rate | Orphan % | Exact / Norm / Fuzzy |
| :--- | ---: | ---: | ---: | ---: | ---: | :--- |
| `bench_tests` | 78 | 71 | 7 | 91.03% | 0.00% | 66 / 5 / 0 |
| `sim_exports` | 35 | 14 | 21 | 40.00% | 2.86% | 12 / 2 / 0 |
| `field_claims` | 78 | 65 | 13 | 83.33% | 5.13% | 18 / 44 / 3 |

## Quarantine Breakdown by Failure Reason

| Failure Reason | Count | Share of Quarantined |
| :--- | ---: | ---: |
| `STALE_SIM_VERSION` | 12 | 29.3% |
| `DUP_KEY_CONFLICT` | 6 | 14.6% |
| `DUP_EXACT_ROW` | 5 | 12.2% |
| `ORPHAN_SKU` | 5 | 12.2% |
| `MISSING_REQUIRED_VALUE` | 4 | 9.8% |
| `LATE_FUTURE_TIMESTAMP` | 2 | 4.9% |
| `OUT_OF_BOUNDS` | 2 | 4.9% |
| `UNIT_MISMATCH_SUSPECTED` | 2 | 4.9% |
| `INVALID_ENUM_VALUE` | 1 | 2.4% |
| `MONOTONIC_DATE_VIOLATION` | 1 | 2.4% |
| `VALUE_CONFLICT` | 1 | 2.4% |

## Simulation vs. Bench Drift Summary

| Metric | Value |
| :--- | ---: |
| SKU Pairs Evaluated | 14 |
| Mean Absolute Drift | 12.48% |
| Median Absolute Drift | 15.89% |
| Aligned / Over-Predict / Under-Predict | 6 / 7 / 1 |

## DQ Rule Warnings & Failures

All automated data quality checks passed.

---
_Every quarantined record is retained in DuckDB table `quarantine_records` (view `v_quarantine_audit`) with its `_raw_row_hash`, source file, and full JSON payload._
