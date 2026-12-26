# Multi-Source Engineering Data Reconciliation & Quality Pipeline

A production-style, zero-cloud Python & SQL data engineering pipeline that unifies messy R&D engineering datasets — **physical test-bench logs**, **virtual finite-element simulation exports**, and **field warranty claims** — into a traceable, audit-ready **DuckDB** analytics warehouse.

---

## Architecture

```mermaid
flowchart LR
    subgraph Raw["Raw Engineering Feeds (data/raw/)"]
        B["bench_tests.csv\n(kN, bar, C)"]
        S["sim_exports.csv\n(N, psi, F)"]
        F["field_claims.csv\n(km, messy SKUs)"]
    end

    CAT["config/source_catalog.yaml\n(Schema, Units, SLA, Bounds)"]

    subgraph Pipe["Python Pipeline (src/)"]
        ING["src/ingest.py\nImmutable Staging\n+ SHA-256 Row Hash"]
        NRM["src/normalize.py\nPydantic v2 Validation\n+ Unit Conversion Provenance"]
        REC["src/reconcile.py\nExact / Normalized / Fuzzy\nSKU Matching + Quarantine"]
        VAL["src/validate.py\nSchema Drift, Nulls, Bounds,\nMonotonic Dates, Row Conservation"]
        SCR["src/scorecard.py\nKPIs, JSON, Markdown,\nMatplotlib Summary Chart"]
    end

    subgraph WH["DuckDB Warehouse (data/warehouse.duckdb)"]
        STG["stg_* Tables\n(Append-Only Raw Lineage)"]
        CLN["clean_* Tables\n(Canonical kN, psi, C)"]
        QRN["quarantine_records\n(Explicit Failure Reasons)"]
        DQT["dq_check_results\n(Automated Rule Audit)"]
        VW["sql/analytics_views.sql\nv_clean_reconciled_runs\nv_sim_vs_bench_drift\nv_quarantine_audit"]
    end

    subgraph Out["Reports (reports/)"]
        J["quality_scorecard.json"]
        M["quality_scorecard.md"]
        P["dq_summary.png"]
    end

    B & S & F --> ING
    CAT -.-> ING & NRM & REC & VAL
    ING --> STG --> NRM --> REC
    REC --> CLN & QRN
    REC --> VAL --> DQT
    CLN & QRN --> VW
    VW & DQT --> SCR --> J & M & P
```

---

## Repository Structure

```text
.
├── config/
│   └── source_catalog.yaml         # Metadata catalog: paths, PKs, schema, units, SLA, bounds
├── data/
│   ├── raw/                        # Synthetic messy CSV feeds (generated)
│   └── warehouse.duckdb            # Zero-setup local analytical warehouse (generated)
├── reports/
│   ├── quality_scorecard.json      # Machine-readable run metrics & DQ checks
│   ├── quality_scorecard.md        # Executive Markdown summary
│   └── dq_summary.png              # Pass vs. quarantine chart by source & reason
├── sql/
│   └── analytics_views.sql         # Analyst-ready DuckDB views
├── src/
│   ├── config.py                   # YAML catalog loader + Pydantic v2 config models
│   ├── db.py                       # DuckDB connection, DDL, and SQL view runner
│   ├── generate_data.py            # Reproducible messy R&D dataset generator
│   ├── ingest.py                   # Immutable staging loader + SHA-256 lineage + drift guard
│   ├── normalize.py                # Canonical schema, SKU cleaning, unit conversion provenance
│   ├── reconcile.py                # Dedup, exact/normalized/fuzzy matching, quarantine routing
│   ├── validate.py                 # Automated DQ rules & row-conservation checks
│   ├── scorecard.py                # Metrics aggregation & JSON/MD/PNG reporting
│   └── cli.py                      # Unified CLI entrypoint (`python -m src.cli run`)
├── tests/
│   ├── conftest.py
│   ├── test_unit_conversions.py
│   ├── test_reconcile.py
│   ├── test_validation.py
│   └── test_pipeline_integration.py
├── Makefile
├── pyproject.toml
└── requirements.txt
```

---

## Quickstart

### 1. Install Dependencies
Requires Python **3.10+** (tested on Python 3.10/3.11+). No cloud credentials or paid APIs required.

```bash
pip install -r requirements.txt
```

### 2. Generate Synthetic R&D Datasets
Creates `bench_tests.csv`, `sim_exports.csv`, and `field_claims.csv` in `data/raw/` with realistic noise (unit mismatches, stale simulation versions, duplicates, conflicting keys, missing values, orphaned SKUs, typos, late/future timestamps, and monotonic date violations).

```bash
python -m src.generate_data
```

### 3. Execute the Full Pipeline
Runs ingestion → normalization → reconciliation → validation → SQL view refresh → scorecard export in one command.

```bash
python -m src.cli run
```

Additional CLI subcommands:
```bash
python -m src.cli generate --seed 42
python -m src.cli views
python -m src.cli run --strict-extra-columns
```

Or via `Makefile`:
```bash
make all
```

### 4. Run Tests
```bash
pytest
```

---

## Sample Reconciliation Output

From a reproducible run (`seed=42`, 191 total raw rows across 3 sources):

```text
Total Rows: 191  |  Passed: 150  |  Quarantined: 41  |  Pass Rate: 78.53%
Row Conservation: VERIFIED  |  Sim-vs-Bench Coverage: 93.3% (14/15 SKUs)
DQ Checks: 43 PASS / 0 WARN / 0 FAIL  |  Median |Sim Drift|: 15.89%
------------------------------------------------------------------------
Source              Raw   Clean   Quar.   Pass %  Orphan %
bench_tests          78      71       7    91.0%      0.0%
sim_exports          35      14      21    40.0%      2.9%
field_claims         78      65      13    83.3%      5.1%
------------------------------------------------------------------------
Top Quarantine Reasons:
  - STALE_SIM_VERSION              12
  - DUP_KEY_CONFLICT                6
  - DUP_EXACT_ROW                   5
  - ORPHAN_SKU                      5
  - MISSING_REQUIRED_VALUE          4
  - LATE_FUTURE_TIMESTAMP           2
  - OUT_OF_BOUNDS                   2
  - UNIT_MISMATCH_SUSPECTED         2
  - INVALID_ENUM_VALUE              1
  - MONOTONIC_DATE_VIOLATION        1
  - VALUE_CONFLICT                  1
```

![Data Quality Summary](reports/dq_summary.png)

---

## Key SQL Analytics Views

All views in [`sql/analytics_views.sql`](sql/analytics_views.sql) automatically scope to the latest `run_id` in `pipeline_runs`, preserving immutable append-only history without double-counting analyst queries.

- **`v_clean_reconciled_runs`** — Joins clean bench tests, latest clean simulation exports, and aggregated clean field claims per `canonical_sku` with unit-conversion provenance and row-hash lineage.
- **`v_sim_vs_bench_drift`** — Compares simulation predicted cycles vs. physical bench mean/median cycles, computing signed drift %, operating-condition deltas (`load_delta_kn`, `pressure_delta_psi`, `temp_delta_c`), and status (`ALIGNED`, `OVER_PREDICT`, `UNDER_PREDICT`).
- **`v_quarantine_audit`** — Full audit trail for every quarantined row including `failure_reason`, `failure_detail`, `all_reasons_json`, `candidate_sku`, `match_confidence`, `_raw_row_hash`, and `raw_payload_json`.

Example query:
```bash
python -c "import duckdb; print(duckdb.connect('data/warehouse.duckdb').execute('SELECT canonical_sku, sim_version, bench_mean_cycles, sim_pred_cycles, drift_pct, drift_status FROM v_sim_vs_bench_drift LIMIT 10').fetchdf().to_string(index=False))"
```

---

## Design Decisions

1. **Quarantine Over Silent Drops (Row Conservation Invariant):**
   Dropping malformed or conflicting engineering measurements silently hides systemic sensor drift, broken ETL feeds, or test-bench regressions. Every raw row is strictly conserved (`raw_rows == clean_rows + quarantined_rows`) and verified on every run. Quarantined rows carry a primary `failure_reason`, `failure_detail`, `all_reasons_json`, and full original JSON payload.
2. **Quarantine Both Sides of Conflicting Duplicate Keys:**
   Exact duplicates (same primary key + identical SHA-256 payload hash) keep the first record and quarantine subsequent copies (`DUP_EXACT_ROW`). When two rows share a primary key with *different* payloads, **all** conflicting copies are quarantined (`DUP_KEY_CONFLICT`) rather than guessing which physical measurement is correct.
3. **Immutable Staging & SHA-256 Row-Hash Lineage:**
   Raw CSVs are read as strings (`dtype=str, keep_default_na=False`) and appended verbatim into `stg_*` tables with `_run_id`, `_ingested_at`, `_source_file`, `_raw_row_number`, and deterministic `_raw_row_hash`. Downstream clean and quarantined records trace back to the exact raw row hash.
4. **Explicit Unit Conversion Provenance:**
   All physical quantities standardize to canonical units (`kN`, `psi`, `C`, `km`) dynamically from `config/source_catalog.yaml` (`column_mapping` + `unit_specs`). Supported source units include `kN`/`N`/`lbf`, `psi`/`bar`/`kPa`/`MPa`, `C`/`F`/`K`, and `km`/`mi` — renaming CSV columns or switching units requires only a YAML edit, no Python changes. Normalized tables persist original values/units and conversion rules alongside converted values, and pre-bounds heuristics flag likely mislabeled units (`UNIT_MISMATCH_SUSPECTED`).
5. **Fail Loudly on Schema Breaks, Quarantine Row-Level Anomalies:**
   Missing required/expected columns defined in `config/source_catalog.yaml` immediately raise `SchemaDriftError` and abort the run, preventing corrupt partial loads. Unexpected extra columns are captured safely as staging drift warnings (or aborted when `--strict-extra-columns` is set). Row-level issues (bad types, nulls, outliers, stale sim versions, orphans) are isolated cleanly without halting healthy data.
6. **Zero-Setup DuckDB Warehouse:**
   DuckDB runs in-process with full analytical SQL support (`MEDIAN`, `STDDEV_SAMP`, CTEs, views) and zero external infrastructure, making local reproduction, CI testing, and portfolio review effortless.

