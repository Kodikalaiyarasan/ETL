-- Analytics Views for Multi-Source Engineering Data Reconciliation & Quality Pipeline
-- All views automatically scope to the latest completed (or most recent) pipeline run_id
-- so repeated executions preserve full immutable history without double-counting analysts' queries.

CREATE OR REPLACE VIEW v_clean_reconciled_runs AS
WITH latest_run AS (
    SELECT run_id
    FROM pipeline_runs
    WHERE status IN ('SUCCESS', 'RUNNING')
    ORDER BY started_at DESC
    LIMIT 1
),
bench_latest AS (
    SELECT *
    FROM clean_bench_tests
    WHERE run_id = (SELECT run_id FROM latest_run)
),
sim_latest AS (
    SELECT *
    FROM clean_sim_exports
    WHERE run_id = (SELECT run_id FROM latest_run)
),
claims_agg AS (
    SELECT
        canonical_sku,
        COUNT(*) AS field_claim_count,
        ROUND(AVG(mileage_km), 1) AS avg_claim_mileage_km,
        MIN(event_date) AS first_claim_date,
        MAX(event_date) AS last_claim_date,
        SUM(CASE WHEN severity IN ('HIGH', 'CRITICAL') THEN 1 ELSE 0 END) AS high_severity_claims,
        SUM(CASE WHEN sku_match_method = 'FUZZY' THEN 1 ELSE 0 END) AS fuzzy_matched_claims
    FROM clean_field_claims
    WHERE run_id = (SELECT run_id FROM latest_run)
    GROUP BY canonical_sku
)
SELECT
    b.run_id,
    b.record_id AS bench_run_id,
    b.canonical_sku,
    b.batch_id,
    b.event_date AS bench_test_date,
    b.load_kn AS bench_load_kn,
    b.pressure_psi AS bench_pressure_psi,
    b.temp_c AS bench_temp_c,
    b.cycles AS bench_cycles_to_fail,
    b.sku_match_method AS bench_sku_match_method,
    s.record_id AS latest_sim_id,
    s.sim_version AS latest_sim_version,
    s.event_date AS latest_sim_date,
    s.load_kn AS sim_load_kn,
    s.pressure_psi AS sim_pressure_psi,
    s.temp_c AS sim_temp_c,
    s.cycles AS sim_pred_cycles,
    s.sku_match_method AS sim_sku_match_method,
    s.match_confidence AS sim_match_confidence,
    CASE
        WHEN s.cycles IS NOT NULL AND b.cycles > 0
        THEN ROUND(((s.cycles - b.cycles) / b.cycles) * 100.0, 2)
        ELSE NULL
    END AS run_sim_drift_pct,
    COALESCE(c.field_claim_count, 0) AS field_claim_count,
    c.avg_claim_mileage_km,
    c.first_claim_date,
    c.last_claim_date,
    COALESCE(c.high_severity_claims, 0) AS high_severity_claims,
    COALESCE(c.fuzzy_matched_claims, 0) AS fuzzy_matched_claims,
    b.pressure_conversion_rule AS bench_pressure_conversion_rule,
    s.load_conversion_rule AS sim_load_conversion_rule,
    s.temp_conversion_formula AS sim_temp_conversion_formula,
    b._raw_row_hash AS bench_raw_row_hash
FROM bench_latest b
LEFT JOIN sim_latest s
    ON b.canonical_sku = s.canonical_sku
LEFT JOIN claims_agg c
    ON b.canonical_sku = c.canonical_sku
ORDER BY b.canonical_sku, b.event_date, b.record_id;


CREATE OR REPLACE VIEW v_sim_vs_bench_drift AS
WITH latest_run AS (
    SELECT run_id
    FROM pipeline_runs
    WHERE status IN ('SUCCESS', 'RUNNING')
    ORDER BY started_at DESC
    LIMIT 1
),
bench_sku_stats AS (
    SELECT
        canonical_sku,
        COUNT(*) AS bench_run_count,
        ROUND(AVG(cycles), 1) AS bench_mean_cycles,
        ROUND(MEDIAN(cycles), 1) AS bench_median_cycles,
        ROUND(STDDEV_SAMP(cycles), 1) AS bench_std_cycles,
        ROUND(AVG(load_kn), 2) AS bench_mean_load_kn,
        ROUND(AVG(pressure_psi), 2) AS bench_mean_pressure_psi,
        ROUND(AVG(temp_c), 2) AS bench_mean_temp_c,
        MIN(event_date) AS first_bench_date,
        MAX(event_date) AS last_bench_date
    FROM clean_bench_tests
    WHERE run_id = (SELECT run_id FROM latest_run)
    GROUP BY canonical_sku
),
sim_latest AS (
    SELECT *
    FROM clean_sim_exports
    WHERE run_id = (SELECT run_id FROM latest_run)
)
SELECT
    s.run_id,
    s.canonical_sku,
    s.record_id AS sim_id,
    s.sim_version,
    s.event_date AS sim_run_date,
    s.sku_match_method,
    s.match_confidence,
    b.bench_run_count,
    b.bench_mean_cycles,
    b.bench_median_cycles,
    b.bench_std_cycles,
    s.cycles AS sim_pred_cycles,
    ROUND(s.cycles - b.bench_mean_cycles, 1) AS abs_cycle_delta,
    ROUND(((s.cycles - b.bench_mean_cycles) / b.bench_mean_cycles) * 100.0, 2) AS drift_pct,
    ROUND(s.load_kn - b.bench_mean_load_kn, 2) AS load_delta_kn,
    ROUND(s.pressure_psi - b.bench_mean_pressure_psi, 2) AS pressure_delta_psi,
    ROUND(s.temp_c - b.bench_mean_temp_c, 2) AS temp_delta_c,
    CASE
        WHEN ABS(((s.cycles - b.bench_mean_cycles) / b.bench_mean_cycles) * 100.0) <= 15.0 THEN 'ALIGNED'
        WHEN s.cycles > b.bench_mean_cycles THEN 'OVER_PREDICT'
        ELSE 'UNDER_PREDICT'
    END AS drift_status
FROM sim_latest s
INNER JOIN bench_sku_stats b
    ON s.canonical_sku = b.canonical_sku
ORDER BY ABS(((s.cycles - b.bench_mean_cycles) / b.bench_mean_cycles) * 100.0) DESC;


CREATE OR REPLACE VIEW v_quarantine_audit AS
WITH latest_run AS (
    SELECT run_id
    FROM pipeline_runs
    WHERE status IN ('SUCCESS', 'RUNNING')
    ORDER BY started_at DESC
    LIMIT 1
)
SELECT
    q.run_id,
    q.source_name,
    q.record_id,
    q.failure_reason,
    q.failure_detail,
    q.all_reasons_json,
    q.raw_sku,
    q.normalized_sku,
    q.candidate_sku,
    q.match_confidence,
    q._source_file,
    q._raw_row_number,
    q._raw_row_hash,
    q._ingested_at,
    q.raw_payload_json
FROM quarantine_records q
WHERE q.run_id = (SELECT run_id FROM latest_run)
ORDER BY q.source_name, q.failure_reason, q._raw_row_number;

