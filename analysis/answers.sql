-- Queries for the submission screenshots. Replace rearc_quest if you used another catalog.

-- Q1: mean and standard deviation of US population, 2013-2018
SELECT * FROM rearc_quest.gold.q1_population_stats;

-- Q2: best year per series, with labels
SELECT series_id, series_label, best_year, summed_value, periods_summed, basis
FROM rearc_quest.gold.q2_series_best_year
ORDER BY series_id;

-- Q3: PRS30006032 / Q01 value by year with population
SELECT * FROM rearc_quest.gold.q3_series_value_with_population
ORDER BY year;

-- SQL vs PySpark parity + coverage (all mismatched_rows must be 0)
SELECT * FROM rearc_quest.validation.parity_checks ORDER BY check_name;

-- Idempotency evidence: what has been landed, and when
SELECT source, file_name, status, version, remote_size, updated_at
FROM rearc_quest.raw.ingestion_manifest
ORDER BY source, file_name;

-- Bronze keeps every landed version (audit trail)
SELECT file_name, source_version, COUNT(*) AS lines
FROM rearc_quest.bronze.bls_pr_raw
GROUP BY file_name, source_version
ORDER BY file_name, source_version;

-- Data quality: expectation pass/fail counts from the pipeline event log
SELECT
  timestamp,
  details:flow_progress.data_quality.expectations AS expectations
FROM event_log(TABLE(rearc_quest.silver.bls_pr_data))
WHERE event_type = 'flow_progress'
  AND details:flow_progress.data_quality.expectations IS NOT NULL
ORDER BY timestamp DESC
LIMIT 50;
