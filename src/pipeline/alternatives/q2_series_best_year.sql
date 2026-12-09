-- Q2 ALTERNATIVE (Spark SQL). Primary: 04_gold_q2_series_best_year.py
--
-- Same rules as the primary: Q01-Q04 summed, Q05 (annual average) used only for
-- series with no quarterly data, sums rounded to 3 dp, ties -> most recent year.
-- Written as a ranked CTE rather than Databricks' QUALIFY so it also runs on
-- open-source Spark (used for the local logic check). On Databricks, QUALIFY
-- ROW_NUMBER() OVER (...) = 1 is an equivalent, shorter form.
-- parity_checks.py fails the pipeline if this ever disagrees with the PySpark primary.

CREATE OR REFRESH MATERIALIZED VIEW ${quest_catalog}.validation.q2_series_best_year_sql
COMMENT 'Spark SQL alternative to gold.q2_series_best_year (PySpark primary). Must match exactly.'
AS
WITH quarterly AS (
  SELECT
    series_id,
    year,
    ROUND(SUM(value), 3) AS summed_value,
    COUNT(*)             AS periods_summed,
    'sum_of_quarters'    AS basis
  FROM ${quest_catalog}.silver.bls_pr_data
  WHERE period RLIKE '^Q0[1-4]$'
  GROUP BY series_id, year
),
annual_only AS (
  SELECT
    d.series_id,
    d.year,
    ROUND(SUM(d.value), 3) AS summed_value,
    COUNT(*)               AS periods_summed,
    'annual_value_only'    AS basis
  FROM ${quest_catalog}.silver.bls_pr_data AS d
  LEFT ANTI JOIN (SELECT DISTINCT series_id FROM quarterly) AS q
    ON q.series_id = d.series_id
  WHERE d.period = 'Q05'
  GROUP BY d.series_id, d.year
),
yearly AS (
  SELECT * FROM quarterly
  UNION ALL
  SELECT * FROM annual_only
),
ranked AS (
  SELECT
    *,
    ROW_NUMBER() OVER (
      PARTITION BY series_id
      ORDER BY summed_value DESC, year DESC
    ) AS rank_in_series
  FROM yearly
)
SELECT
  r.series_id,
  s.series_label,
  s.measure_text  AS measure,
  s.sector_name   AS sector,
  s.class_text    AS worker_class,
  s.duration_text AS value_type,
  s.seasonal_text AS seasonal_adjustment,
  r.year          AS best_year,
  r.summed_value,
  r.periods_summed,
  r.basis
FROM ranked AS r
LEFT JOIN ${quest_catalog}.silver.dim_series AS s
  ON s.series_id = r.series_id
WHERE r.rank_in_series = 1;
