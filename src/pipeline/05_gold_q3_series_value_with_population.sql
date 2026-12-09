-- Q3 (PRIMARY = Spark SQL): value of series PRS30006032, period Q01, for each year,
-- joined with that year's US population where available.
--
-- Why SQL is primary here: a filter plus two lookups reads most naturally as a SQL join.
-- PySpark alternative: alternatives/q3_series_value_with_population.py
--
-- - LEFT JOIN on population: the BLS series starts decades before the ACS population
--   data, and "where available" means keep those years with population = NULL.
-- - The series and period come from pipeline configuration (q3_series_id, q3_period)
--   so the same table definition can be repointed without a code change.

CREATE OR REFRESH MATERIALIZED VIEW ${quest_catalog}.gold.q3_series_value_with_population
COMMENT 'Q3: yearly value of the configured BLS series/period (default PRS30006032, Q01) with that year''s US population where available.'
TBLPROPERTIES ('quality' = 'gold')
AS
SELECT
  d.series_id,
  s.series_label,
  d.year,
  d.period,
  d.value,
  p.population
FROM ${quest_catalog}.silver.bls_pr_data AS d
LEFT JOIN ${quest_catalog}.silver.population AS p
  ON p.year = d.year
LEFT JOIN ${quest_catalog}.silver.dim_series AS s
  ON s.series_id = d.series_id
WHERE d.series_id = '${q3_series_id}'
  AND d.period = '${q3_period}';
