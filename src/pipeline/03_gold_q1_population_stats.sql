-- Q1 (PRIMARY = Spark SQL): mean and standard deviation of annual US population, 2013-2018 inclusive.
--
-- Why SQL is primary here: a single-pass aggregate over a filtered range is clearest
-- as declarative SQL. PySpark alternative: alternatives/q1_population_stats.py
--
-- Standard deviation: the six years are treated as a SAMPLE of US population over time,
-- so the headline figure is STDDEV_SAMP (Spark's STDDEV default). STDDEV_POP is shown too
-- so the reader can pick; the difference is the n vs n-1 denominator.
-- The constraint flags (warn) the update if any year in the window is missing,
-- since a mean over 5 years would otherwise look plausible but be wrong.
-- DECIMAL(18,2) keeps the output readable (no 3.22E8 scientific notation).

CREATE OR REFRESH MATERIALIZED VIEW ${quest_catalog}.gold.q1_population_stats (
  CONSTRAINT full_window_present EXPECT (years_in_window = 6)
)
COMMENT 'Q1: mean and standard deviation of annual US population across 2013-2018 inclusive (ACS 1-year estimates).'
TBLPROPERTIES ('quality' = 'gold')
AS
SELECT
  2013                                  AS window_start_year,
  2018                                  AS window_end_year,
  COUNT(*)                              AS years_in_window,
  CAST(AVG(population) AS DECIMAL(18, 2))          AS mean_population,
  CAST(STDDEV_SAMP(population) AS DECIMAL(18, 2))  AS stddev_population_sample,
  CAST(STDDEV_POP(population) AS DECIMAL(18, 2))   AS stddev_population_pop
FROM ${quest_catalog}.silver.population
WHERE year BETWEEN 2013 AND 2018;
