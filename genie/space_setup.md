# Genie space: "US Productivity & Population"

For a non-technical stakeholder to ask questions in plain English over the Gold layer.

## Tables
- `rearc_quest.gold.q2_series_best_year`
- `rearc_quest.gold.q3_series_value_with_population`
- `rearc_quest.gold.q1_population_stats`

## General instructions (paste into the space)

- These tables describe US labor productivity and cost measures from the Bureau of
  Labor Statistics (BLS) Major Sector Productivity program, plus US population from
  the Census American Community Survey.
- Always show `series_label` (or `measure` and `sector`) alongside `series_id`; users
  don't know BLS codes.
- `value_type` matters: an "Index, base year = 100" is a level, while
  "% change ..." values are growth rates. Never add or compare an index to a % change.
- `best_year` is the year with the highest sum of quarterly values. `periods_summed`
  below 4 means a partial year. `basis = 'annual_value_only'` means the series only
  publishes annual averages.
- Population is available only for recent years; NULL population means "not available
  for that year", not zero.

## Sample questions
1. Which manufacturing series had their best year after 2010?
2. What was the best year for nonfarm business labor productivity?
3. Show unit labor cost growth in Q1 each year next to US population.
4. What was the average US population between 2013 and 2018, and how much did it vary?
5. Which series have only annual data?

## Before sharing
Add table and column comments (already on the tables via the pipeline), test each
sample question, and add a trusted SQL answer for any question Genie gets wrong.
