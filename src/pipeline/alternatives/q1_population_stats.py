# Q1 ALTERNATIVE (PySpark). Primary: 03_gold_q1_population_stats.sql
#
# Lives in the `validation` schema, not `gold`, so analysts see one answer per question.
# parity_checks.py fails the pipeline if this ever disagrees with the SQL primary.

from pyspark import pipelines as dp
from pyspark.sql import functions as F

CATALOG = spark.conf.get("quest_catalog")
START_YEAR, END_YEAR = 2013, 2018


@dp.materialized_view(
    name=f"{CATALOG}.validation.q1_population_stats_pyspark",
    comment="PySpark alternative to gold.q1_population_stats (SQL primary). Must match exactly.",
)
def q1_population_stats_pyspark():
    return (
        spark.read.table(f"{CATALOG}.silver.population")
        .where(F.col("year").between(START_YEAR, END_YEAR))
        .agg(
            F.count(F.lit(1)).alias("years_in_window"),
            F.avg("population").cast("decimal(18,2)").alias("mean_population"),
            F.stddev_samp("population").cast("decimal(18,2)").alias("stddev_population_sample"),
            F.stddev_pop("population").cast("decimal(18,2)").alias("stddev_population_pop"),
        )
        .select(
            F.lit(START_YEAR).alias("window_start_year"),
            F.lit(END_YEAR).alias("window_end_year"),
            "years_in_window",
            "mean_population",
            "stddev_population_sample",
            "stddev_population_pop",
        )
    )
