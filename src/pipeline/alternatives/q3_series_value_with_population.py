# Q3 ALTERNATIVE (PySpark). Primary: 05_gold_q3_series_value_with_population.sql
#
# Reads the same pipeline configuration (q3_series_id, q3_period) as the SQL primary.
# parity_checks.py fails the pipeline if this ever disagrees with the SQL primary.

from pyspark import pipelines as dp
from pyspark.sql import functions as F

CATALOG = spark.conf.get("quest_catalog")
SERIES_ID = spark.conf.get("q3_series_id", "PRS30006032")
PERIOD = spark.conf.get("q3_period", "Q01")


@dp.materialized_view(
    name=f"{CATALOG}.validation.q3_series_value_with_population_pyspark",
    comment="PySpark alternative to gold.q3_series_value_with_population (SQL primary). Must match exactly.",
)
def q3_series_value_with_population_pyspark():
    data = (spark.read.table(f"{CATALOG}.silver.bls_pr_data")
                 .where((F.col("series_id") == SERIES_ID) & (F.col("period") == PERIOD)))
    population = spark.read.table(f"{CATALOG}.silver.population").select("year", "population")
    labels = spark.read.table(f"{CATALOG}.silver.dim_series").select("series_id", "series_label")

    return (data.join(population, "year", "left")
                .join(labels, "series_id", "left")
                .select("series_id", "series_label", "year", "period", "value", "population"))
