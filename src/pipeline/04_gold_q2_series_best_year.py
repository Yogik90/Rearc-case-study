# Q2 (PRIMARY = PySpark): for every series_id, the year with the largest summed value
# across its quarters, with a human-readable label.
#
# Why PySpark is primary here: the logic composes in steps (quarterly sums, an
# annual-only fallback, a ranking window, a dimension join), and naming each step as
# a DataFrame keeps it readable and unit-testable. SQL alternative (with QUALIFY):
# alternatives/q2_series_best_year.sql
#
# Data rules (from pr.txt, not assumptions):
# - Q01-Q04 are quarters; Q05 is the ANNUAL AVERAGE. Summing Q05 with quarters would
#   inflate every year, so "sum across quarters" uses Q01-Q04 only.
# - pr.txt notes some manufacturing series publish ONLY annual averages. Filtering to
#   quarters would silently drop them, but the question asks for EVERY series_id. For
#   series with no quarterly data at all we fall back to the Q05 value and flag it in
#   `basis` = 'annual_value_only'.
# - Sums are rounded to 3 dp (BLS stores at most 3 dp) so float noise can't decide ties.
# - Tie-break: equal sums -> the most recent year.
# - `periods_summed` exposes partial years (e.g. the current year with 2 quarters),
#   which can never be a fair "best year" comparison; consumers can filter on it.

from pyspark import pipelines as dp
from pyspark.sql import functions as F
from pyspark.sql.window import Window

CATALOG = spark.conf.get("quest_catalog")
SILVER_DATA = f"{CATALOG}.silver.bls_pr_data"
SILVER_DIM = f"{CATALOG}.silver.dim_series"

QUARTERS = "^Q0[1-4]$"
ANNUAL_AVERAGE = "Q05"


def _yearly_totals(df, basis):
    return (df.groupBy("series_id", "year")
              .agg(F.round(F.sum("value"), 3).alias("summed_value"),
                   F.count(F.lit(1)).alias("periods_summed"))
              .withColumn("basis", F.lit(basis)))


@dp.materialized_view(
    name=f"{CATALOG}.gold.q2_series_best_year",
    comment=("Q2: for every BLS PR series, the year with the largest sum of quarterly values "
             "(Q01-Q04), with a plain-English label of what the series measures."),
    table_properties={"quality": "gold"},
)
@dp.expect_or_fail("best_year_present", "best_year IS NOT NULL AND summed_value IS NOT NULL")
@dp.expect("series_label_present", "series_label IS NOT NULL")
def q2_series_best_year():
    data = spark.read.table(SILVER_DATA)

    quarterly = _yearly_totals(data.where(F.col("period").rlike(QUARTERS)), "sum_of_quarters")

    annual_only = _yearly_totals(
        data.where(F.col("period") == ANNUAL_AVERAGE)
            .join(quarterly.select("series_id").distinct(), "series_id", "left_anti"),
        "annual_value_only",
    )

    ranked = Window.partitionBy("series_id").orderBy(
        F.col("summed_value").desc(), F.col("year").desc()
    )
    best = (quarterly.unionByName(annual_only)
                     .withColumn("_rank", F.row_number().over(ranked))
                     .where("_rank = 1")
                     .drop("_rank"))

    dim = spark.read.table(SILVER_DIM)
    return best.join(dim, "series_id", "left").select(
        "series_id",
        "series_label",
        F.col("measure_text").alias("measure"),
        F.col("sector_name").alias("sector"),
        F.col("class_text").alias("worker_class"),
        F.col("duration_text").alias("value_type"),
        F.col("seasonal_text").alias("seasonal_adjustment"),
        F.col("year").alias("best_year"),
        "summed_value",
        "periods_summed",
        "basis",
    )
