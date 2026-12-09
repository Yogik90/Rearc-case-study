# Parity and coverage checks, run inside the pipeline on every update.
#
# - SQL vs PySpark parity: for each question, the primary and the alternative must
#   return exactly the same rows (multiset comparison via EXCEPT ALL in both
#   directions, values compared as strings so type differences can't hide a mismatch).
# - Coverage: every series_id in Silver must have a best year in Gold Q2.
#
# Any non-zero mismatch FAILS the update, so the "documented alternative" can never
# silently rot.

from functools import reduce

from pyspark import pipelines as dp
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

CATALOG = spark.conf.get("quest_catalog")

PARITY = [
    ("q1_population_stats",
     f"{CATALOG}.gold.q1_population_stats",
     f"{CATALOG}.validation.q1_population_stats_pyspark"),
    ("q2_series_best_year",
     f"{CATALOG}.gold.q2_series_best_year",
     f"{CATALOG}.validation.q2_series_best_year_sql"),
    ("q3_series_value_with_population",
     f"{CATALOG}.gold.q3_series_value_with_population",
     f"{CATALOG}.validation.q3_series_value_with_population_pyspark"),
]


def _as_strings(df, columns):
    return df.select([F.col(c).cast("string").alias(c) for c in columns])


def _result(check_name, check_type, diff):
    return diff.agg(F.count(F.lit(1)).alias("mismatched_rows")).select(
        F.lit(check_name).alias("check_name"),
        F.lit(check_type).alias("check_type"),
        "mismatched_rows",
    )


def _parity(check_name, primary, alternative):
    a = spark.read.table(primary)
    b = spark.read.table(alternative)
    columns = sorted(a.columns)  # selecting these from b fails loudly if b's columns differ
    a, b = _as_strings(a, columns), _as_strings(b, columns)
    return _result(check_name, "sql_vs_pyspark_parity", a.exceptAll(b).unionByName(b.exceptAll(a)))


def _q2_coverage():
    silver = spark.read.table(f"{CATALOG}.silver.bls_pr_data").select("series_id").distinct()
    gold = spark.read.table(f"{CATALOG}.gold.q2_series_best_year").select("series_id")
    return _result("q2_every_series_has_best_year", "coverage", silver.subtract(gold))


@dp.materialized_view(
    name=f"{CATALOG}.validation.parity_checks",
    comment="One row per check; mismatched_rows must be 0 or the pipeline update fails.",
)
@dp.expect_or_fail("all_checks_pass", "mismatched_rows = 0")
def parity_checks():
    checks = [_parity(*p) for p in PARITY] + [_q2_coverage()]
    return reduce(DataFrame.unionByName, checks)
