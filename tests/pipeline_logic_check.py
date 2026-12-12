"""Local logic check for the pipeline (no Databricks needed).

Runs the real Silver / Gold / validation source files on synthetic, BLS-shaped data
using local Spark and a small stub of pyspark.pipelines that applies expectations
(warn / drop / fail) the same way a pipeline update does.

Scenarios covered:
  - two landed versions of pr.data.1.AllData: a revised value and a deleted row
  - pr.data.0.Current present in Bronze but ignored (would double count)
  - Q05 annual average excluded from quarterly sums
  - annual-only series still get a best year (basis = annual_value_only)
  - tie on summed value -> most recent year
  - whitespace-padded headers/values, null key and non-numeric value rows dropped
  - a file removed at source (manifest status 'removed') is excluded from Silver
    even though Bronze still holds its rows
  - SQL vs PySpark parity for all three questions
  - negative test: renamed header column must FAIL the update

Usage:  pip install pyspark==4.0.1 && python tests/pipeline_logic_check.py
"""
import json, re, sys, tempfile, types
from pathlib import Path
from pyspark.sql import SparkSession, functions as F

REPO = Path(sys.argv[1]) if len(sys.argv) > 1 else Path(__file__).resolve().parents[1]
WAREHOUSE = tempfile.mkdtemp(prefix="quest-warehouse-")
CAT = "spark_catalog"

# ------------------------------------------------------------- dp stub -------
registry = []
dp = types.ModuleType("pyspark.pipelines")


def _exp(kind):
    def deco_factory(name, expr):
        def deco(fn):
            fn.__dict__.setdefault("_exps", []).insert(0, (kind, name, expr))
            return fn
        return deco
    return deco_factory


dp.expect, dp.expect_or_drop, dp.expect_or_fail = _exp("warn"), _exp("drop"), _exp("fail")


def _ds(kind):
    def factory(name=None, **_):
        def deco(fn):
            registry.append((kind, name or fn.__name__, fn, fn.__dict__.get("_exps", [])))
            return fn
        return deco
    return factory


dp.table, dp.materialized_view, dp.temporary_view = _ds("table"), _ds("mv"), _ds("view")
import pyspark
sys.modules["pyspark.pipelines"] = dp
pyspark.pipelines = dp

spark = (SparkSession.builder.master("local[2]").appName("check")
         .config("spark.sql.shuffle.partitions", "2").config("spark.sql.warehouse.dir", WAREHOUSE).config("spark.ui.enabled", "false")
         .getOrCreate())
spark.sparkContext.setLogLevel("ERROR")
for k, v in {"quest_catalog": CAT, "quest_landing_root": "/Volumes/x/raw/landing",
             "q3_series_id": "PRS30006032", "q3_period": "Q01"}.items():
    spark.conf.set(k, v)
for s in ("raw", "bronze", "silver", "gold", "validation"):
    spark.sql(f"CREATE DATABASE IF NOT EXISTS {s}")

metrics = {}


def apply_and_store(kind, name, df, exps):
    for ekind, ename, expr in exps:
        bad = df.where(f"NOT coalesce(({expr}), false)").count()
        metrics[f"{name}:{ename}"] = (ekind, bad)
        if ekind == "fail" and bad:
            raise AssertionError(f"EXPECTATION FAILED {name}.{ename}: {bad} rows")
        if ekind == "drop":
            df = df.where(f"coalesce(({expr}), false)")
    if kind == "view":
        df.createOrReplaceTempView(name)
    else:
        df.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(name)


def run_py(path):
    start = len(registry)
    exec(compile(path.read_text(), str(path), "exec"), {"spark": spark, "__name__": "pl"})
    for kind, name, fn, exps in registry[start:]:
        apply_and_store(kind, name, fn(), exps)


def run_sql(path):
    text = path.read_text()
    for k in ("quest_catalog", "q3_series_id", "q3_period"):
        text = text.replace("${%s}" % k, spark.conf.get(k))
    text = "\n".join(l for l in text.splitlines() if not l.strip().startswith("--"))
    name = re.search(r"MATERIALIZED VIEW\s+(\S+)", text).group(1)
    exps = [("warn", n, e) for n, e in re.findall(r"CONSTRAINT\s+(\w+)\s+EXPECT\s+\((.*)\)\s*$", text, re.M)]
    query = re.split(r"^AS\s*$", text, maxsplit=1, flags=re.M)[1].strip().rstrip(";")
    apply_and_store("mv", name, spark.sql(query), exps)


# ------------------------------------------------------ synthetic bronze -----
T = "\t"
DATA_HDR = f"series_id        {T}year{T}period{T}       value{T}footnote_codes"


def row(sid, y, p, v, fn=""):
    return f"{sid:<17}{T}{y}{T}{p}{T}{v:>12}{T}{fn}"


v1 = [DATA_HDR,
      row("PRS30006011", 1995, "Q01", 1), row("PRS30006011", 1995, "Q02", 2),
      row("PRS30006011", 1995, "Q05", 99),                       # annual avg: must NOT be summed
      row("PRS30006011", 1996, "Q01", 3), row("PRS30006011", 1996, "Q02", 4),
      row("PRS30006012", 2000, "Q01", 2), row("PRS30006012", 2000, "Q02", 2),
      row("PRS30006012", 2001, "Q01", 1), row("PRS30006012", 2001, "Q02", 3),   # tie -> 2001
      row("PRS88888888", 2000, "Q05", 5.0), row("PRS88888888", 2001, "Q05", 6.0),  # annual-only
      row("PRS30006032", 2012, "Q01", 0.5)]
v1 += [row("PRS30006032", y, "Q01", round(1 + (y - 2013) * 0.1, 1)) for y in range(2013, 2020)]
v2 = [l for l in v1 if l != row("PRS30006032", 2012, "Q01", 0.5)]   # row deleted at source
v2 = [l.replace(row("PRS30006011", 1996, "Q02", 4), row("PRS30006011", 1996, "Q02", 10)) for l in v2]  # revision
v2 += [row("PRS30006011", 1997, "Q01", "-"),                    # non-numeric -> dropped
       row("", 1997, "Q01", 1)]                                   # null key -> dropped

files = {
    ("pr.data.1.AllData", "20261001T000000Z"): v1,
    ("pr.data.1.AllData", "20261022T000000Z"): v2,
    ("pr.data.0.Current", "20261022T000000Z"): [DATA_HDR, row("PRS30006011", 1996, "Q02", 1000)],
    ("pr.series", "20261001T000000Z"): [
        T.join(["series_id", "sector_code", "class_code", "measure_code", "duration_code", "seasonal",
                "base_year", "footnote_codes", "series_title", "begin_year", "begin_period",
                "end_year", "end_period"]) + T]
        + [T.join([f"{s:<17}", sec, "6", m, d, "S", "-", "", f"Title {s}", "1995", "Q01", "2019", "Q01"])
           for s, sec, m, d in [("PRS30006011", "3000", "01", "1"), ("PRS30006012", "3000", "01", "2"),
                                ("PRS88888888", "3100", "09", "3"), ("PRS30006032", "3000", "03", "2")]],
    ("pr.sector", "20261001T000000Z"): ["sector_code\tsector_name\tdisplay_level\tselectable\tsort_sequence",
                                        "3000\tManufacturing\t0\tT\t1", "3100\tDurable manufacturing\t1\tT\t2"],
    ("pr.class", "20261001T000000Z"): ["class_code\tclass_text\tdisplay_level\tselectable\tsort_sequence",
                                       "6\tAll workers\t0\tT\t1"],
    ("pr.measure", "20261001T000000Z"): ["measure_code\tmeasure_text\tdisplay_level\tselectable\tsort_sequence",
                                         "01\tLabor productivity (output per hour)\t0\tT\t1",
                                         "03\tUnit labor costs\t0\tT\t2", "09\tLabor share\t0\tT\t3"],
    ("pr.duration", "20261001T000000Z"): ["duration_code\tduration_text\tdisplay_level\tselectable\tsort_sequence",
                                          "1\tIndex, base year = 100\t0\tT\t1",
                                          "2\t% change from previous quarter at annual rate\t0\tT\t2",
                                          "3\t% change same quarter a year ago\t0\tT\t3"],
    ("pr.seasonal", "20261001T000000Z"): ["Seasonal_code\tSeasonal_text", "S\tSeasonally adjusted",
                                          "U\tNot seasonally adjusted"],
}
bronze_rows = [(line, f, v, f"/Volumes/x/raw/landing/bls/pr/{f}/{v}/{f}")
               for (f, v), lines in files.items() for line in lines]
(spark.createDataFrame(bronze_rows, "line STRING, file_name STRING, source_version STRING, source_file STRING")
     .write.mode("overwrite").saveAsTable(f"{CAT}.bronze.bls_pr_raw"))

# Ingestion manifest: pr.class has since been removed at source (ingest.py archived it
# and set status 'removed'), but its rows are still in append-only Bronze.
REMOVED_FILE = "pr.class"
latest = {}
for f, v in files:
    latest[f] = max(v, latest.get(f, v))
(spark.createDataFrame([("bls_pr", f, v, "removed" if f == REMOVED_FILE else "active")
                        for f, v in latest.items()],
                       "source STRING, file_name STRING, version STRING, status STRING")
     .write.mode("overwrite").saveAsTable(f"{CAT}.raw.ingestion_manifest"))

POP = {2013: 316128839, 2014: 318857056, 2015: 321418821, 2016: 323127515,
       2017: 325719178, 2018: 327167439, 2019: 328239523}
old = {"data": [{"Nation ID": "01000US", "Nation": "United States", "Year": y, "Population": 1} for y in POP]}
new = {"annotations": {"x": 1}, "data": [{"Nation ID": "01000US", "Nation": "United States",
                                          "Year": y, "Population": p} for y, p in POP.items()]}
(spark.createDataFrame([(json.dumps(old), "20261001T000000Z"), (json.dumps(new), "20261022T000000Z")],
                       "payload STRING, source_version STRING")
     .write.mode("overwrite").saveAsTable(f"{CAT}.bronze.population_raw"))

# ---------------------------------------------------------------- run --------
P = REPO / "src" / "pipeline"
run_py(P / "02_silver.py")
run_sql(P / "03_gold_q1_population_stats.sql")
run_py(P / "04_gold_q2_series_best_year.py")
run_sql(P / "05_gold_q3_series_value_with_population.sql")
run_py(P / "alternatives" / "q1_population_stats.py")
run_sql(P / "alternatives" / "q2_series_best_year.sql")
run_py(P / "alternatives" / "q3_series_value_with_population.py")
run_py(P / "alternatives" / "parity_checks.py")

for t in ("silver.dim_series", "gold.q1_population_stats", "gold.q2_series_best_year",
          "gold.q3_series_value_with_population", "validation.parity_checks"):
    print(f"\n== {t}")
    spark.table(f"{CAT}.{t}").orderBy(spark.table(f"{CAT}.{t}").columns[0]).show(truncate=60)
print("expectation metrics (kind, violating rows):")
for k, v in sorted(metrics.items()):
    if v[1]:
        print(" ", k, v)

# ----------------------------------------------------------- assertions ------
q2 = {r.series_id: r for r in spark.table(f"{CAT}.gold.q2_series_best_year").collect()}
assert (q2["PRS30006011"].best_year, q2["PRS30006011"].summed_value) == (1996, 13.0), q2["PRS30006011"]
assert (q2["PRS30006012"].best_year, q2["PRS30006012"].summed_value) == (2001, 4.0)
assert (q2["PRS88888888"].best_year, q2["PRS88888888"].basis) == (2001, "annual_value_only")
assert q2["PRS30006011"].series_label.startswith("Labor productivity (output per hour) | Manufacturing")
assert len(q2) == 4
# Removed at source -> no class decoding, although Bronze still has pr.class rows
assert all(r.worker_class is None and "All workers" not in r.series_label for r in q2.values())
q1 = spark.table(f"{CAT}.gold.q1_population_stats").first()
import statistics as st
vals = [POP[y] for y in range(2013, 2019)]
assert q1.years_in_window == 6 and float(q1.mean_population) == round(st.mean(vals), 2)
assert abs(float(q1.stddev_population_sample) - st.stdev(vals)) < 0.01
q3 = spark.table(f"{CAT}.gold.q3_series_value_with_population").orderBy("year").collect()
assert [r.year for r in q3] == list(range(2013, 2020)), "2012 row was deleted at source"
assert q3[0].population == POP[2013]
assert all(r.mismatched_rows == 0 for r in spark.table(f"{CAT}.validation.parity_checks").collect())
s = {r.series_id for r in spark.table(f"{CAT}.silver.bls_pr_data").collect()}
assert s == {"PRS30006011", "PRS30006012", "PRS88888888", "PRS30006032"}, s
print("\nALL ASSERTIONS PASSED")

# Negative test: a renamed column in the data header must FAIL the update
bad = [(l.replace("period", "periodo") if l.startswith("series_id") else l, "pr.data.1.AllData",
        "20261023T000000Z", "x") for l in v2]
spark.createDataFrame(bad, "line STRING, file_name STRING, source_version STRING, source_file STRING") \
     .write.mode("append").saveAsTable(f"{CAT}.bronze.bls_pr_raw")
registry.clear()
try:
    run_py(P / "02_silver.py")
    print("NEGATIVE TEST FAILED: schema drift was not caught")
except AssertionError as e:
    print("Schema drift correctly failed the update ->", e)
