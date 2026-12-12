# Silver: typed, trimmed, validated, de-duplicated - one current row per key.
#
# Design choices
# - Every BLS file is a FULL snapshot (pr.data.1.AllData holds all history). Silver
#   therefore reads only the LATEST landed version of each file. That single rule
#   handles all three kinds of source change correctly:
#     added rows   -> present in the new snapshot
#     revised rows -> new value in the new snapshot (BLS revises prior quarters)
#     deleted rows -> absent from the new snapshot
#   Bronze still holds every version for audit / time travel.
# - A file REMOVED at source is excluded here. Bronze is append-only, so it still has
#   the removed file's rows; the ingestion manifest is the record of which files the
#   source currently publishes, and Silver reads only files it marks 'active'.
# - We use pr.data.1.AllData only. pr.data.0.Current is a subset of it; unioning
#   both would double count. (Both are still landed in Bronze.)
# - Column layouts come from BLS's own documentation (pr.txt, sections 4-6). The
#   header row of each file is checked against that layout:
#     * expected columns missing/renamed/reordered -> FAIL the update (breaking drift)
#     * extra trailing columns                    -> tolerated (additive drift)
# - Codes stay STRING: measure_code "01" must not become 1.
# - No driver-side actions (collect/first/count) inside dataset definitions: the
#   functions are evaluated while the graph is planned, before upstream tables refresh.

from pyspark import pipelines as dp
from pyspark.sql import functions as F
from pyspark.sql.window import Window

CATALOG = spark.conf.get("quest_catalog")
BRONZE_BLS = f"{CATALOG}.bronze.bls_pr_raw"
BRONZE_POPULATION = f"{CATALOG}.bronze.population_raw"
MANIFEST = f"{CATALOG}.raw.ingestion_manifest"  # written by src/ingestion/ingest.py
BLS_SOURCE = "bls_pr"                           # ingest.py's source key for the BLS folder

DATA_FILE = "pr.data.1.AllData"

# Expected layouts, per https://download.bls.gov/pub/time.series/pr/pr.txt, corrected
# against the live files: pr.series carries a `series_title` column (after
# footnote_codes) that pr.txt does not document.
BLS_LAYOUTS = {
    DATA_FILE:     ["series_id", "year", "period", "value", "footnote_codes"],
    "pr.series":   ["series_id", "sector_code", "class_code", "measure_code", "duration_code",
                    "seasonal", "base_year", "footnote_codes", "series_title", "begin_year",
                    "begin_period", "end_year", "end_period"],
    "pr.sector":   ["sector_code", "sector_name", "display_level", "selectable", "sort_sequence"],
    "pr.class":    ["class_code", "class_text", "display_level", "selectable", "sort_sequence"],
    "pr.measure":  ["measure_code", "measure_text", "display_level", "selectable", "sort_sequence"],
    "pr.duration": ["duration_code", "duration_text", "display_level", "selectable", "sort_sequence"],
    "pr.seasonal": ["seasonal_code", "seasonal_text"],
}


# ----------------------------------------------------------------- helpers ---
def _latest_version(df):
    """Keep only rows from the most recently landed version of each file."""
    latest = df.groupBy("file_name").agg(F.max("source_version").alias("_latest_version"))
    return (df.join(latest, "file_name")
              .where(F.col("source_version") == F.col("_latest_version"))
              .drop("_latest_version"))


def _active_at_source(df):
    """Drop rows of files the ingestion manifest marks as removed at source."""
    active = (spark.read.table(MANIFEST)
                   .where((F.col("source") == BLS_SOURCE) & (F.col("status") == "active"))
                   .select("file_name"))
    return df.join(active, "file_name", "left_semi")


def _parse_bls_file(file_name, columns):
    """Split the latest version of a tab-delimited BLS file into named, trimmed columns.

    Only files still published at source are read (see _active_at_source); a removed
    file yields no rows.

    Adds `schema_ok`: TRUE when the file's own header row starts with the documented
    columns. Rows are matched to the header with a constant-key LEFT join so a file
    with no header row yields schema_ok = FALSE (fails loudly) rather than no rows.
    """
    raw = _active_at_source(spark.read.table(BRONZE_BLS).where(F.col("file_name") == file_name))
    lines = _latest_version(raw).withColumn(
        "fields", F.transform(F.split("line", "\t"), lambda c: F.trim(c))
    )

    # Header names are matched case-insensitively: BLS capitalises some of them
    # (pr.seasonal's header is "Seasonal_code"), and case is not a layout change.
    first_field = F.lower(F.expr("try_element_at(fields, 1)"))
    header = (lines.where(first_field == columns[0])
                   .select(F.transform("fields", lambda c: F.lower(c)).alias("header_cols"))
                   .limit(1)
                   .withColumn("_k", F.lit(1)))
    rows = lines.where(~(first_field == columns[0])).withColumn("_k", F.lit(1))

    expected = F.array(*[F.lit(c) for c in columns])
    schema_ok = F.coalesce(F.slice("header_cols", 1, len(columns)) == expected, F.lit(False))

    parsed = [
        F.expr(f"nullif(try_element_at(fields, {i + 1}), '')").alias(col)
        for i, col in enumerate(columns)
    ]
    return (rows.join(header, "_k", "left")
                .select(*parsed, schema_ok.alias("schema_ok"),
                        "source_version", "source_file"))


def _view_name(file_name):
    return f"{file_name.replace('.', '_').lower()}_staged"


# ------------------------------------------------------------ data (facts) ---
@dp.temporary_view(
    name=_view_name(DATA_FILE),
    comment=f"Latest landed {DATA_FILE}, parsed and typed; quality gates applied here.",
)
@dp.expect_or_fail("expected_schema", "schema_ok")
@dp.expect_or_drop("series_id_not_null", "series_id IS NOT NULL")
@dp.expect_or_drop("year_is_valid", "year IS NOT NULL AND year BETWEEN 1900 AND 2100")
@dp.expect_or_drop("period_is_q01_to_q05", "period IS NOT NULL AND period RLIKE '^Q0[1-5]$'")
@dp.expect_or_drop("value_is_numeric", "value IS NOT NULL")
def pr_data_staged():
    df = _parse_bls_file(DATA_FILE, BLS_LAYOUTS[DATA_FILE])
    return df.select(
        "series_id",
        F.expr("try_cast(year AS INT)").alias("year"),
        "period",
        F.expr("try_cast(value AS DOUBLE)").alias("value"),
        "footnote_codes",
        "schema_ok",
        "source_version",
        "source_file",
    )


@dp.materialized_view(
    name=f"{CATALOG}.silver.bls_pr_data",
    comment=("BLS PR observations: one row per (series_id, year, period). Q01-Q04 are "
             "quarters, Q05 is the ANNUAL AVERAGE (pr.txt) - exclude it when summing quarters."),
    table_properties={"quality": "silver"},
)
def bls_pr_data():
    # Defensive de-dup on the business key (deterministic tie-break).
    w = Window.partitionBy("series_id", "year", "period").orderBy(
        F.col("source_version").desc(), F.col("value").desc()
    )
    return (
        spark.read.table(_view_name(DATA_FILE))
        .withColumn("_rn", F.row_number().over(w))
        .where("_rn = 1")
        .select("series_id", "year", "period", "value", "footnote_codes",
                "source_version", "source_file")
    )


# ------------------------------------------------- series + mapping files ---
def _define_staged_view(file_name):
    columns = BLS_LAYOUTS[file_name]

    @dp.temporary_view(
        name=_view_name(file_name),
        comment=f"Latest landed {file_name}, parsed against the pr.txt layout.",
    )
    @dp.expect_or_fail("expected_schema", "schema_ok")
    @dp.expect_or_drop("key_not_null", f"{columns[0]} IS NOT NULL")
    def _staged():
        return _parse_bls_file(file_name, columns)


for _file in BLS_LAYOUTS:
    if _file != DATA_FILE:
        _define_staged_view(_file)


def _mapping(file_name, code_col, text_col):
    return (spark.read.table(_view_name(file_name))
                 .select(code_col, text_col)
                 .dropDuplicates([code_col]))


@dp.materialized_view(
    name=f"{CATALOG}.silver.dim_series",
    comment=("One row per BLS PR series with every code decoded via the BLS mapping files, "
             "plus a human-readable series_label."),
    table_properties={"quality": "silver"},
)
@dp.expect("measure_resolved", "measure_text IS NOT NULL")
@dp.expect("sector_resolved", "sector_name IS NOT NULL")
@dp.expect("duration_resolved", "duration_text IS NOT NULL")
def dim_series():
    series = spark.read.table(_view_name("pr.series")).select(
        "series_id", "sector_code", "class_code", "measure_code", "duration_code",
        F.col("seasonal").alias("seasonal_code"),
        "series_title", "base_year", "begin_year", "begin_period", "end_year", "end_period",
    )
    dim = (
        series
        .join(_mapping("pr.measure", "measure_code", "measure_text"), "measure_code", "left")
        .join(_mapping("pr.sector", "sector_code", "sector_name"), "sector_code", "left")
        .join(_mapping("pr.class", "class_code", "class_text"), "class_code", "left")
        .join(_mapping("pr.duration", "duration_code", "duration_text"), "duration_code", "left")
        .join(_mapping("pr.seasonal", "seasonal_code", "seasonal_text"), "seasonal_code", "left")
    )
    # e.g. "Labor productivity (output per hour) | Nonfarm business | All workers |
    #       % change same quarter a year ago | Seasonally adjusted"
    label = F.concat_ws(" | ", "measure_text", "sector_name", "class_text",
                        "duration_text", "seasonal_text")
    return (dim.withColumn("series_label", F.when(F.length(label) > 0, label))
               .dropDuplicates(["series_id"]))


# -------------------------------------------------------------- population ---
# Keys contain spaces, so parse with an explicit schema rather than inference.
# Values are read as STRING then try_cast, so an int-vs-string change in the API
# becomes a dropped-and-counted row instead of a pipeline crash.
POPULATION_SCHEMA = (
    "STRUCT<data: ARRAY<STRUCT<`Nation ID`: STRING, Nation: STRING, "
    "Year: STRING, Population: STRING>>>"
)


@dp.materialized_view(
    name=f"{CATALOG}.silver.population",
    comment="US population by year from the latest DataUSA snapshot (ACS 1-year estimates).",
    table_properties={"quality": "silver"},
)
@dp.expect_or_drop("year_not_null", "year IS NOT NULL")
@dp.expect_or_drop("population_positive", "population IS NOT NULL AND population > 0")
def population():
    raw = spark.read.table(BRONZE_POPULATION)
    latest = raw.agg(F.max("source_version").alias("_v"))
    snapshot = raw.join(latest, raw.source_version == latest._v).drop("_v")
    rows = (
        snapshot
        .select(F.explode(F.from_json("payload", POPULATION_SCHEMA)["data"]).alias("r"),
                "source_version")
        .select(
            F.col("r.`Nation ID`").alias("nation_id"),
            F.col("r.Nation").alias("nation"),
            F.expr("try_cast(r.Year AS INT)").alias("year"),
            F.expr("try_cast(try_cast(r.Population AS DOUBLE) AS BIGINT)").alias("population"),
            "source_version",
        )
    )
    w = Window.partitionBy("nation_id", "year").orderBy(F.col("population").desc())
    return rows.withColumn("_rn", F.row_number().over(w)).where("_rn = 1").drop("_rn")
