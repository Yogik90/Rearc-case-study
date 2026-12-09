# Bronze: raw, append-only, one row per landed line/payload + full lineage.
#
# Design choices
# - Auto Loader (cloudFiles) gives exactly-once file discovery via its checkpoint,
#   so a re-run never re-reads a file it has already ingested.
# - BLS files are read as TEXT, not CSV. The BLS headers are whitespace-padded
#   ("series_id        ", "       value"), which Delta rejects as column names and
#   which can silently push data into _rescued_data with a CSV reader. Parsing is
#   deferred to Silver, where the header is validated against pr.txt.
# - One glob covers every file in the BLS folder, so new files published by BLS are
#   picked up with no code change (no hardcoded filenames).
# - Each landed file version lives in its own folder (see ingestion/ingest.py), so a
#   changed file is simply a new file to Auto Loader. Bronze keeps every version.

from pyspark import pipelines as dp
from pyspark.sql import functions as F

CATALOG = spark.conf.get("quest_catalog")
LANDING = spark.conf.get("quest_landing_root")  # /Volumes/<catalog>/raw/landing

# <landing>/bls/pr/<file_name>/<version>/<file_name>
BLS_PATH_RE = r"/bls/pr/([^/]+)/(\d{8}T\d{6}Z)/[^/]+$"
# <landing>/population/<version>/population.json
POP_PATH_RE = r"/population/(\d{8}T\d{6}Z)/[^/]+$"


def _extract(path_col, pattern, group):
    value = F.regexp_extract(path_col, pattern, group)
    return F.when(value != "", value)  # regexp_extract returns '' on no match -> NULL


@dp.table(
    name=f"{CATALOG}.bronze.bls_pr_raw",
    comment="Raw lines of every file in the BLS PR folder, every landed version, unparsed.",
    table_properties={"quality": "bronze"},
)
@dp.expect_or_fail("path_is_versioned", "file_name IS NOT NULL AND source_version IS NOT NULL")
def bls_pr_raw():
    return (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "text")
        .load(f"{LANDING}/bls/pr/*/*/*")
        .where(F.length(F.trim("value")) > 0)  # blank lines carry no data
        .select(
            F.col("value").alias("line"),
            _extract(F.col("_metadata.file_path"), BLS_PATH_RE, 1).alias("file_name"),
            _extract(F.col("_metadata.file_path"), BLS_PATH_RE, 2).alias("source_version"),
            F.col("_metadata.file_path").alias("source_file"),
            F.col("_metadata.file_modification_time").alias("source_file_modified_at"),
            F.current_timestamp().alias("ingested_at"),
        )
    )


@dp.table(
    name=f"{CATALOG}.bronze.population_raw",
    comment="Raw DataUSA population API responses, one row per landed JSON snapshot.",
    table_properties={"quality": "bronze"},
)
@dp.expect_or_fail("path_is_versioned", "source_version IS NOT NULL")
@dp.expect_or_fail("payload_has_data_array", "get_json_object(payload, '$.data[0]') IS NOT NULL")
def population_raw():
    return (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "text")
        .option("wholetext", "true")  # one row per file; JSON keys contain spaces ("Nation ID")
        .load(f"{LANDING}/population/*/*.json")
        .select(
            F.col("value").alias("payload"),
            _extract(F.col("_metadata.file_path"), POP_PATH_RE, 1).alias("source_version"),
            F.col("_metadata.file_path").alias("source_file"),
            F.col("_metadata.file_modification_time").alias("source_file_modified_at"),
            F.current_timestamp().alias("ingested_at"),
        )
    )
