"""Bronze layer: land raw files as-is, plus ingestion metadata.

Everything is kept as strings so that malformed values are never lost at
ingestion time; typing and validation happen in Silver.
"""

from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F


def ingest_csv(spark: SparkSession, source_path: str) -> DataFrame:
    df = (
        spark.read.option("header", True)
        .option("inferSchema", False)  # keep raw values untouched
        .csv(source_path)
    )
    return df.withColumn("_ingested_at", F.current_timestamp()).withColumn(
        "_source_file", F.col("_metadata.file_path")
    )
