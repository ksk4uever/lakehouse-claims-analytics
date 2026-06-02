"""Bronze layer: raw ingest with lineage metadata, no business logic.

Reads the raw CSV landing zone and persists it as Delta tables exactly as
received, plus ingestion audit columns. This mirrors the Databricks medallion
pattern where bronze is an immutable, append-only record of source data.
"""
from __future__ import annotations

from pyspark.sql import functions as F


def build_bronze(spark, raw_dir: str, bronze_db: str = "claims_bronze") -> None:
    spark.sql(f"CREATE DATABASE IF NOT EXISTS {bronze_db}")

    for name in ("patients", "providers", "claims"):
        df = (
            spark.read.option("header", True)
            .option("inferSchema", True)
            .csv(f"{raw_dir}/{name}.csv")
            .withColumn("_ingested_at", F.current_timestamp())
            .withColumn("_source_file", F.input_file_name())
        )
        (
            df.write.format("delta")
            .mode("overwrite")
            .option("overwriteSchema", "true")
            .saveAsTable(f"{bronze_db}.{name}")
        )
