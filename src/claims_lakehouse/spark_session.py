"""Spark session helper.

On Databricks a `SparkSession` is already provided, so the pipeline modules just
reference the global `spark`. For local runs (e.g. CI on a laptop with Java
installed) this builds a Delta-enabled session via the `delta-spark` package.
"""
from __future__ import annotations


def get_spark(app_name: str = "claims-lakehouse"):
    from pyspark.sql import SparkSession

    try:
        # delta-spark provides this helper to wire in the Delta catalog + extension.
        from delta import configure_spark_with_delta_pip

        builder = (
            SparkSession.builder.appName(app_name)
            .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
            .config(
                "spark.sql.catalog.spark_catalog",
                "org.apache.spark.sql.delta.catalog.DeltaCatalog",
            )
            .config("spark.sql.shuffle.partitions", "8")
        )
        return configure_spark_with_delta_pip(builder).getOrCreate()
    except ImportError:
        # Fall back to a plain session (e.g. when running on Databricks where the
        # Delta catalog is already configured by the runtime).
        return SparkSession.builder.appName(app_name).getOrCreate()
