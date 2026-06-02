"""Gold layer: curated marts for BI / Databricks SQL dashboards.

Executes the shared, dialect-neutral SQL files in ../sql against the silver
tables (exposed as the temp views `silver_claims` / `silver_patients` that the
SQL expects) and materializes each result as a Delta gold table.
"""
from __future__ import annotations

import os

GOLD_MARTS = {
    "readmission_risk": "gold_readmission_risk.sql",
    "claims_cost_summary": "gold_claims_cost_summary.sql",
    "provider_performance": "gold_provider_performance.sql",
}


def _sql_dir() -> str:
    return os.path.join(os.path.dirname(os.path.dirname(os.path.dirname(__file__))), "sql")


def load_sql(name: str) -> str:
    with open(os.path.join(_sql_dir(), GOLD_MARTS[name])) as f:
        return f.read()


def build_gold(
    spark, silver_db: str = "claims_silver", gold_db: str = "claims_gold"
) -> None:
    spark.sql(f"CREATE DATABASE IF NOT EXISTS {gold_db}")
    spark.table(f"{silver_db}.claims").createOrReplaceTempView("silver_claims")
    spark.table(f"{silver_db}.patients").createOrReplaceTempView("silver_patients")

    for name in GOLD_MARTS:
        result = spark.sql(load_sql(name))
        (
            result.write.format("delta")
            .mode("overwrite")
            .option("overwriteSchema", "true")
            .saveAsTable(f"{gold_db}.{name}")
        )
