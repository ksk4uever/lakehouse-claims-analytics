"""End-to-end Spark + Delta medallion driver.

Run on Databricks (as a job/notebook) or locally with Java + delta-spark:
    python -m claims_lakehouse.run_pipeline --raw ./data/raw
"""
from __future__ import annotations

import argparse

from claims_lakehouse.bronze import build_bronze
from claims_lakehouse.gold import build_gold
from claims_lakehouse.silver import build_silver
from claims_lakehouse.spark_session import get_spark


def main() -> None:
    ap = argparse.ArgumentParser(description="Run bronze->silver->gold on Spark + Delta")
    ap.add_argument("--raw", default="./data/raw", help="raw landing directory")
    args = ap.parse_args()

    spark = get_spark()
    print("Building bronze ...")
    build_bronze(spark, args.raw)
    print("Building silver ...")
    build_silver(spark)
    print("Building gold ...")
    build_gold(spark)

    for mart in ("readmission_risk", "claims_cost_summary", "provider_performance"):
        print(f"\n=== claims_gold.{mart} ===")
        spark.table(f"claims_gold.{mart}").show(10, truncate=False)


if __name__ == "__main__":
    main()
