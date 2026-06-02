"""Silver layer: cleaned, conformed, deduplicated, enriched.

Business rules applied here (kept in the transform layer so the gold SQL marts
stay pure aggregation and remain portable across Spark SQL and DuckDB):

  * patients   - normalize gender, derive age band, drop unusable rows
  * claims     - dedupe on claim_id, drop non-positive charges, cast types,
                 derive length_of_stay and a 30-day readmission flag via a
                 per-patient window over admission date
  * enrich     - join provider specialty/region onto claims
"""
from __future__ import annotations

from pyspark.sql import Window
from pyspark.sql import functions as F


def build_silver(
    spark, bronze_db: str = "claims_bronze", silver_db: str = "claims_silver"
) -> None:
    spark.sql(f"CREATE DATABASE IF NOT EXISTS {silver_db}")

    # ---- patients --------------------------------------------------------
    patients = spark.table(f"{bronze_db}.patients")
    patients_clean = (
        patients.withColumn("gender", F.upper(F.trim(F.col("gender"))))
        .withColumn(
            "gender",
            F.when(F.col("gender").isin("M", "F"), F.col("gender")).otherwise(F.lit("U")),
        )
        .withColumn("birth_date", F.to_date("birth_date"))
        .withColumn(
            "age",
            (F.datediff(F.lit("2024-01-01").cast("date"), F.col("birth_date")) / 365).cast("int"),
        )
        .withColumn(
            "age_band",
            F.when(F.col("age") < 35, "18-34")
            .when(F.col("age") < 50, "35-49")
            .when(F.col("age") < 65, "50-64")
            .otherwise("65+"),
        )
        .filter(F.col("patient_id").isNotNull())
        .select(
            "patient_id", "gender", "birth_date", "age", "age_band", "region", "insurance_type"
        )
    )
    _write(patients_clean, f"{silver_db}.patients")

    # ---- claims ----------------------------------------------------------
    claims = spark.table(f"{bronze_db}.claims")
    dedup = Window.partitionBy("claim_id").orderBy(F.col("_ingested_at").desc())
    readmit_win = Window.partitionBy("patient_id").orderBy("admission_date")

    claims_clean = (
        claims.withColumn("_rn", F.row_number().over(dedup))
        .filter(F.col("_rn") == 1)
        .drop("_rn")
        .withColumn("admission_date", F.to_date("admission_date"))
        .withColumn("discharge_date", F.to_date("discharge_date"))
        .withColumn("total_charge", F.col("total_charge").cast("double"))
        .withColumn("allowed_amount", F.col("allowed_amount").cast("double"))
        .withColumn("paid_amount", F.col("paid_amount").cast("double"))
        .filter(F.col("total_charge") > 0)
        .filter(F.col("discharge_date") >= F.col("admission_date"))
        .withColumn(
            "length_of_stay", F.datediff(F.col("discharge_date"), F.col("admission_date"))
        )
        .withColumn("prev_discharge", F.lag("discharge_date").over(readmit_win))
        .withColumn(
            "days_since_prev_discharge",
            F.datediff(F.col("admission_date"), F.col("prev_discharge")),
        )
        .withColumn(
            "is_readmission_30d",
            F.when(
                (F.col("days_since_prev_discharge") >= 0)
                & (F.col("days_since_prev_discharge") <= 30),
                F.lit(1),
            ).otherwise(F.lit(0)),
        )
    )

    providers = spark.table(f"{bronze_db}.providers").select(
        "provider_id",
        F.col("specialty").alias("provider_specialty"),
        F.col("region").alias("provider_region"),
    )

    claims_enriched = claims_clean.join(providers, "provider_id", "left").select(
        "claim_id",
        "patient_id",
        "provider_id",
        "provider_specialty",
        "provider_region",
        "admission_date",
        "discharge_date",
        "diagnosis_code",
        "diagnosis_desc",
        "length_of_stay",
        "total_charge",
        "allowed_amount",
        "paid_amount",
        "claim_status",
        "days_since_prev_discharge",
        "is_readmission_30d",
    )
    _write(claims_enriched, f"{silver_db}.claims")


def _write(df, table: str) -> None:
    (
        df.write.format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .saveAsTable(table)
    )
