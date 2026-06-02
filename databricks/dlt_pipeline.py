# Databricks Delta Live Tables (DLT) pipeline.
# Declarative version of the same medallion logic, with data-quality
# expectations enforced at the silver layer. Attach this file to a DLT pipeline
# in the Databricks workspace (Workflows > Delta Live Tables).
import dlt
from pyspark.sql import functions as F
from pyspark.sql import Window

RAW_PATH = spark.conf.get("claims.raw_path", "/Volumes/main/claims/landing")


# ---------------------------------------------------------------- bronze
@dlt.table(comment="Raw claims as ingested, with lineage columns.")
def bronze_claims():
    return (
        spark.read.option("header", True).option("inferSchema", True)
        .csv(f"{RAW_PATH}/claims.csv")
        .withColumn("_ingested_at", F.current_timestamp())
    )


@dlt.table(comment="Raw patients as ingested.")
def bronze_patients():
    return (
        spark.read.option("header", True).option("inferSchema", True)
        .csv(f"{RAW_PATH}/patients.csv")
    )


@dlt.table(comment="Raw providers as ingested.")
def bronze_providers():
    return (
        spark.read.option("header", True).option("inferSchema", True)
        .csv(f"{RAW_PATH}/providers.csv")
    )


# ---------------------------------------------------------------- silver
@dlt.table(comment="Cleaned, deduped, enriched claims with readmission flag.")
@dlt.expect_or_drop("positive_charge", "total_charge > 0")
@dlt.expect_or_drop("valid_dates", "discharge_date >= admission_date")
@dlt.expect("known_patient", "patient_id IS NOT NULL")
def silver_claims():
    dedup = Window.partitionBy("claim_id").orderBy(F.col("_ingested_at").desc())
    readmit = Window.partitionBy("patient_id").orderBy("admission_date")
    providers = dlt.read("bronze_providers").select(
        "provider_id",
        F.col("specialty").alias("provider_specialty"),
        F.col("region").alias("provider_region"),
    )
    return (
        dlt.read("bronze_claims")
        .withColumn("_rn", F.row_number().over(dedup))
        .filter("_rn = 1").drop("_rn")
        .withColumn("admission_date", F.to_date("admission_date"))
        .withColumn("discharge_date", F.to_date("discharge_date"))
        .withColumn("length_of_stay", F.datediff("discharge_date", "admission_date"))
        .withColumn("prev_discharge", F.lag("discharge_date").over(readmit))
        .withColumn(
            "days_since_prev_discharge", F.datediff("admission_date", "prev_discharge")
        )
        .withColumn(
            "is_readmission_30d",
            F.when(F.col("days_since_prev_discharge").between(0, 30), 1).otherwise(0),
        )
        .join(providers, "provider_id", "left")
    )


@dlt.table(comment="Cleaned patients with age band.")
def silver_patients():
    return (
        dlt.read("bronze_patients")
        .withColumn("gender", F.upper(F.trim("gender")))
        .withColumn(
            "gender", F.when(F.col("gender").isin("M", "F"), F.col("gender")).otherwise("U")
        )
        .withColumn("age", (F.datediff(F.lit("2024-01-01").cast("date"), F.to_date("birth_date")) / 365).cast("int"))
        .withColumn(
            "age_band",
            F.when(F.col("age") < 35, "18-34")
            .when(F.col("age") < 50, "35-49")
            .when(F.col("age") < 65, "50-64")
            .otherwise("65+"),
        )
    )


# ---------------------------------------------------------------- gold
@dlt.table(comment="30-day readmission rate by diagnosis and age band.")
def gold_readmission_risk():
    c = dlt.read("silver_claims")
    p = dlt.read("silver_patients").select("patient_id", "age_band")
    return (
        c.join(p, "patient_id")
        .groupBy("diagnosis_code", "diagnosis_desc", "age_band")
        .agg(
            F.count("*").alias("encounters"),
            F.sum("is_readmission_30d").alias("readmissions_30d"),
            F.round(F.avg("is_readmission_30d"), 4).alias("readmission_rate"),
            F.round(F.avg("length_of_stay"), 2).alias("avg_length_of_stay"),
        )
        .filter("encounters >= 20")
    )
