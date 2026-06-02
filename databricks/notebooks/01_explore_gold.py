# Databricks notebook source
# MAGIC %md
# MAGIC # Claims Gold — Exploration & KPIs
# MAGIC Quick look at the curated gold marts produced by the medallion pipeline.
# MAGIC Intended to back a Databricks SQL dashboard for the customer's analytics team.

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT diagnosis_desc, age_band, encounters, readmission_rate
# MAGIC FROM claims_gold.readmission_risk
# MAGIC ORDER BY readmission_rate DESC
# MAGIC LIMIT 15

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Where is the payer leakage? paid-to-allowed ratio + denial rate by segment
# MAGIC SELECT insurance_type, region, claims, paid_to_allowed_ratio, denial_rate
# MAGIC FROM claims_gold.claims_cost_summary
# MAGIC ORDER BY denial_rate DESC

# COMMAND ----------

# MAGIC %md
# MAGIC ## Cohort drill-down
# MAGIC Highest-cost diagnoses among the 65+ population — a typical starting point
# MAGIC for a value-based-care readmission-reduction program.

# COMMAND ----------

df = spark.sql(
    """
    SELECT diagnosis_desc, encounters, readmission_rate, avg_total_charge
    FROM claims_gold.readmission_risk
    WHERE age_band = '65+'
    ORDER BY avg_total_charge DESC
    """
)
display(df)
