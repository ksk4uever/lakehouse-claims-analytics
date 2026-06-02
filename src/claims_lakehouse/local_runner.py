"""Local medallion runner (no Spark / no Java required).

Executes the *same* gold SQL marts used on Databricks, but against a local
DuckDB engine so the project can be cloned and run on any laptop or in CI. The
silver transforms below mirror the business rules in silver.py one-to-one; the
gold layer is the byte-for-byte same .sql files used by the Spark pipeline.

Usage:
    python -m claims_lakehouse.local_runner --raw ./data/raw --out ./data/gold
"""
from __future__ import annotations

import argparse
import os

from claims_lakehouse.gold import GOLD_MARTS, load_sql

# Silver transforms expressed in DuckDB SQL. Kept logically identical to
# silver.py (gender normalization, dedup, charge/date validation, length of
# stay, and the per-patient 30-day readmission flag).
SILVER_PATIENTS_SQL = """
CREATE OR REPLACE TABLE silver_patients AS
SELECT
    patient_id,
    CASE WHEN UPPER(TRIM(gender)) IN ('M','F') THEN UPPER(TRIM(gender)) ELSE 'U' END AS gender,
    CAST(birth_date AS DATE) AS birth_date,
    CAST(date_diff('day', CAST(birth_date AS DATE), DATE '2024-01-01') / 365 AS INTEGER) AS age,
    CASE
        WHEN date_diff('day', CAST(birth_date AS DATE), DATE '2024-01-01') / 365 < 35 THEN '18-34'
        WHEN date_diff('day', CAST(birth_date AS DATE), DATE '2024-01-01') / 365 < 50 THEN '35-49'
        WHEN date_diff('day', CAST(birth_date AS DATE), DATE '2024-01-01') / 365 < 65 THEN '50-64'
        ELSE '65+'
    END AS age_band,
    region,
    insurance_type
FROM read_csv_auto('{raw}/patients.csv', header=true)
WHERE patient_id IS NOT NULL
"""

SILVER_CLAIMS_SQL = """
CREATE OR REPLACE TABLE silver_claims AS
WITH deduped AS (
    SELECT * FROM read_csv_auto('{raw}/claims.csv', header=true)
    QUALIFY ROW_NUMBER() OVER (PARTITION BY claim_id ORDER BY claim_id) = 1
),
typed AS (
    SELECT
        claim_id,
        patient_id,
        provider_id,
        CAST(admission_date AS DATE) AS admission_date,
        CAST(discharge_date AS DATE) AS discharge_date,
        diagnosis_code,
        diagnosis_desc,
        CAST(total_charge AS DOUBLE)   AS total_charge,
        CAST(allowed_amount AS DOUBLE) AS allowed_amount,
        CAST(paid_amount AS DOUBLE)    AS paid_amount,
        claim_status
    FROM deduped
    WHERE CAST(total_charge AS DOUBLE) > 0
      AND CAST(discharge_date AS DATE) >= CAST(admission_date AS DATE)
),
windowed AS (
    SELECT
        *,
        date_diff('day', admission_date, discharge_date) AS length_of_stay,
        LAG(discharge_date) OVER (PARTITION BY patient_id ORDER BY admission_date) AS prev_discharge
    FROM typed
),
flagged AS (
    SELECT
        *,
        CASE WHEN prev_discharge IS NULL THEN NULL
             ELSE date_diff('day', prev_discharge, admission_date) END AS days_since_prev_discharge
    FROM windowed
)
SELECT
    f.claim_id,
    f.patient_id,
    f.provider_id,
    pr.specialty AS provider_specialty,
    pr.region    AS provider_region,
    f.admission_date,
    f.discharge_date,
    f.diagnosis_code,
    f.diagnosis_desc,
    f.length_of_stay,
    f.total_charge,
    f.allowed_amount,
    f.paid_amount,
    f.claim_status,
    f.days_since_prev_discharge,
    CASE WHEN f.days_since_prev_discharge BETWEEN 0 AND 30 THEN 1 ELSE 0 END AS is_readmission_30d
FROM flagged f
LEFT JOIN read_csv_auto('{raw}/providers.csv', header=true) pr
    ON f.provider_id = pr.provider_id
"""


def run(raw_dir: str, out_dir: str | None = None) -> dict:
    import duckdb

    con = duckdb.connect()
    con.execute(SILVER_PATIENTS_SQL.format(raw=raw_dir))
    con.execute(SILVER_CLAIMS_SQL.format(raw=raw_dir))

    results = {}
    for name in GOLD_MARTS:
        rel = con.sql(load_sql(name))
        results[name] = rel.fetchdf()
        if out_dir:
            os.makedirs(out_dir, exist_ok=True)
            con.execute(
                f"COPY ({load_sql(name)}) TO '{os.path.join(out_dir, name + '.parquet')}' (FORMAT PARQUET)"
            )
    con.close()
    return results


def main() -> None:
    ap = argparse.ArgumentParser(description="Run the claims medallion locally on DuckDB")
    ap.add_argument("--raw", default="./data/raw")
    ap.add_argument("--out", default="./data/gold")
    args = ap.parse_args()
    results = run(args.raw, args.out)
    for name, df in results.items():
        print(f"\n=== gold.{name} (top 10) ===")
        print(df.head(10).to_string(index=False))
    print(f"\nWrote {len(results)} gold marts to {args.out}")


if __name__ == "__main__":
    main()
