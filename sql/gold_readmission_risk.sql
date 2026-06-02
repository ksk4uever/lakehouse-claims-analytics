-- Gold mart: 30-day readmission rate by diagnosis and age band.
-- Aggregation-only and dialect-neutral so the exact same file runs on
-- Databricks (Spark SQL) and in the local DuckDB runner. The readmission flag
-- itself is computed upstream in the silver layer.
SELECT
    c.diagnosis_code,
    c.diagnosis_desc,
    p.age_band,
    COUNT(*)                               AS encounters,
    SUM(c.is_readmission_30d)              AS readmissions_30d,
    ROUND(AVG(c.is_readmission_30d), 4)    AS readmission_rate,
    ROUND(AVG(c.length_of_stay), 2)        AS avg_length_of_stay,
    ROUND(AVG(c.total_charge), 2)          AS avg_total_charge
FROM silver_claims c
JOIN silver_patients p
    ON c.patient_id = p.patient_id
GROUP BY
    c.diagnosis_code,
    c.diagnosis_desc,
    p.age_band
HAVING COUNT(*) >= 20
ORDER BY readmission_rate DESC, encounters DESC
