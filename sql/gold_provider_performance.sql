-- Gold mart: provider performance scorecard.
-- Risk-relevant operational metrics per rendering provider specialty.
SELECT
    c.provider_specialty,
    c.provider_region,
    COUNT(DISTINCT c.provider_id)        AS providers,
    COUNT(*)                             AS encounters,
    ROUND(AVG(c.length_of_stay), 2)      AS avg_length_of_stay,
    SUM(c.is_readmission_30d)            AS readmissions_30d,
    ROUND(AVG(c.is_readmission_30d), 4)  AS readmission_rate,
    ROUND(AVG(c.total_charge), 2)        AS avg_total_charge
FROM silver_claims c
WHERE c.provider_specialty IS NOT NULL
GROUP BY
    c.provider_specialty,
    c.provider_region
ORDER BY readmission_rate DESC
