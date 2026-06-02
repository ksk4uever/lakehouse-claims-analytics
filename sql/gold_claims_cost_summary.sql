-- Gold mart: payer cost summary by insurance type and region.
-- Surfaces allowed-vs-paid leakage and denial rates for finance/ops reporting.
SELECT
    p.insurance_type,
    p.region,
    COUNT(*)                                                        AS claims,
    SUM(c.total_charge)                                             AS total_charges,
    SUM(c.allowed_amount)                                          AS total_allowed,
    SUM(c.paid_amount)                                             AS total_paid,
    ROUND(SUM(c.paid_amount) / NULLIF(SUM(c.allowed_amount), 0), 4) AS paid_to_allowed_ratio,
    SUM(CASE WHEN c.claim_status = 'DENIED' THEN 1 ELSE 0 END)      AS denied_claims,
    ROUND(
        AVG(CASE WHEN c.claim_status = 'DENIED' THEN 1.0 ELSE 0.0 END), 4
    )                                                              AS denial_rate
FROM silver_claims c
JOIN silver_patients p
    ON c.patient_id = p.patient_id
GROUP BY
    p.insurance_type,
    p.region
ORDER BY total_paid DESC
