SELECT
    period_hour,
    COUNT(*) AS payments,
    SUM(amount_minor) AS amount_minor,
    SUM(CASE WHEN action = 'review' THEN 1 ELSE 0 END) AS reviews,
    COUNT(action) AS recorded_decisions,
    SUM(CASE WHEN outcome_status != 'unknown' THEN 1 ELSE 0 END) AS confirmed,
    SUM(CASE WHEN outcome_status = 'confirmed_fraud' THEN 1 ELSE 0 END) AS fraud,
    SUM(CASE WHEN outcome_status = 'unknown' THEN 1 ELSE 0 END) AS unknown
FROM {{ ref('fct_transactions') }}
GROUP BY period_hour
