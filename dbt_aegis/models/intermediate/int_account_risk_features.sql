SELECT
    account_id,
    COUNT(*) AS total_payments,
    SUM(amount_minor) AS total_amount_minor,
    AVG(amount_minor) AS mean_amount_minor,
    MAX(amount_minor) AS max_amount_minor,
    SUM(CASE WHEN action = 'review' THEN 1 ELSE 0 END) AS review_count,
    SUM(CASE WHEN action IS NOT NULL THEN 1 ELSE 0 END) AS recorded_decision_count,
    SUM(CASE WHEN outcome_status != 'unknown' THEN 1 ELSE 0 END) AS confirmed_count,
    SUM(CASE WHEN outcome_status = 'confirmed_fraud' THEN 1 ELSE 0 END) AS fraud_count,
    SUM(CASE WHEN outcome_status = 'unknown' THEN 1 ELSE 0 END) AS unknown_count,
    MAX(prior_count) AS max_observed_prior_count
FROM {{ ref('int_payment_outcomes') }}
GROUP BY account_id
