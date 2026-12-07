SELECT
    account_id,
    total_payments,
    total_amount_minor,
    ROUND(CAST(total_amount_minor AS DOUBLE) / 100.0, 2) AS total_amount_usd,
    ROUND(mean_amount_minor, 2) AS mean_amount_minor,
    max_amount_minor,
    review_count,
    recorded_decision_count,
    CASE
        WHEN recorded_decision_count > 0 THEN CAST(review_count AS DOUBLE) / recorded_decision_count
        ELSE NULL
    END AS review_rate,
    confirmed_count,
    fraud_count,
    unknown_count,
    CASE
        WHEN confirmed_count > 0 THEN CAST(fraud_count AS DOUBLE) / confirmed_count
        ELSE NULL
    END AS confirmed_fraud_rate,
    max_observed_prior_count
FROM {{ ref('int_account_risk_features') }}
