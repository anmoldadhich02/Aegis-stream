SELECT
    COUNT(*) AS total_payments,
    SUM(CASE WHEN outcome_status = 'confirmed_fraud' THEN 1 ELSE 0 END) AS confirmed_fraud,
    SUM(CASE WHEN outcome_status = 'confirmed_legitimate' THEN 1 ELSE 0 END) AS confirmed_legitimate,
    SUM(CASE WHEN outcome_status = 'unknown' THEN 1 ELSE 0 END) AS unknown_outcomes,
    CAST(SUM(CASE WHEN outcome_status != 'unknown' THEN 1 ELSE 0 END) AS DOUBLE) / NULLIF(COUNT(*), 0) AS confirmation_rate,
    CAST(SUM(CASE WHEN outcome_status = 'confirmed_fraud' THEN 1 ELSE 0 END) AS DOUBLE) / NULLIF(SUM(CASE WHEN outcome_status != 'unknown' THEN 1 ELSE 0 END), 0) AS confirmed_fraud_rate,
    SUM(CASE WHEN decision_outcome = 'true_positive' THEN 1 ELSE 0 END) AS true_positives,
    SUM(CASE WHEN decision_outcome = 'false_positive' THEN 1 ELSE 0 END) AS false_positives,
    SUM(CASE WHEN decision_outcome = 'false_negative' THEN 1 ELSE 0 END) AS false_negatives,
    SUM(CASE WHEN decision_outcome = 'true_negative' THEN 1 ELSE 0 END) AS true_negatives,
    CAST(SUM(CASE WHEN decision_outcome = 'true_positive' THEN 1 ELSE 0 END) AS DOUBLE) / NULLIF(SUM(CASE WHEN decision_outcome IN ('true_positive', 'false_positive') THEN 1 ELSE 0 END), 0) AS rule_precision,
    CAST(SUM(CASE WHEN decision_outcome = 'true_positive' THEN 1 ELSE 0 END) AS DOUBLE) / NULLIF(SUM(CASE WHEN decision_outcome IN ('true_positive', 'false_negative') THEN 1 ELSE 0 END), 0) AS rule_recall
FROM {{ ref('fct_transactions') }}
