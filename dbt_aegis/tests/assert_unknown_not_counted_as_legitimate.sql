-- Fail if unknown outcomes are misclassified or inconsistent with raw fraud flags.
SELECT event_id
FROM {{ ref('fct_transactions') }}
WHERE (outcome_status = 'unknown' AND fraud IS NOT NULL)
   OR (outcome_status != 'unknown' AND fraud IS NULL)
   OR (outcome_status = 'confirmed_fraud' AND fraud IS NOT TRUE)
   OR (outcome_status = 'confirmed_legitimate' AND fraud IS NOT FALSE)
