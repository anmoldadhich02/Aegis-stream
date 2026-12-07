{{
    config(
        materialized='incremental',
        unique_key='event_id',
        incremental_strategy='delete+insert'
    )
}}

SELECT
    event_id,
    account_id,
    occurred_at,
    period_day,
    period_hour,
    amount_minor,
    amount_usd,
    currency,
    prior_count,
    prior_amount_minor,
    action,
    rule_version,
    available_at,
    fraud,
    outcome_status,
    amount_band,
    CASE
        WHEN outcome_status = 'unknown' OR action IS NULL THEN 'unconfirmed'
        WHEN action = 'review' AND fraud IS TRUE THEN 'true_positive'
        WHEN action = 'review' AND fraud IS FALSE THEN 'false_positive'
        WHEN action = 'allow' AND fraud IS TRUE THEN 'false_negative'
        ELSE 'true_negative'
    END AS decision_outcome
FROM {{ ref('int_payment_outcomes') }}
{% if is_incremental() %}
WHERE occurred_at >= (SELECT COALESCE(MAX(occurred_at), TIMESTAMPTZ '1970-01-01 00:00:00+00') FROM {{ this }}) - INTERVAL '1 day'
   OR event_id IN (SELECT event_id FROM {{ this }} WHERE outcome_status = 'unknown')
{% endif %}
