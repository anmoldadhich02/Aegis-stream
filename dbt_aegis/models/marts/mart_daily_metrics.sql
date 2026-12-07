{{
    config(
        materialized='incremental',
        unique_key='period_day',
        incremental_strategy='delete+insert'
    )
}}

SELECT
    period_day,
    COUNT(*) AS payments,
    SUM(amount_minor) AS amount_minor,
    SUM(CASE WHEN action = 'review' THEN 1 ELSE 0 END) AS reviews,
    COUNT(action) AS recorded_decisions,
    CASE
        WHEN COUNT(action) > 0 THEN CAST(SUM(CASE WHEN action = 'review' THEN 1 ELSE 0 END) AS DOUBLE) / COUNT(action)
        ELSE NULL
    END AS review_rate,
    SUM(CASE WHEN outcome_status != 'unknown' THEN 1 ELSE 0 END) AS confirmed,
    SUM(CASE WHEN outcome_status = 'confirmed_fraud' THEN 1 ELSE 0 END) AS fraud,
    SUM(CASE WHEN outcome_status = 'unknown' THEN 1 ELSE 0 END) AS unknown
FROM {{ ref('fct_transactions') }}
{% if is_incremental() %}
WHERE period_day >= (SELECT COALESCE(MAX(period_day), DATE '1970-01-01') FROM {{ this }}) - INTERVAL '2 days'
   OR period_day IN (SELECT DISTINCT period_day FROM {{ ref('fct_transactions') }} WHERE available_at >= (SELECT COALESCE(MAX(period_day), DATE '1970-01-01') FROM {{ this }}))
{% endif %}
GROUP BY period_day
