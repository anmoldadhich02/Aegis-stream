SELECT
    p.event_id,
    p.account_id,
    p.occurred_at,
    CAST(DATE_TRUNC('day', p.occurred_at AT TIME ZONE 'UTC') AS DATE) AS period_day,
    DATE_TRUNC('hour', p.occurred_at AT TIME ZONE 'UTC') AS period_hour,
    p.amount_minor,
    p.amount_usd,
    p.currency,
    COALESCE(t.prior_count, 0) AS prior_count,
    COALESCE(t.prior_amount_minor, 0) AS prior_amount_minor,
    t.action,
    t.rule_version,
    COALESCE(l.available_at, t.available_at) AS available_at,
    COALESCE(l.fraud, t.fraud) AS fraud,
    CASE
        WHEN COALESCE(l.fraud, t.fraud) IS TRUE THEN 'confirmed_fraud'
        WHEN COALESCE(l.fraud, t.fraud) IS FALSE THEN 'confirmed_legitimate'
        ELSE 'unknown'
    END AS outcome_status,
    CASE
        WHEN p.amount_minor < 50000 THEN 'below_500'
        WHEN p.amount_minor < 100000 THEN '500_to_999'
        ELSE '1000_and_above'
    END AS amount_band
FROM {{ ref('stg_payments') }} AS p
LEFT JOIN {{ ref('stg_training') }} AS t
    ON p.event_id = t.event_id
LEFT JOIN {{ ref('stg_labels') }} AS l
    ON p.event_id = l.event_id
