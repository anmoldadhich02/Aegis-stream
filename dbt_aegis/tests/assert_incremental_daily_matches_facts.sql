-- Fail if incremental daily mart diverges from transaction fact totals.
WITH fact_totals AS (
    SELECT
        period_day,
        COUNT(*) AS payments,
        SUM(amount_minor) AS amount_minor,
        SUM(CASE WHEN action = 'review' THEN 1 ELSE 0 END) AS reviews,
        SUM(CASE WHEN outcome_status != 'unknown' THEN 1 ELSE 0 END) AS confirmed,
        SUM(CASE WHEN outcome_status = 'confirmed_fraud' THEN 1 ELSE 0 END) AS fraud,
        SUM(CASE WHEN outcome_status = 'unknown' THEN 1 ELSE 0 END) AS unknown
    FROM {{ ref('fct_transactions') }}
    GROUP BY period_day
)
SELECT
    COALESCE(f.period_day, d.period_day) AS period_day
FROM fact_totals AS f
FULL OUTER JOIN {{ ref('mart_daily_metrics') }} AS d
    ON f.period_day = d.period_day
WHERE f.period_day IS NULL
   OR d.period_day IS NULL
   OR f.payments != d.payments
   OR f.amount_minor != d.amount_minor
   OR f.reviews != d.reviews
   OR f.confirmed != d.confirmed
   OR f.fraud != d.fraud
   OR f.unknown != d.unknown
