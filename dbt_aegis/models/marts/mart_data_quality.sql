WITH bronze_counts AS (
    SELECT
        COUNT(*) AS bronze_deliveries,
        SUM(CASE WHEN schema_id = 'payment-v1' THEN 1 ELSE 0 END) AS bronze_payment_deliveries,
        SUM(CASE WHEN schema_id = 'confirmation-v1' THEN 1 ELSE 0 END) AS bronze_label_deliveries
    FROM {{ ref('stg_bronze') }}
),
silver_counts AS (
    SELECT COUNT(*) AS silver_canonical_payments FROM {{ ref('stg_payments') }}
),
label_counts AS (
    SELECT
        COUNT(*) AS silver_labels,
        SUM(CASE WHEN p.event_id IS NULL THEN 1 ELSE 0 END) AS orphan_labels
    FROM {{ ref('stg_labels') }} AS l
    LEFT JOIN {{ ref('stg_payments') }} AS p ON l.event_id = p.event_id
),
quarantine_counts AS (
    SELECT
        COUNT(*) AS quarantined_rows,
        SUM(CASE WHEN reason = 'invalid_schema' THEN 1 ELSE 0 END) AS invalid_schema_rows,
        SUM(CASE WHEN reason = 'conflicting_delivery' THEN 1 ELSE 0 END) AS conflicting_delivery_rows
    FROM {{ ref('stg_quarantine') }}
),
fact_counts AS (
    SELECT
        SUM(CASE WHEN outcome_status = 'unknown' THEN 1 ELSE 0 END) AS unknown_outcomes
    FROM {{ ref('fct_transactions') }}
)
SELECT
    b.bronze_deliveries,
    b.bronze_payment_deliveries,
    b.bronze_label_deliveries,
    s.silver_canonical_payments,
    l.silver_labels,
    l.orphan_labels,
    COALESCE(q.quarantined_rows, 0) AS quarantined_rows,
    COALESCE(q.invalid_schema_rows, 0) AS invalid_schema_rows,
    COALESCE(q.conflicting_delivery_rows, 0) AS conflicting_delivery_rows,
    COALESCE(f.unknown_outcomes, 0) AS unknown_outcomes
FROM bronze_counts AS b
CROSS JOIN silver_counts AS s
CROSS JOIN label_counts AS l
CROSS JOIN quarantine_counts AS q
CROSS JOIN fact_counts AS f
