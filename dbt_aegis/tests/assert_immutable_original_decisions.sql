-- Fail if recorded original rule actions deviate from the underlying Gold training source.
SELECT f.event_id
FROM {{ ref('fct_transactions') }} AS f
JOIN {{ ref('stg_training') }} AS t
    ON f.event_id = t.event_id
WHERE f.action IS DISTINCT FROM t.action
   OR f.rule_version IS DISTINCT FROM t.rule_version
