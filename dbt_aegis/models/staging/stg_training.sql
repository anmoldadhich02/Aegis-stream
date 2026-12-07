SELECT
    CAST(event_id AS VARCHAR) AS event_id,
    CAST(account_id AS VARCHAR) AS account_id,
    CAST(occurred_at AS TIMESTAMPTZ) AS occurred_at,
    CAST(amount_minor AS BIGINT) AS amount_minor,
    CAST(prior_count AS BIGINT) AS prior_count,
    CAST(prior_amount_minor AS BIGINT) AS prior_amount_minor,
    CAST(action AS VARCHAR) AS action,
    CAST(rule_version AS VARCHAR) AS rule_version,
    CAST(available_at AS TIMESTAMPTZ) AS available_at,
    CAST(fraud AS BOOLEAN) AS fraud
FROM delta_scan('{{ env_var("AEGIS_DBT_DELTA_ROOT") }}/training')
