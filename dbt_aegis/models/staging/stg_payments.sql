SELECT
    CAST(event_id AS VARCHAR) AS event_id,
    CAST(account_id AS VARCHAR) AS account_id,
    CAST(occurred_at AS TIMESTAMPTZ) AS occurred_at,
    CAST(amount_minor AS BIGINT) AS amount_minor,
    CAST(amount_minor AS DOUBLE) / 100.0 AS amount_usd,
    CAST(currency AS VARCHAR) AS currency,
    CAST(topic AS VARCHAR) AS source_topic,
    CAST("partition" AS INTEGER) AS source_partition,
    CAST("offset" AS BIGINT) AS source_offset
FROM delta_scan('{{ env_var("AEGIS_DBT_DELTA_ROOT") }}/payments')
