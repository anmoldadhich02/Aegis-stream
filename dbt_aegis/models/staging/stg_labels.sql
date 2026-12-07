SELECT
    CAST(event_id AS VARCHAR) AS event_id,
    CAST(available_at AS TIMESTAMPTZ) AS available_at,
    CAST(fraud AS BOOLEAN) AS fraud,
    CAST(topic AS VARCHAR) AS source_topic,
    CAST("partition" AS INTEGER) AS source_partition,
    CAST("offset" AS BIGINT) AS source_offset
FROM delta_scan('{{ env_var("AEGIS_DBT_DELTA_ROOT") }}/labels')
