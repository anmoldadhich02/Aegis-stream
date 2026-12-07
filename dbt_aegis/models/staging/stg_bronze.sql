SELECT
    CAST(topic AS VARCHAR) AS topic,
    CAST("partition" AS INTEGER) AS kafka_partition,
    CAST("offset" AS BIGINT) AS kafka_offset,
    CAST(schema_id AS VARCHAR) AS schema_id,
    CAST(event_id AS VARCHAR) AS event_id,
    CAST(event_time AS TIMESTAMPTZ) AS event_time,
    CAST(ingested_at AS TIMESTAMPTZ) AS ingested_at
FROM delta_scan('{{ env_var("AEGIS_DBT_DELTA_ROOT") }}/bronze')
