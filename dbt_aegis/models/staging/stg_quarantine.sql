SELECT
    CAST(topic AS VARCHAR) AS topic,
    CAST("partition" AS INTEGER) AS kafka_partition,
    CAST("offset" AS BIGINT) AS kafka_offset,
    CAST(reason AS VARCHAR) AS reason
FROM delta_scan('{{ env_var("AEGIS_DBT_DELTA_ROOT") }}/quarantine')
