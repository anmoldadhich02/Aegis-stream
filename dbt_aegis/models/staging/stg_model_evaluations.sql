WITH raw_doc AS (
    SELECT content::JSON AS doc
    FROM read_text('{{ env_var("AEGIS_DBT_EVAL_JSON") }}')
),
model_keys AS (
    SELECT
        doc,
        UNNEST(json_keys(doc->'metrics')) AS model_name
    FROM raw_doc
)
SELECT
    CAST(model_name AS VARCHAR) AS model_name,
    CAST(json_extract_string(doc, '$.source') AS VARCHAR) AS dataset_source,
    CAST(json_extract_string(doc, '$.sha256') AS VARCHAR) AS dataset_sha256,
    CAST(json_extract_string(doc, '$.feature_version') AS VARCHAR) AS feature_version,
    CAST(json_extract_string(doc, '$.selected') AS VARCHAR) AS selected_model,
    CAST(json_extract(doc->'metrics'->model_name, '$.n') AS BIGINT) AS test_rows,
    CAST(json_extract(doc->'metrics'->model_name, '$.positive') AS BIGINT) AS test_frauds,
    CAST(json_extract(doc->'metrics'->model_name, '$.precision') AS DOUBLE) AS precision,
    CAST(json_extract(doc->'metrics'->model_name, '$.recall') AS DOUBLE) AS recall,
    CAST(json_extract(doc->'metrics'->model_name, '$.f1') AS DOUBLE) AS f1,
    CAST(json_extract(doc->'metrics'->model_name, '$.average_precision') AS DOUBLE) AS average_precision,
    CAST(json_extract(doc->'metrics'->model_name, '$.roc_auc') AS DOUBLE) AS roc_auc,
    CAST(json_extract(doc->'metrics'->model_name, '$.brier') AS DOUBLE) AS brier,
    CAST(json_extract(doc->'metrics'->model_name, '$.ece') AS DOUBLE) AS ece,
    CAST(json_extract(doc->'metrics'->model_name, '$.cost_units') AS BIGINT) AS cost_units
FROM model_keys
