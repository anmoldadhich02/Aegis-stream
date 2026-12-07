SELECT
    model_name,
    dataset_source,
    dataset_sha256,
    feature_version,
    selected_model,
    (model_name = selected_model) AS is_selected,
    test_rows,
    test_frauds,
    precision,
    recall,
    f1,
    average_precision,
    roc_auc,
    brier,
    ece,
    cost_units
FROM {{ ref('stg_model_evaluations') }}
ORDER BY cost_units ASC, COALESCE(average_precision, -1.0) DESC
