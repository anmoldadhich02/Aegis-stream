# Execution boundaries

The verified local path is simulator → FastAPI → validated Transaction → versioned USD amount rule → SQLite decisions. The React dashboard reads that API. The separate local raw landing and SQLite import retain input digests and quarantine rejected lines.

B1 introduces an optional, single-node KRaft broker with a persistent volume, 384 MiB maximum JVM heap and 1 GiB container limit. Docker supplies the broker JVM. The Python producer reuses the scenario generator and publishes payments and delayed-label envelopes to separate Kafka topics. A manual-offset consumer validates payment bytes and calls the existing idempotent HTTP sink. Invalid input and permanent payload conflicts go to the dead-letter topic with original bytes and source coordinates. Kafka acknowledges the dead letter before the consumer commits. On transient HTTP failure the consumer retries with backoff and exits without committing on exhaustion. Restart with the same group. A crash between sink acknowledgement and offset commit can replay delivery; the payment store deduplicates event IDs. Dead letters use a stable source-coordinate key and may repeat after a crash.

B2 consumes Kafka in Spark with event-time state and persistent checkpoints. B3 writes Delta transaction logs and materializes Bronze, Silver and Gold. Dashboard exports and local SQLite tables supply no execution evidence for those paths. The local rule registry tracks amount thresholds. A trained-model registry is a later component.


## B2 processing path

B2 uses Python 3.11.11, Temurin 17.0.12+7, PySpark 3.5.5 and the matching Scala 2.12 Kafka SQL connector. The optional requirements-spark.txt isolates dependencies from the application. Verified in GitHub Actions run 47633900219. The Linux workflow runs the real Spark engine with two local execution threads and the Compose KRaft broker. Multi-host execution is outside this acceptance test.

spark_pipeline.py reads the payment topic with Kafka partition and offset, applies the existing transaction contract, and deduplicates IDs within a ten-minute event-time watermark. The append-only Parquet file sink and Spark checkpoint track committed microbatches. A second independently checkpointed query emits finalized five-minute per-account windows. Both queries drain available input and can resume against the same topic and directories. Deduplication is bounded by the watermark. Behavioural features use a trailing day of strictly earlier event times and earlier offsets on the same partition. This uses the B1 single-partition/keyed-account contract. These are batch features for accepted events. Future-dated events and payments received later cannot contribute to an earlier payment's history.

Set AEGIS_SPARK_PROGRESS to the generated progress.json to display the engine's batch IDs, query IDs, event-time watermarks, input counts and dropped-late counts in the existing engineering screen. These counters are per query. The streaming payment input and downstream file input should not be added together.

## B3 Delta tables

The optional Delta runtime pins Delta Lake 3.3.1 (Python and Scala 2.12 JVM artifacts), Spark 3.5.5, the matching Kafka connector, Python 3.11.11 and Temurin 17.0.12+7. The API reads a small statistics snapshot and keeps its existing dependencies.

| Layer and table | Grain / merge key | Transform |
|---|---|---|
| Bronze deliveries, `bronze` | One Kafka topic, partition and offset | Checkpointed append from both original topics. Keep the binary key and value, broker timestamp, Spark ingestion timestamp, schema identifier, decoded ID and event time where available. Failed decoding leaves raw bytes intact. |
| Silver canonical, `payments` | Payment event ID | Validate through the existing Transaction contract. The earliest valid Kafka offset wins within the supported single-partition payment topic. Identical retries have one canonical row. |
| Silver confirmations, `labels` | Payment event ID | Validate the confirmation envelope and keep the first valid outcome, availability timestamp and source coordinates. Preserve unmatched confirmations for subsequent joins. |
| Silver exceptions, `quarantine` | Topic, partition, offset | Store permanent schema and content conflicts. Join Bronze on the coordinates to recover original bytes. A valid event excluded by B2's watermark is eligible for historical Silver. |
| Gold summaries, `daily` and `hourly` | UTC period start, one row per nonempty period | Count payments, total USD cents, recorded decisions, reviews, confirmed outcomes, frauds and unknown outcomes. Review actions come from the original read-only decision store. |
| Gold features, `training` | Payment event ID | Join original decision context with amount and prior 24-hour account count and spend. Historical inputs must have earlier event time and earlier Kafka offset. Keep nullable supervised target and label availability separate from predictors. |

All seven tables are unpartitioned at this scale. Date and account partitioning would create small files. Bronze ingestion advances incrementally through its persistent checkpoint. Reconciliation reads a pinned Bronze version, inserts new Silver keys, and merges changed Gold values. It scans the snapshot to calculate corrections. Source event IDs, topic identity and partition counts must remain stable. Run one reconciliation writer per root. Keep the capture checkpoint with the Bronze table.

The latest completed reconciliation publishes a file only after querying each Delta table at its recorded version. Configure the API with `AEGIS_DELTA_STATS=/absolute/path/to/delta-stats.json`. The existing Lakehouse tables and Backfills panels consume this snapshot. Direct table readers can see individual commits while reconciliation runs. Re-running reconciliation repairs an interrupted sequence of writes.

For training, use amount and prior-account features as predictors. Treat fraud as a target, restrict labelled examples by availability at the training cutoff, and exclude unknowns from supervised evaluation. Read the appropriate Delta snapshot for retrospective experiments. The read-only SQLite decision adapter is intended for the current local MVP scale.

### Reproduce

Start the existing Compose streaming profile and B1 producer. Install requirements-delta.txt in the isolated B2 environment. Use the spark-submit settings from .github/workflows/delta.yml with delta_pipeline.py ROOT API_DATABASE instead of verify_delta.py. ROOT must be persistent and accessible to Spark. Run again against the same root to capture new deliveries and reconcile. For the deterministic acceptance workflow, use verify_delta.py with B3_ROOT pointing to a fresh directory.

## Offline ML evaluation

The optional Python 3.11 environment in `requirements-ml.txt` reads one of four independent inputs:
- `external`: Acquires the ULB/Worldline September 2013 file from TensorFlow's public mirror (`creditcard.csv`, SHA-256 `76274b691b16a6c49d3f159c883398e03ccd6d1ee12d9d8ee38f4b4b98551a89`), deduplicates 1,081 exact duplicates (284,807 -> 283,726 rows, 473 frauds), and uses strictly causal `Time + Amount` features (excluding `V1–V28` due to undocumented PCA fit window and schema mismatch).
- `external-pca`: Controlled off-contract ablation on the exact same pinned ULB file that additionally includes `V1–V28` to isolate feature-availability limits from pipeline behavior. Explicitly marked as off-contract / potential transductive PCA leakage across the two-day release.
- `fixture`: Generates 6,000 seeded synthetic observations with 24-hour per-account rolling history, missing outcomes, and four-hour label delay.
- `gold`: Reads the B3 `training` Delta table at an explicit Delta version and carries its previously computed point-in-time counts and spend into the same pipeline. Gold requires both classes in every fitting and evaluation window.

Features (`decision-features-v2`) use `log1p(amount)`, 24-hour and 12-hour cyclic phase harmonics (`phase_sin`, `phase_cos`, `phase_sin2`, `phase_cos2`), micro-transaction and rounding indicators (`is_zero_amount`, `is_small_amount`, `is_round_amount`, `cents_fraction`), and strictly causal `closed="left"` trailing global traffic statistics (`global_tx_5m`, `global_tx_1h`, `global_amt_ratio_1h`). `fixture` and `gold` also include `log_count`, `log_prior_sum`, and `spending_deviation` (cold-start deviations remain `NaN`). `external-pca` adds `V1–V28`. Identifiers, future labels, confirmation times, decisions, and registry versions are excluded. Training-only median imputation and standardization apply to logistic regression; XGBoost and LightGBM handle missing inputs natively.

Chronological event-time boundaries are at 60% and 80% by row, retaining tied timestamps on one side. Unknown labels and labels maturing after each partition cutoff are excluded. ULB has no confirmation time, so the external runs assume 900 seconds of delay and observe the final partition through its last payment plus 900 seconds. Hyperparameters and class weighting are tuned via expanding chronological inner folds within `train` maximizing average precision; `val` is split chronologically into two halves for Platt calibration (`val_cal`) and exact PR-curve operating-point selection (`val_policy`):
- `cost_optimal`: Minimizes `5 * FP + 100 * FN` (requiring posterior precision > 4.76% to alert).
- `f1_optimal`: Maximizes `val_policy` F1 score.
- `capacity_1pct`: Validation 99th percentile score threshold (top-1% review capacity).
- `fpr_1pct`: Validation 99th percentile score on legitimate transactions (`<= 1%` validation FPR).

Candidates compared are `Amount rule` (`>= 1,000`), `Empirical baseline` (`EmpiricalAmountPhaseBaseline`, Laplace-smoothed training amount-decile × day/night cell rates), `Logistic regression`, `XGBoost`, and `LightGBM` (included alongside XGBoost `hist` to compare leaf-wise vs depth-wise GBDTs on imbalanced tabular data). Model selection chooses minimum validation cost, breaking ties by higher `validation_policy_ap` then lower `validation_policy_brier`.

Use an isolated Python 3.11 environment, install `requirements-ml.txt`, and run both commands from the repository root (on macOS without Homebrew `libomp`, set `DYLD_LIBRARY_PATH` to scikit-learn's bundled `.dylibs` directory):

```sh
python -m offline_ml.experiment train external --cache /tmp/aegis-data --output /tmp/aegis-external
python -m offline_ml.experiment evaluate external --cache /tmp/aegis-data --output /tmp/aegis-external
```

Replace `external` with `external-pca` or `fixture`, or use `gold --gold /path/to/training --version N`. The manifest records source checksum, splits, missingness, distributions, correlations, Mann-Whitney U / chi-square / KS hypothesis tests, tuning configuration, versions, seed, and artifact digests. Evaluation produces model comparisons across operating points, Brier score, Brier Skill Score, Expected Calibration Error (ECE), quantile calibration bins, amount/time cohorts, error analysis, recall confidence intervals, `MODEL_CARD.md`, and `evaluation.png`.

Set `AEGIS_ML_REPORT` to the absolute path of `evaluation.json` to display the actual results in the existing ML console. The API reads JSON only and does not load `.joblib` artifacts or auto-promote experimental models into live scoring. CI uploads plots, reports, model cards, and versioned artifacts without raw transaction data.

## C1 Apache Airflow orchestration

Airflow 2.10.4 runs in an isolated Python 3.11 environment (`requirements-airflow.txt` installed with Airflow's official 3.11 constraints) using SQLite metadata storage and `SequentialExecutor` so orchestration stays lightweight on an 8 GB macOS host and GitHub Linux runners. Tasks invoke AegisStream's existing modules (`scenarios.py`, `land_raw.py`, `audit_scenarios.py`, `import_deliveries.py`, `daily_metrics.py`, `api.py`, `offline_ml.experiment`) through `AEGIS_PYTHON` rather than duplicating pipeline logic or mixing incompatible FastAPI/Airflow dependency trees.

Three DAGs in `airflow_dags/aegis_dags.py` cover the full lifecycle:
- `aegis_ingestion_medallion`: `generate_and_land_bronze >> validate_data_quality >> bronze_to_silver_import >> reconcile_delayed_labels >> silver_to_gold_backfill >> publish_airflow_evidence` (`trigger_rule="all_done"`).
- `aegis_historical_backfill`: `@daily` parameterized backfill (`prepare_backfill_window >> reconcile_window_labels >> rebuild_gold_daily_metrics >> verify_backfill_idempotency >> publish_airflow_evidence`) with `retries=2` and idempotent confirmation/daily-metric rebuilds.
- `aegis_ml_offline_pipeline`: `verify_ml_inputs >> train_and_evaluate_models >> assess_drift_and_gate >> publish_airflow_evidence` (checks causal invariants, runs `offline_ml.experiment`, evaluates KS drift, and writes `drift_status.json` with `promotion_approved=False`).

`export_airflow_status` queries Airflow's `dag_run` and `task_instance` tables and writes `AEGIS_AIRFLOW_STATUS` atomically for the Data Engineering Console in `dashboard/index.jsx`.

## C2 dbt Core analytics layer

`dbt_aegis/` uses `dbt-core` (`1.12.8`) and `dbt-duckdb` (`1.11.1`) with DuckDB's `delta` and `json` extensions to query B3 Delta Lake tables (`bronze`, `payments`, `labels`, `quarantine`, `training`) natively via `delta_scan(...)` and offline `evaluation.json` reports via `read_text(...)` without deploying a redundant warehouse server daemon.

- **Staging views (`models/staging/`):** `stg_bronze`, `stg_payments`, `stg_labels`, `stg_quarantine`, `stg_training`, `stg_model_evaluations`.
- **Intermediate views (`models/intermediate/`):** `int_payment_outcomes` (explicitly preserving `'unknown'` distinct from `'confirmed_legitimate'`) and `int_account_risk_features`.
- **Analytical marts (`models/marts/`):** incremental `fct_transactions` (`unique_key='event_id'`, `delete+insert` updating delayed confirmations without overwriting original `action`/`rule_version`), incremental `mart_daily_metrics` (`unique_key='period_day'`), `mart_account_risk_summary`, `mart_hourly_metrics`, `mart_fraud_confirmations`, `mart_model_evaluation_history`, and `mart_data_quality`.
- **Quality & lineage:** 53 schema, uniqueness, non-null, accepted-values, relationship, and singular SQL integrity tests plus `dbt docs generate` (`manifest.json`, `catalog.json`). Setting `AEGIS_DBT_STATUS` surfaces model runs, test results, and lineage in the Data Engineering Console.

## C3 MLflow experiment tracking, registry, and monitoring

`mlops/tracking.py` and `mlops/monitoring.py` run MLflow `2.20.3` with a local SQLite tracking/registry store (`sqlite:///.../mlflow.db`) and PyFunc artifact packaging (`AegisCalibratedModel`), requiring no background MLflow server daemon on 8 GB hosts or CI runners.

- **Experiment tracking:** Logs parent evaluation runs and nested challenger/baseline child runs (`Amount rule`, `Empirical baseline`, `Logistic regression`, `XGBoost`, `LightGBM`) with dataset SHA-256, `feature_version`, hyperparameters, threshold operating points, PR-AUC/ROC-AUC/ECE/Brier/cost metrics, plots, and `MODEL_CARD.md`.
- **Promotion gate & rollback:** Evaluates candidates against pre-defined `PROMOTION_CRITERIA` (`precision >= 0.25`, `recall >= 0.40`, `average_precision >= 0.15`, `ece <= 0.05`, `cost_units < baseline_cost_units`, live-schema compatibility, and SHA-256 + `mlflow.pyfunc.load_model` reload parity). Unqualified candidates (such as `external` `Time+Amount` or off-contract `external-pca`) are tagged `gate_status="rejected"` and remain unpromoted. Qualifying candidates use MLflow aliases (`champion`, `previous-champion`, `challenger`) with transactional rollback via `rollback_champion`.
- **Drift & outcome monitoring:** Computes feature and prediction Population Stability Index (`PSI`), score KS drift, and delayed ground-truth precision/recall degradation. Drift alerts trigger candidate retraining (`auto_promote_if_eligible=False`) and never auto-promote a model or modify live `api.py` rule serving. Setting `AEGIS_MLFLOW_STATUS` surfaces experiments, versions, drift measurements, and promotion/rollback history in the Machine Learning Console.

## D1–D5 Online Serving Integration

### D1 PostgreSQL persistence & SQLite migration
`db/models.py`, `db/store.py`, `db/migrate_sqlite.py`, and `alembic/` (`0001_initial_schema`, `0002_shadow_and_telemetry`) introduce SQLAlchemy `2.0.36` + `psycopg[binary]==3.2.4` PostgreSQL (`postgres:16-alpine` under Compose profiles `storage`, `serving`) while keeping the lightweight `sqlite3` path intact when `AEGIS_DB_URL` is unset. Parent `TransactionRecord` rows are explicitly flushed before foreign-key child rows (`DecisionRecord`, `ScoringMetricRecord`, `ConfirmationRecord`, `ShadowPredictionRecord`) so PostgreSQL foreign-key enforcement succeeds under concurrent duplicate deliveries. `SQLAlchemyStore` uses `QueuePool` (`pool_size=5, max_overflow=10, pool_pre_ping=True, pool_recycle=1800`), strict UTC timestamps, parameterized queries, and idempotent SQLite→PostgreSQL migration.

### D2 Redis online feature store
`feature_store.py` connects PySpark (`spark_pipeline.sync_features_to_redis`) and FastAPI (`AEGIS_REDIS_URL`, `redis:7.4-alpine` under Compose profiles `features`, `serving` with `mem_limit: 256m` and `--appendonly yes --appendfsync everysec`) to versioned account behavioral features (`account-behavioral-v1`: `1h`, `24h`, and `7d` rolling event counts/amounts, `avg_amount_minor_24h`, `last_tx_amount_minor`). Atomic Redis Lua scripts enforce `event_id` deduplication, conflict rejection, 7-day rolling-window pruning, and monotonic `(occurred_at_ms, kafka_offset)` watermark protection so delayed arrivals or out-of-order Spark snapshots never silently overwrite newer state. `read_features` reads strictly prior events (`occurred_ms < as_of_ms`), separates asynchronous `feature_processing_delay_ms` from synchronous `redis_read_ms`, enforces TTL expiry and staleness thresholds (`stale_threshold_ms`), and degrades gracefully on Redis timeouts/outages with bounded retries and cache hit/miss/fallback counters. Note: Redis recovery guarantees are scoped strictly to Clean AOF `everysec` restarts verified in CI (not synchronous per-write fsync across ungraceful crashes).

### D3 Online ML inference & governance boundaries
`mlops/serving.py` exposes `OnlineInferenceService` under explicit two-mode separation in `api.py`:
- **Default verified rule mode (`AEGIS_SERVING_MODE=rule`):** Scores all live traffic deterministically with `usd-amount-v1` / `usd-amount-v2`.
- **Experimental synthetic ML mode (`AEGIS_SERVING_MODE=ml_experimental` + `AEGIS_MLFLOW_DIR`):** Strictly reserved for synthetic-data demonstrations. Before loading any MLflow registry version, the service rejects unapproved `gate_status`, off-contract `V1–V28` models, and any `External` dataset model, then verifies artifact SHA-256 digests (`bundle_joblib`), checks schema assembly against `offline_ml.data.predictors`, runs a 1-row warm-up, enforces bounded prediction timeouts (`predict_timeout_s`), and falls back explainably to rule scoring on missing/stale Redis features, schema violations, or timeouts. Decisions include `decision_id`, `risk_score`, `reason_codes`, `serving_mode`, `rule_version`, `model_version`, `feature_version`, `feature_freshness_ms`, `decided_at`, `processing_latency_ms`, and `fallback_used`, with lineage replay via `/decisions/{event_id}/replay` and runtime `/models/switch` + `/models/rollback`.

### D4–D5 End-to-end shadow integration & controlled benchmarks
`api.py` adds isolated `shadow_mode` (`AEGIS_SHADOW_MODE=1`): live responses return authoritative deterministic rules while challenger predictions run independently and record agreement, latency, and error flags into `shadow_predictions` (`GET /models/shadow` and `/console`). `verify_e2e_serving.py` verifies the full path (`Kafka -> PySpark/Delta Bronze/Silver/Gold -> Redis -> FastAPI rule+shadow & ml_experimental -> PostgreSQL + MLflow + Dashboard`) on GitHub Actions. `benchmark_serving.py` measures single-node component and full-path latency (`p50`/`p95`/`p99`), throughput (`rps`), error rate, cache hit rate, freshness, and shadow overhead after warm-up; multi-host distributed throughput and cloud infrastructure remain outside this phase.

### Dataset choice

IEEE-CIS offers relative transaction time and richer anonymized features, but the Kaggle competition has separate access terms prohibiting unauthenticated automated acquisition. PaySim provides simulated mobile-money steps and entities (CC BY 4.0), so it cannot establish real-transaction performance. The ULB/Worldline release provides actual transaction amounts, elapsed time, and fraud labels, an anonymously downloadable mirror, and attributed Database Contents License 1.0 terms. It lacks account and merchant identifiers and label receipt times. Public access alone was not used as evidence of an open license.

Sources: https://www.kaggle.com/c/ieee-fraud-detection/rules · https://www.kaggle.com/datasets/ealaxi/paysim1 · https://www.kaggle.com/datasets/mlg-ulb/creditcardfraud · https://github.com/tensorflow/datasets/issues/1749 · https://opendatacommons.org/licenses/dbcl/1-0/
