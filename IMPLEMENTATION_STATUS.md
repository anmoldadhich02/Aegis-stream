# AegisStream implementation status

## D1–D5 Online serving integration, Redis, PostgreSQL & benchmarks — verified locally and on GitHub Actions

- **Full-suite CI verification across all 12 workflows (`b815667`, 12/12 green) and D5 benchmark (`a174df8`, `48033492029` green):**
  - [D4 end-to-end serving integration acceptance run 48032689718](https://github.com/anmoldadhich02/Aegis-stream/actions/runs/48032689718) (`b815667`): **Success** (`3m 17s`). *(Note: earlier run `48033492390` hit a transient Spark Maven Central `not found]` flake; `.github/workflows/serving_e2e.yml` now retries `spark-submit` package resolution once.)*
  - [D5 serving latency benchmark run 48033492029](https://github.com/anmoldadhich02/Aegis-stream/actions/runs/48033492029) (`a174df8`): **Success** (`1m 37s`).
  - [D3 online ML inference acceptance run 48032689546](https://github.com/anmoldadhich02/Aegis-stream/actions/runs/48032689546) (`b815667`): **Success** (`1m 36s`).
  - [D2 Redis online feature store acceptance run 48032689624](https://github.com/anmoldadhich02/Aegis-stream/actions/runs/48032689624) (`b815667`): **Success** (`56s`).
  - [D1 PostgreSQL persistence acceptance run 48032689620](https://github.com/anmoldadhich02/Aegis-stream/actions/runs/48032689620) (`b815667`): **Success** (`59s`).
  - Also verified green on `b815667`: `B1` (`48032689454`, `51s`), `B2` (`48032689455`, `1m 27s`), `B3` (`48032689619`, `2m 28s`), `C1` (`48032689273`, `1m 56s`), `C2` (`48032689444`, `1m 16s`), `C3` (`48032689492`, `1m 54s`), `Offline ML` (`48032689540`, `2m 38s`), and `Local acceptance` (`48032689395`, `55s`).

- **D1 PostgreSQL (`db/`, `alembic/`, `verify_postgres.py`, `.github/workflows/postgres.yml`):**
  - Alembic migrations (`0001_initial_schema`, `0002_shadow_and_telemetry`), `SQLAlchemyStore` (`QueuePool`, parameterized queries, parent `TransactionRecord` flush before child FK writes, SQLite `PRAGMA foreign_keys=ON`), concurrent 8-thread duplicate race recovery, rollback safety, PostgreSQL `16-alpine` container restart persistence, and idempotent SQLite→PostgreSQL migration parity verified (`POSTGRES_VERIFIED`).
- **D2 Redis Feature Store (`feature_store.py`, `spark_pipeline.sync_features_to_redis`, `verify_redis.py`, `.github/workflows/redis.yml`):**
  - Live `redis:7.4-alpine` (`--appendonly yes --appendfsync everysec`) verified `1h`/`24h`/`7d` causal rolling windows, future-leakage exclusion, Lua atomic deduplication & monotonic `(occurred_ms, kafka_offset)` stale/out-of-order rejection, TTL expiry (`ttl_seconds=2`), `feature_processing_delay_ms` vs `redis_read_ms` separation, AOF restart recovery (`>1.2s` flush wait), and graceful API degradation on Redis outage.
- **D3 Online ML Inference (`mlops/serving.py`, `api.py`, `verify_online_ml.py`, `.github/workflows/online_ml.yml`):**
  - Enforced explicit `rule` default vs `ml_experimental` synthetic-only mode; rejected `external` and off-contract candidates; verified SHA-256 artifact corruption blocking (`ArtifactIntegrityError`), schema validation (`SchemaValidationError`), timeout fallback (`MODEL_TIMEOUT_FALLBACK`), missing/stale Redis fallback, live XGBoost inference + replay lineage after switching versions, and champion rollback.
- **D4 End-to-End Integration (`verify_e2e_serving.py`, `delta_pipeline.py`, `.github/workflows/serving_e2e.yml`):**
  - Verified full flow in one run: Kafka deliveries → Spark/Delta Medallion (`bronze`, `payments`, `labels`, `quarantine`, `daily`, `hourly`, `training`) → `sync_features_to_redis` → FastAPI `rule` + isolated `shadow_mode` (`shadow_predictions` in Postgres, resilient to Redis outage) → `ml_experimental` + replay/rollback → PostgreSQL + `/console` UI telemetry (`dist/app.js` `158.7kb`).
- **D5 Controlled Single-Node Benchmarks (`benchmark_serving.py`, `benchmarks/d5_local_baseline.json`, `benchmarks/d5_ci_linux_48033492029.json`):**
  - Measured on `150` requests after `25` warm-up passes (single-node in-process `TestClient` + Docker Compose stores; NOT multi-host distributed throughput):

| Scenario | Environment | p50 (ms) | p95 (ms) | p99 (ms) | RPS | Error Rate | Cache Hit Rate |
|---|---|---:|---:|---:|---:|---:|---:|
| `rule_sqlite` | Apple Silicon `arm64` macOS | `2.5774` | `4.3522` | `5.1265` | `352.32` | `0.0` | `—` |
| `ml_predict_isolated` (`XGBoost`) | Apple Silicon `arm64` macOS | `1.5418` | `4.8258` | `6.7428` | `477.81` | `0.0` | `—` |
| `ml_predict_isolated` (`XGBoost`) | Linux `ubuntu-24.04` (`48033492029`) | `1.1629` | `1.3858` | `1.5227` | `840.48` | `0.0` | `—` |
| `redis_feature_read_hit` | Linux `ubuntu-24.04` Redis `7.4` | `0.105` | `0.1397` | `0.1516` | `8534.16` | `0.0` | `1.0` |
| `rule_postgres_redis` | Linux `ubuntu-24.04` PG16 + Redis | `5.455` | `5.8996` | `6.0215` | `181.18` | `0.0` | `1.0` |
| `ml_experimental_postgres_redis` | Linux `ubuntu-24.04` PG16 + Redis + XGB | `7.4075` | `7.5683` | `7.6774` | `135.51` | `0.0` | `1.0` |
| `rule_shadow_postgres_redis` | Linux `ubuntu-24.04` PG16 + Redis + Shadow XGB | `8.3843` | `8.8353` | `10.8963` | `119.89` | `0.0` | `1.0` |
| `concurrent_4w_ml_postgres_redis` | Linux `ubuntu-24.04` (4 worker threads) | `31.6215` | `39.0437` | `44.9988` | `122.83` | `0.0` | `1.0` |

## C3 MLflow tracking, model registry, and drift monitoring — verified locally and on GitHub Actions

- **GitHub Actions acceptance on `1d246a3` (all 8 workflows green):**
  - [C3 MLflow MLOps acceptance run 47790406406](https://github.com/anmoldadhich02/Aegis-stream/actions/runs/47790406406): **Success** (`1m 51s`).
  - [C2 dbt analytics acceptance run 47790406375](https://github.com/anmoldadhich02/Aegis-stream/actions/runs/47790406375): **Success** (`1m 4s`).
  - [C1 Airflow orchestration acceptance run 47790406413](https://github.com/anmoldadhich02/Aegis-stream/actions/runs/47790406413): **Success** (`2m 6s`).
  - [Offline ML acceptance run 47790406395](https://github.com/anmoldadhich02/Aegis-stream/actions/runs/47790406395): **Success** (`2m 33s`).
  - [Local workflow acceptance run 47790406564](https://github.com/anmoldadhich02/Aegis-stream/actions/runs/47790406564): **Success** (`42s`).
  - [B1 live Kafka acceptance run 47790406415](https://github.com/anmoldadhich02/Aegis-stream/actions/runs/47790406415): **Success** (`50s`).
  - [B2 Kafka to PySpark acceptance run 47790406452](https://github.com/anmoldadhich02/Aegis-stream/actions/runs/47790406452): **Success** (`1m 31s`).
  - [B3 Kafka to Delta Lake acceptance run 47790406302](https://github.com/anmoldadhich02/Aegis-stream/actions/runs/47790406302): **Success** (`2m 22s`).

- **Stack:** Isolated `mlflow==2.20.3` + `sqlalchemy==2.0.36` + `requirements-ml.txt` (`requirements-mlflow.txt`) using local SQLite tracking/registry (`mlflow.db`) and `AegisCalibratedModel` PyFunc packaging.
- **Modules (`mlops/tracking.py`, `mlops/monitoring.py`, `verify_mlflow.py`, `.github/workflows/mlflow.yml`):**
  - Pre-defined `PROMOTION_CRITERIA` (`precision >= 0.25`, `recall >= 0.40`, `average_precision >= 0.15`, `ece <= 0.05`, `cost_units < baseline`, live-schema compatibility, SHA-256 + PyFunc parity).
  - **Local acceptance (`verify_mlflow.py`):**
    - Logged `external` (`Time+Amount`) experiment -> verified candidate rejection (`version 1`, `gate_status="rejected"`, no `champion` alias).
    - Logged `fixture` baseline -> verified PyFunc reload prediction parity -> promoted `version 2` to `champion`.
    - Simulated feature/score drift (`max_feature_psi = 5.5993`) and degraded delayed outcomes -> verified drift alert triggered retraining (`version 3`) with `auto_promoted=False` (`champion` stayed `version 2`).
    - Promoted challenger `version 4`, executed `rollback_champion` restoring `champion` to `version 2`, exported `mlflow-status.json` (`4` experiments, `4` versions, drift & lifecycle history), verified `/console` parity, and verified live `/transactions` remained on deterministic `usd-amount-v1`.
- **Regression suite:** `23 passed, 1 warning` across `.venv-mlflow`, `.venv`, and host Python 3.14; dashboard bundle rebuilt (`dist/app.js` `157.5kb`).

## C2 dbt Core analytics engineering — verified locally and on GitHub Actions

- **GitHub Actions acceptance on `8fd0933`:**
  - [C2 dbt analytics acceptance run 47788729524](https://github.com/anmoldadhich02/Aegis-stream/actions/runs/47788729524): **Success** (`1m 2s`).
  - [Local workflow acceptance run 47788729503](https://github.com/anmoldadhich02/Aegis-stream/actions/runs/47788729503): **Success** (`42s`).
  - [B1 live Kafka acceptance run 47788729425](https://github.com/anmoldadhich02/Aegis-stream/actions/runs/47788729425): **Success** (`48s`).
  - [C1 Airflow orchestration acceptance run 47788729420](https://github.com/anmoldadhich02/Aegis-stream/actions/runs/47788729420): **Success** (`2m 1s`).
  - [Offline ML acceptance run 47788729419](https://github.com/anmoldadhich02/Aegis-stream/actions/runs/47788729419): **Success** (`2m 32s`).
  - [B3 Kafka to Delta Lake acceptance run 47788729384](https://github.com/anmoldadhich02/Aegis-stream/actions/runs/47788729384): **Success** (`2m 33s`).
  - [B2 Kafka to PySpark acceptance run 47788729375](https://github.com/anmoldadhich02/Aegis-stream/actions/runs/47788729375): **Success** (`1m 48s`).

- **Stack:** Isolated `dbt-core==1.12.8`, `dbt-duckdb==1.11.1`, `duckdb==2.0.1` (`delta` + `json` extensions), `deltalake==0.25.5` (`requirements-dbt.txt`) querying B3-schema Delta Lake tables directly via `delta_scan`.
- **Models & tests (`dbt_aegis/`):** 15 models (`6` staging, `2` intermediate, `7` marts including incremental `fct_transactions` and `mart_daily_metrics`) and `53` schema/singular SQL tests (`unique`, `not_null`, `accepted_values`, `relationships`, `assert_unknown_not_counted_as_legitimate`, `assert_incremental_daily_matches_facts`, `assert_immutable_original_decisions`).
- **Local acceptance (`verify_dbt.py`):**
  - Executed two-phase `dbt build` across initial Delta tables (`3` payments, `1` unknown) and an incremental append + delayed confirmation update (`4` payments, `e3` resolved from unknown to confirmed fraud) followed by `dbt docs generate` (`manifest.json`, `catalog.json`).
  - `DBT_VERIFIED`: `15` models built (`success`), `53` tests passed (`0` failures), `15` lineage nodes, exact DuckDB parity verified against independent Python reference calculations (`daily_rows`, `mart_account_risk_summary`, `mart_fraud_confirmations`, `mart_data_quality`, `mart_model_evaluation_history`), and `AEGIS_DBT_STATUS` `/console` adapter verified.
- **Regression suite:** `22 passed, 1 warning` across `.venv-dbt`, `.venv`, and host Python 3.14; dashboard bundle rebuilt (`dist/app.js` `157.3kb`).

## C1 Apache Airflow orchestration — verified locally and on GitHub Actions

- **GitHub Actions acceptance on `a2521c1`:**
  - [C1 Airflow orchestration acceptance run 47786943911](https://github.com/anmoldadhich02/Aegis-stream/actions/runs/47786943911): **Success** (`1m 53s`).
  - [Offline ML acceptance run 47786943840](https://github.com/anmoldadhich02/Aegis-stream/actions/runs/47786943840): **Success** (`3m 13s`).
  - [B3 Kafka to Delta Lake acceptance run 47786943770](https://github.com/anmoldadhich02/Aegis-stream/actions/runs/47786943770): **Success** (`2m 46s`).
  - [B1 live Kafka acceptance run 47786943735](https://github.com/anmoldadhich02/Aegis-stream/actions/runs/47786943735): **Success** (`50s`).
  - [B2 Kafka to PySpark acceptance run 47786943733](https://github.com/anmoldadhich02/Aegis-stream/actions/runs/47786943733): **Success** (`1m 36s`).
  - [Local workflow acceptance run 47786943693](https://github.com/anmoldadhich02/Aegis-stream/actions/runs/47786943693): **Success** (`47s`).

- **Environment & DAGs:** Isolated `apache-airflow==2.10.4` (Python 3.11.4, SQLite metadata DB, `SequentialExecutor`, `AIRFLOW__CORE__LOAD_EXAMPLES=False`) invoking existing pipeline components via `AEGIS_PYTHON=.venv/bin/python`.
- **DAGs implemented (`airflow_dags/aegis_dags.py`, `airflow_dags/tasks.py`):** `aegis_ingestion_medallion`, `aegis_historical_backfill`, and `aegis_ml_offline_pipeline`.
- **Local acceptance (`verify_airflow.py`):**
  - `DagBag` loaded all 3 DAGs with zero import errors.
  - `aegis_ingestion_medallion` (`as_of=2026-01-02T00:00:00Z`) landed SHA-256 JSONL, passed quality audit, imported `94` Silver payments and `7` quarantined rows, recorded `94` immutable API decisions with `0` confirmations before label maturity, and rebuilt `daily_metrics`.
  - `aegis_historical_backfill` (`airflow dags backfill -s 2026-01-01 -e 2026-01-01 --reset-dagruns --yes`, `as_of=2026-01-04T00:00:00Z`) injected a transient failure in `reconcile_window_labels`, verified automatic Airflow retry recovery (`try_number == 2`, `state == 'success'`), reconciled `94` mature confirmations (skipping 6 orphan confirmations for quarantined deliveries) without altering original decisions, and confirmed identical outputs across a repeated backfill.
  - `aegis_ml_offline_pipeline` (`source="fixture"`) verified causal feature invariants, trained/evaluated models, produced `drift_status.json` with `promotion_approved=False`, and exported `3` DAG runs and `15` task instances to `airflow-status.json` verified through FastAPI `/console`.
- **Regression suite:** `21 passed, 1 warning` on both `.venv` (Python 3.11.4) and host Python 3.14; dashboard bundle rebuilt (`dist/app.js` `157.2kb`).
- **Scope note:** Local/CI acceptance uses single-node SQLite `SequentialExecutor`; distributed multi-worker Celery/Kubernetes executors remain outside C1 scope.

## Data science and offline ML evaluation — verified locally and on GitHub Actions

### Recovered Codex baseline (`25a28aaee4fa5ccee2bd8d89dc74c64efb70cfbc`)
- GitHub Actions workflow [Offline ML acceptance run 47668876847](https://github.com/anmoldadhich02/Aegis-stream/actions/runs/47668876847) (`evaluation` job `146143077405`) succeeded on `ubuntu-24.04` and uploaded artifact `offline-evaluation-25a28aaee4fa5ccee2bd8d89dc74c64efb70cfbc` (`253,813` bytes, `sha256:a785b6226811f33138a9d4250e9feee5821003916a526e4ba7b64d577119b138`). GitHub returned HTTP 403 / required login for raw log/artifact downloads from an unauthenticated session.
- Reproduced `25a28aa` locally in an isolated Python 3.11.4 `.venv` (`requirements-ml.txt`, `DYLD_LIBRARY_PATH=.venv/lib/python3.11/site-packages/sklearn/.dylibs` for macOS OpenMP). Pre-change `pytest -q` passed `19/19`.
- **Root-cause diagnosis of zero precision/recall on `external` in `25a28aa`:**
  1. Using only 3 features (`log_amount`, `phase_sin`, `phase_cos`) on ULB (`train` 168,396 rows / 342 frauds; `val` 54,570 rows / 55 frauds; `test` 56,746 rows / 74 frauds) produced weak separation (`Logistic regression` `PR-AUC = 0.00122`, `ROC-AUC = 0.4976`; `XGBoost` `PR-AUC = 0.00302`, `ROC-AUC = 0.7006`).
  2. Under `5 * FP + 100 * FN`, alerting only beats predicting all-negative when precision exceeds `5 / 105 = 4.76%`. Because conditional fraud probabilities with only 3 features stayed in `[0.0005, 0.0035]`, the Bayes-optimal threshold collapsed to `1.0000000000000002` (`P=0, R=0, F1=0`).
  3. Splitting the 55-fraud `val` window into three thirds left only 8 frauds in `val_tune`, and a coarse 201-quantile grid skipped the top 0.5% score tail. Ties at `validation_cost = 2200` selected `Logistic regression` by dictionary order despite lower `AP` and `ROC-AUC` than `XGBoost`.

### Completed offline ML milestone (`3fc561b58704cd2b011c1c89dca314dcf10032bb`)
- **Feature engineering (`decision-features-v2`):** Added strictly causal decision-time features (`phase_sin2`, `phase_cos2`, `is_zero_amount`, `is_small_amount`, `is_round_amount`, `cents_fraction`, and `closed="left"` trailing `global_tx_5m`, `global_tx_1h`, `global_amt_ratio_1h`), verified prefix-causal and label-independent.
- **Baselines, models, validation & calibration:** Added `EmpiricalAmountPhaseBaseline`, `LightGBM 4.5.0`, expanding chronological inner folds inside `train` for hyperparameter/class-weight tuning, 50/50 chronological `val_cal`/`val_policy` splits, exact `precision_recall_curve` operating points (`cost_optimal`, `f1_optimal`, `capacity_1pct`, `fpr_1pct`), AP/Brier tie-breaking, ECE, Brier Skill Score, cohort/error analysis, hypothesis tests (Mann-Whitney U, micro-amount chi-square, phase-cos chi-square, train-vs-val KS drift), strict RFC 8259 JSON sanitization, end-to-end Gold Delta `train`/`evaluate` verification, and enriched Machine Learning Console rendering in `dashboard/index.jsx` (bundle rebuilt: `dist/app.js` `157.1kb`).
- **Observed local evaluation results (strictly offline; NOT promoted to live scoring):**

| Run / Mode | Selected Model | Best ML PR-AUC | Best ML ROC-AUC | Cost-Opt P / R / F1 | Top-1% Cap P / R / F1 | Recall@1%FPR | Cost Units (vs Amount Rule) |
|---|---|---:|---:|---|---|---:|---:|
| `external` (`Time+Amount`, causal) | `Logistic regression` | `0.0045` (LR) | `0.7118` (LGBM) | `0.000 / 0.000 / 0.000` (LR) | `0.023 / 0.041 / 0.030` (LR) | `0.243` (Emp), `0.041` (LR) | `7,405` (LR) / `7,400` (XGB/LGBM/Emp) vs `9,860` |
| `external-pca` (`+ V1–V28` ablation) | `XGBoost` | `0.7711` (LGBM) | `0.9830` (XGB) | `0.671 / 0.770 / 0.717` (XGB) | `0.151 / 0.865 / 0.257` (XGB) | `0.865` (LR/XGB/LGBM) | `1,840` (XGB) / `1,680` (LR) vs `9,860` |
| `fixture` (Synthetic 24h account) | `XGBoost` | `0.2907` (LGBM) | `0.7786` (Emp) | `0.339 / 0.559 / 0.422` (XGB) | `0.375 / 0.044 / 0.079` (XGB) | `0.294` (Emp), `0.044` (XGB) | `3,370` (XGB) / `3,095` (Emp) vs `6,045` |

- **Scientific conclusion:** `external` (`Time + Amount` only) achieves real ranking lift (`ROC-AUC 0.7118`, LR top-1% precision `2.3%` vs `0.13%` base rate, `micro_amount_test` `p = 6.9e-30`), yet still alerts `0` rows under `5:100` cost minimization because without entity/behavioral features (`account_id` or `V1–V28`) no region clears the `4.76%` precision floor. The `external-pca` ablation (`PR-AUC 0.7711`, `ROC-AUC 0.9830`, `81.3%` cost reduction) proves the pipeline performs strongly when behavioral coordinates exist, while remaining off-contract due to unknown PCA fit provenance.
- **Local checks passed:** `.venv/bin/python -m pytest -q` (`20 passed`), `python3 -m pytest -q` (`20 passed`), `offline_ml.verify` (`ML_VERIFIED`), `offline_ml.verify_gold` (`ML_GOLD_VERIFIED` including 600-row Gold Delta train/evaluate), and FastAPI `/console` + built HTML check.
- **GitHub Actions acceptance on `3fc561b`:**
  - [Offline ML acceptance run 47780987942](https://github.com/anmoldadhich02/Aegis-stream/actions/runs/47780987942): **Success** (`3m 23s`), uploaded artifact `offline-evaluation-3fc561b58704cd2b011c1c89dca314dcf10032bb` (`708 KB`, `sha256:1ea91cb0edf8cd7db049318ad527c127353e0b6903be095eab3d4b8d40c4e7db`).
  - [Local workflow acceptance run 47780988035](https://github.com/anmoldadhich02/Aegis-stream/actions/runs/47780988035): **Success** (`49s`, pytest + Playwright dashboard build/browser verification).
  - [B1 live Kafka acceptance run 47780988055](https://github.com/anmoldadhich02/Aegis-stream/actions/runs/47780988055): **Success** (`53s`).
  - [B2 Kafka to PySpark acceptance run 47780988333](https://github.com/anmoldadhich02/Aegis-stream/actions/runs/47780988333): **Success** (`1m 37s`).
  - [B3 Kafka to Delta Lake acceptance run 47780988172](https://github.com/anmoldadhich02/Aegis-stream/actions/runs/47780988172): **Failed** in step `Delta medallion acceptance` (`not found]` in Spark dependency resolution; B3 pipeline files were unmodified).

## B3 verified — distributed foundation complete on Linux

Tested implementation f03999b33987a0fd7721ce2c4453ef11e1f14a7a. Inspected the [B3 Linux job log](https://github.com/anmoldadhich02/Aegis-stream/actions/runs/47635631019/job/146038008390). The pre/post regression suite reported 19 passed and one warning in 0.51s and 0.53s respectively. The local pre/post regression suite also passed 19/19. The same implementation passed [B1](https://github.com/anmoldadhich02/Aegis-stream/actions/runs/47635631016), [B2](https://github.com/anmoldadhich02/Aegis-stream/actions/runs/47635630961) and the [browser/MVP workflow](https://github.com/anmoldadhich02/Aegis-stream/actions/runs/47635630946).

| Delta table | Rows | Verified version |
|---|---:|---:|
| bronze | 9 | 1 |
| payments | 3 | 2 |
| labels | 2 | 1 |
| quarantine | 3 | 2 |
| daily | 1 | 3 |
| hourly | 2 | 3 |
| training | 3 | 3 |

All nine raw payloads matched the delivered bytes and offsets. The daily reference was 120,700 cents, one review, one confirmed fraud, one confirmed legitimate and one unknown. The earlier Gold version still had two unknowns. The fixture checked a Spark session restart after Bronze capture, a repeated reconciliation, exclusion of later arrivals from account features, an unchanged original decision store, and an expired but valid event retained by Silver. The dashboard API matched time-travel counts at every exported table version. The last completed backfill used Bronze v1.

The acceptance environment used one Kafka broker, one partition per topic, Spark local[2] and single-writer Delta tables. These results cover logical replay and recovery at the tested boundary. Multi-host failure, concurrent writers, large-scale performance and production deployment remain outside this evidence. Stop after B3.

## B1 and B2 verification history

B1 verified on the GitHub Linux runner at c223869415a9eec3e45477efacc57d787b192f61. Independently inspected job 146030430094 in [run 47633255413](https://github.com/anmoldadhich02/Aegis-stream/actions/runs/47633255413). Both regression passes reported 19 passed and one warning. Compose started successfully. The live verifier recorded 106 deliveries, 94 unique accepted payments, 5 valid duplicates, 7 dead letters, 100 labels and committed offsets 40 and 106. Local macOS Docker remains unverified.

[Linux run 47633900219, job 146032459602](https://github.com/anmoldadhich02/Aegis-stream/actions/runs/47633900219/job/146032459602) passed on implementation commit 9c21b7310011208e26f7d6da73cc63d25b4e67f0. The job ran a real Compose Kafka broker and PySpark local[2]. Eight Kafka records yielded five canonical payments: one duplicate, one malformed record and one expired event were excluded. Spark reported one row dropped by watermark. An out-of-order payment within tolerance was retained. The finalized five-minute window contained three payments totalling 24,057 cents. Feature assertions excluded records unavailable at decision time. Restarted streaming queries retained their checkpoint query IDs and the idle restart left sink contents unchanged. Daily count, amount and review count matched the SQLite reference. Regression suite: 19 passed, one warning, before (0.48s) and after (0.47s) on Linux. Local macOS regressions also passed 19/19 before and after; the updated React bundle built.

Acceptance covers one broker, one partition and a two-thread Spark runtime. Recovery covers stopping and reopening streaming queries. Multi-host scheduling and machine-loss failover were outside this gate. B3 has not started.

## Historical B1 environment and reproduction

PROJECT_PLAN.md owns the requirement classifications. Historical entries below record what was known on their respective runs. Reviewed upstream head 1cf0ca0. Paused the scheduled writer and verified its prior run had finished. The existing GitHub workflow runs local Python and browser acceptance; its presence alone establishes no Kafka result.

Development host: macOS 27.2.1, Apple M2, 8 GB RAM, Java 22.0.2 default with Temurin 21.0.8 also installed. Docker Compose v5.1.4 validated the streaming configuration. A clean Python 3.11.4 environment was created. Package-index access timed out. Python 3.14 host regression results before and after B1 preparation: 19 passed, one Starlette test-client deprecation warning on each run. Both B1 scripts passed bytecode compilation.

Docker Compose could not pull or start apache/kafka:3.9.1 because the Docker Desktop socket was absent. Starting Desktop from this environment encountered a permission denial opening its host log. No broker traffic, committed offsets, restart recovery, or live DLQ count observed on this host. B2 and B3 have not started.

### Reproduce B1

On a Docker-enabled host with package access, use Python 3.11 to create a clean virtual environment, install requirements-kafka.txt, run the existing tests, and run docker compose --profile streaming up -d --wait. Start Uvicorn on port 18081 with AEGIS_DB pointing to a **fresh disposable database**. Run python verify_kafka.py in that environment, then rerun pytest. The acceptance harness generates isolated topic names and checks the broker offsets, five duplicate deliveries, seven malformed deliveries, 94 distinct accepted payments and 100 label envelopes. These are expected assertions until a live run passes. The B1 GitHub workflow automates these commands. Stop Compose after the run; keep the volume when testing restarts.

## Earlier evidence


## Checkpoint A — local transaction workflow

The event contract, deterministic simulator, HTTP ingestion adapter, versioned amount rule, SQLite decision store and React dashboard are implemented. Python 3.14.5 and Node 24.13.1 were used for verification. The default development host reported Java 22.0.2 and an unavailable Docker daemon.

- Ten pytest cases passed, including eight simultaneous deliveries of one event, a conflicting replay, validation, rule boundaries and reopening the database.
- The React production bundle compiled. The FastAPI test client fetched the built HTML and JavaScript successfully.
- Twenty synthetic payments through the in-process HTTP client produced 13 allow and 7 review decisions.
- Uvicorn reached application startup, but the execution sandbox denied localhost socket binding. TCP simulator delivery and live browser rendering remain unverified.
- Kafka ingestion, external dataset auditing and subsequent distributed processing remain open. The local adapter and synthetic fixtures are the verified path.

Checkpoint A was approved by the project owner on 2026-12-06. The browser workflow has been published; no GitHub Actions run was visible for its introducing commit during this check.

## Checkpoint B — in progress

The first local historical backfill aggregates UTC payment days from the persisted decisions. It reports payment count, total USD minor units and review count. Rebuilding a window includes late arrivals without counting replays twice. All 11 tests passed, including a two-day integration case covering an offset timestamp and repeated one-day backfills.

Run `python daily_metrics.py aegis.sqlite3 2026-01-01 2026-01-02` after ingesting payments. Output columns are UTC date, payment count, amount in cents and review count. Empty days produce no row. The operation takes a SQLite write lock for the duration of the backfill. The local results can serve as a reference for distributed pipeline parity checks. Kafka, Spark and Delta execution remain pending.

### TCP integration verification

On a Linux host with Python 3.12.16, Uvicorn accepted the real simulator over localhost TCP. All 20 first deliveries returned 201 and all 20 replay deliveries returned 200. The daily backfill reported 20 payments, 1,506,610 USD cents and seven reviews. This run used installed host dependencies. Browser rendering remains unverified. The host lacked pytest, so the earlier eleven-case suite was not rerun here.

The owner approved progression through all remaining checkpoints. Keep reporting actual acceptance results for each phase.

The synthetic scenario generator now emits bursty, duplicate, delayed, out-of-order, malformed and incomplete payment messages, with a mid-run distribution change and separately timestamped synthetic fraud confirmations. Run `python scenarios.py --count 100 --seed 7` to generate 106 payment deliveries and 100 confirmations. Labels become available two days after event time. All 12 local tests passed. These labels are simulated and do not measure real-world fraud detection accuracy.

Checkpoint B received owner approval to proceed. Distributed processing and model evaluation acceptance gates remain open.

## Checkpoint C — historical rule replay

GET /decisions/{event_id}/replay recomputes the version-one amount rule from the stored payment and compares its entire decision with the original. An unavailable rule version returns 409. The 13-test suite passed, including replay agreement, discrepancy reporting, preservation of the original, unknown versions and missing IDs.

The counterfactual endpoint GET /decisions/{event_id}/counterfactual?threshold_minor=100 compares a hypothetical USD amount cutoff with the recorded action. The focused unittest passed using Python 3.12, including below/equal/above boundary cases, missing events, invalid thresholds and unchanged history. This is threshold evaluation only. Model-version comparisons and the distributed gates remain open.

### Synthetic data audit

Run `python scenarios.py --count 100 --seed 7 > sample.jsonl` and `python audit_scenarios.py sample.jsonl --as-of 2026-01-04T00:00:00Z`. The audit hashes the complete input and filters records by availability before joining confirmations. Observed 94 valid unique payments, five valid replays, seven invalid deliveries, six unmatched confirmations and seven positive labels among the 94 matched payments. At the January 2 cutoff none of those confirmations were available. All 15 local tests passed. External dataset validation and model evaluation remain open.

The owner approved the synthetic audit milestone. The audit now evaluates the deployed baseline rule on matched, available labels. For the 94 labelled synthetic payments it reported 4 true positives, 26 false positives, 3 false negatives and 61 true negatives. Precision and recall are undefined when their respective denominators are zero. All 15 tests passed. These results describe the synthetic fixture only.

The owner approved the single-sample baseline evaluation. Running `python compare_baseline.py` on seeds 7, 17 and 27 generated 1,000 synthetic payments per seed, with 946 labelled and valid per sample. Precision ranged from 6.4% to 11.1% and recall from 48.2% to 60.8%. All 15 existing tests passed. This comparison measures variation under the same synthetic generator. External model validation remains outstanding.

### Local raw landing

Run `python land_raw.py sample.jsonl raw/` to preserve original bytes before parsing. The filename is the SHA-256 digest. On a local filesystem supporting hard links, concurrent retries publish a single complete file and verify existing contents. The focused unittest passed with eight deliveries, malformed input bytes and deliberate corruption. Parquet/Delta conversion and distributed execution are still open.

### Local validated payment import

`python import_deliveries.py raw/<sha256>.jsonl silver.db` imports valid synthetic payment envelopes into SQLite, retaining source digest and line number. Identical retries deduplicate, conflicting or malformed rows are quarantined, and confirmations remain in raw storage. The import and its checkpoint commit together only after digest verification. Two focused unittests passed, covering raw landing, replay, conflict quarantine and rollback of a bad-checksum batch. Parquet/Delta and distributed execution remain open.

The owner approved the validated local payment import milestone. All 17 pytest cases passed together on the development host. In a separate seed-7 integration run, 1,000 generated payments went through raw landing and two import attempts. SQLite contained 946 accepted unique payments, 57 rejected deliveries, and one completed file checkpoint after the second attempt. Counts refer to payments and deliveries respectively because the generator also emits retries.

### Browser acceptance

The live React page displayed its empty state, then automatically showed 13 allow and 7 review decisions after 20 HTTP inserts and 20 replays. The browser investigation on event ending 0014 reproduced its recorded review decision and displayed hypothetical allow at USD 2,000. Verified manually in the in-app browser against Uvicorn. The separate Python Playwright runner remains unexecuted on this host. The broader nine-screen product interface remains in progress.

Nine console routes are now available. Browser checks activated all nine navigation links by keyboard and opened every route at 390px width with no document overflow. A 100-payment dev simulation completed with 94 valid payments. The frontend built successfully and all 17 existing tests passed. Start with AEGIS_DEV_SIMULATION=1 to enable loopback experiments. Kafka/lakehouse metrics, versioned calibrated models, outcome-aware replay, registry history, cloud cost and scaling evidence are outstanding. Experiments and request measurements are process-local.


Simulation Centre now exposes five independent scenario switches and records their settings with each benchmark. The default generator retains its original fixture. With every condition disabled, seed 7 produced 100 valid unique payments at 100 distinct event times and 100 confirmations. The dashboard bundle built and all 17 existing tests passed.

### Nine-screen website acceptance

The local dashboard now includes persistent outcomes, scoring measurements, paginated historical selection, two versioned amount rules, a promotion and rollback log, account history, synthetic calibration and drift, quarantine inspection, backfill history, benchmark exports and external measurement collectors. All 19 tests passed and the React production bundle built. In the in-app browser a 100-payment scenario completed with 94 valid payments, the observed overview showed 20 ingested payments and 7 reviews, and Historical Replay revealed the January 3 confirmation. Keyboard activation worked for all nine routes at 390px with no document-level overflow. Local HTTP measurements covered 24 queries each at one, two and four concurrent clients. Kafka and Delta collectors have not run against live services here. Cloud billing, multi-host scaling and independent browser engines remain unverified.
