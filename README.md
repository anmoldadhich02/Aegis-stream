# AegisStream

A local synthetic payment simulator feeds an explainable risk rule. FastAPI records each decision in SQLite and serves the React dashboard. A payment of USD 1,000 or more goes to review. This threshold is a demonstration rule.

## Run locally

From the project root, create and activate a Python virtual environment, then run:

```sh
python -m pip install -r requirements.txt
(cd dashboard && npm ci && npm run build)
python -m pytest -q
python -m uvicorn api:app
```

Open http://127.0.0.1:8000/ and run `python simulate.py --count 20` in another terminal. Repeat the command to replay the same events. The dashboard reads the latest decisions every two seconds. Set AEGIS_DB to choose a different SQLite database.

## Delivery semantics

An immediate SQLite transaction serializes competing writes. A matching replay returns the saved decision. A changed payload with the same ID returns HTTP 409. A client can retry after a lost response. This local adapter uses no message broker. The rules operate exclusively on synthetic USD payments.

### Console data sources

Run the dashboard build and start the API as described above. New decisions record scoring latency. Submit a later outcome with `PUT /decisions/{event_id}/confirmation` using a JSON object with a boolean `fraud` and ISO timestamp `confirmed_at`. Historical Replay uses the selected local time to filter confirmation timestamps. Existing payments with unknown scoring timestamps remain queryable.

Set `AEGIS_SILVER_DB` to the SQLite file produced by import_deliveries.py for import history and quarantined source lines. Running daily_metrics.py against the API database records completed backfills. Simulation runs persist in that database. Each new run compares two amount thresholds and evaluates a smoothed amount-band probability estimator trained on a separate synthetic seed.

For deployment observations set `AEGIS_OPERATIONS_EXPORT` to a local JSON file. Supported keys are **Kafka consumer lag**, **Lakehouse tables**, **Service health**, **Scaling measurements**, **Cost results**, and **Model registry**. Each holds an array of objects with scalar fields. Include collection time, units, and source in the fields. Use actual topic, group, partition and lag measurements for Kafka, table names and measured row counts for lakehouse tables, and dated promotion or rollback events for the registry. Refresh the export atomically. The dashboard reads it on refresh.

Collect observations using `python collect_operations.py operations.json --url http://127.0.0.1:8000/decisions`. This runs 24 requests each at one, two and four concurrent clients. Optional flags include `--hourly-usd` for an estimate at your compute rate, `--kafka BROKER` for consumer-group observations using the installed Kafka CLI, and `--delta TABLE_DIRECTORY` for Delta row counts using deltalake and pyarrow.

For the local registry, `python rule_registry.py aegis.sqlite3 usd-amount-v2` promotes the $1,500 threshold and `python rule_registry.py aegis.sqlite3 rollback` restores the previous version. The ML console displays both events. Every new payment records its serving version, and replay uses the recorded version.

## Offline ML evaluation

Install `requirements-ml.txt` in an isolated Python 3.11 virtual environment and run offline experiments without touching the live scoring service (on macOS without Homebrew `libomp`, set `DYLD_LIBRARY_PATH` to scikit-learn's `.dylibs` folder):

```sh
python -m offline_ml.experiment train external --cache /tmp/aegis-data --output results/external
python -m offline_ml.experiment evaluate external --cache /tmp/aegis-data --output results/external
AEGIS_ML_REPORT="$PWD/results/external/evaluation.json" python -m uvicorn api:app
```

Supported `--source` modes are `external` (ULB/Worldline `Time+Amount` causal features), `external-pca` (off-contract `V1–V28` ablation), `fixture` (seeded synthetic account stream), and `gold` (`--gold /path/to/training --version N`). Outputs include `manifest.json`, `evaluation.json`, `MODEL_CARD.md`, `eda.png`, `evaluation.png`, and versioned `.joblib` artifacts. Experimental models are strictly offline and never auto-promoted to live scoring.

## C1 Apache Airflow orchestration

Install Airflow 2.10.4 in an isolated Python 3.11 virtual environment with Airflow constraints and run the live DAG acceptance harness:

```sh
python3.11 -m venv .venv-airflow
.venv-airflow/bin/pip install -r requirements-airflow.txt --constraint https://raw.githubusercontent.com/apache/airflow/constraints-2.10.4/constraints-3.11.txt
AEGIS_PYTHON="$PWD/.venv/bin/python" .venv-airflow/bin/python verify_airflow.py
```

Set `AEGIS_AIRFLOW_STATUS` to the exported `airflow-status.json` path to surface live DAG run and task-instance history in the Data Engineering Console.

## C2 dbt Core analytics engineering

Install `requirements-dbt.txt` in an isolated Python 3.11 environment to run dbt Core models, tests, and lineage generation directly over Delta Lake tables via DuckDB:

```sh
python3.11 -m venv .venv-dbt
.venv-dbt/bin/pip install -r requirements-dbt.txt
.venv-dbt/bin/python verify_dbt.py
```

Set `AEGIS_DBT_STATUS` to the exported `dbt-status.json` path to surface model runs, test counts, and lineage in the Data Engineering Console.

## C3 MLflow MLOps & drift monitoring

Install `requirements-mlflow.txt` in an isolated Python 3.11 environment and run the MLflow tracking, gate, drift, and rollback acceptance suite:

```sh
python3.11 -m venv .venv-mlflow
.venv-mlflow/bin/pip install -r requirements-mlflow.txt
.venv-mlflow/bin/python verify_mlflow.py
```

Set `AEGIS_MLFLOW_STATUS` to the exported `mlflow-status.json` path to view MLflow experiments, model versions, drift measurements, and promotion/rollback history in the Machine Learning Console. Live scoring remains strictly on deterministic rules (`usd-amount-v1` / `usd-amount-v2`) unless experimental ML synthetic mode is explicitly enabled.

## D1–D5 PostgreSQL, Redis, online ML & benchmarks

Run the optional serving stack (PostgreSQL 16 + Alembic, Redis 7.4 online feature store, and optional synthetic-only MLflow scoring / shadow evaluation) using `requirements-serving.txt` and `compose.yaml`:

```sh
docker compose --profile storage --profile features up -d --wait
python3.11 -m venv .venv-serving
.venv-serving/bin/pip install -r requirements-serving.txt -r requirements-mlflow.txt
AEGIS_DB_URL="postgresql+psycopg://aegis:aegis_dev_password@127.0.0.1:5432/aegis" alembic upgrade head
AEGIS_DB_URL="postgresql+psycopg://aegis:aegis_dev_password@127.0.0.1:5432/aegis" \
AEGIS_REDIS_URL="redis://127.0.0.1:6379/0" \
.venv-serving/bin/python -m uvicorn api:app
```

Verification and controlled benchmark scripts (local SQLite/MLflow fallbacks run when Docker backing services are not attached):

- **D1 PostgreSQL + Alembic + SQLite migration parity:** `.venv-serving/bin/python verify_postgres.py` (migrate legacy SQLite with `python -m db.migrate_sqlite aegis.sqlite3 "$AEGIS_DB_URL"`).
- **D2 Redis online feature store:** `.venv-serving/bin/python verify_redis.py` (and `spark_pipeline.py ROOT --redis-url "$AEGIS_REDIS_URL"`).
- **D3 Experimental synthetic ML serving:** set `AEGIS_SERVING_MODE=ml_experimental` and `AEGIS_MLFLOW_DIR=/path/to/mlflow` (blocks rejected/unverified external models and off-contract PCA artifacts; verified by `verify_online_ml.py`).
- **D4 Shadow evaluation & E2E serving:** set `AEGIS_SHADOW_MODE=1` alongside default `AEGIS_SERVING_MODE=rule` (`GET /models/shadow`; verified across Kafka, PySpark, Delta, Redis, PostgreSQL, MLflow, and Dashboard via `verify_e2e_serving.py`).
- **D5 Controlled single-node benchmarks:** `.venv-serving/bin/python benchmark_serving.py --count 150 --warmup 25 --output benchmarks/d5_local_baseline.json`.
