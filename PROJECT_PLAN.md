# Authoritative implementation roadmap

The owner’s December 6 realignment takes precedence over earlier checkpoint numbering. The immediate sequence is B1, B2, B3. Prior approval permits execution. Successful execution determines completion.

**Distributed data engineering foundation: verified on the single-node Linux acceptance profile.** B1, B2 and B3 passed. **Data science, offline ML evaluation, and orchestration/MLOps foundation (C1 Airflow, C2 dbt, C3 MLflow): implemented and verified locally and on GitHub Actions (`1d246a3`, 8/8 workflows green).** Next milestone: online ML serving integration and cloud/deployment infrastructure (Kubernetes, Terraform, AWS).

| Requirement | Classification | Evidence or acceptance gate |
|---|---|---|
| Local contract, deterministic simulator, validation, HTTP API, SQLite decisions, idempotency | Implemented and verified | Existing API and concurrency tests, recorded TCP run |
| Synthetic anomaly generation, local raw landing, quarantine, import, daily backfill | Implemented and verified | Local regression tests and recorded source-digest audit |
| Local decision history, versioned rules, counterfactuals, confirmations | Implemented and verified | Replay and registry lifecycle regression tests |
| Nine-screen website and local scenario controls | Implemented and verified | Prior browser acceptance on all routes |
| Distributed telemetry exports and collectors | Implemented but unverified | Kafka and Delta collectors require live services |
| Original Phase 2 Kafka-backed MVP | Implemented and verified | B1 real Kafka acceptance and local HTTP regressions passed |
| B1 KRaft broker, producer, consumer, retry, offsets and dead letters | Implemented and verified | GitHub Linux B1 run 47633255413 |
| B1 runtime acceptance | Implemented and verified | GitHub Linux runner passed; local Docker still unverified |
| B2 batch and Structured Streaming, event time, watermark, deduplication, windows, behavioural features and recovery | Implemented and verified | Linux run 47633900219 passed Kafka input, watermark rejection, feature and finalized-window assertions, checkpoint restart and SQLite parity |
| B3 Bronze provenance, canonical Silver, Gold aggregates, late labels, idempotent backfill and quality checks | Implemented and verified | B3 run 47635631019 verified seven real Delta tables, recovery, historical correctness and dashboard counts |
| External data audit, EDA, statistics, feature engineering, model training and evaluation | Implemented and verified | SHA-256-pinned ULB dataset (`external` causal Time+Amount & `external-pca` ablation), synthetic `fixture`, and Delta `gold` verified; hypothesis tests, chronological tuning/calibration/PR-thresholding, baselines (`Amount rule`, `Empirical baseline`), LR/XGBoost/LightGBM, error/cohort analysis, model cards, and dashboard display |
| Point-in-time ML replay, experiment tracking, trained-model registry, promotion and rollback | Implemented and verified (offline registry) | C3 MLflow 2.20.3 SQLite tracking, PyFunc artifact verification, pre-defined promotion gate (rejecting unqualified `external`, promoting qualifying `fixture`), PSI/delayed-outcome drift monitoring without auto-promotion, and rollback (`mlops/`, `verify_mlflow.py`, `.github/workflows/mlflow.yml`); live online ML serving replacement remains gated for next milestone |
| C2 dbt Core analytics engineering (staging, intermediate, marts, tests, lineage, docs) | Implemented and verified | `dbt-core` 1.12.8 + `dbt-duckdb` 1.11.1 reading B3 Delta tables via `delta_scan` (`dbt_aegis/`, `verify_dbt.py`, `.github/workflows/dbt.yml`); 15 models, 53 tests, incremental marts, lineage, and reference parity |
| Orchestration and distributed backfills | Implemented and verified | Apache Airflow 2.10.4 (`airflow_dags/aegis_dags.py`) orchestrating ingestion/quality/medallion, parameterized idempotent backfills with retry recovery, and offline ML/drift gating (`verify_airflow.py`, `.github/workflows/airflow.yml`); single-node SQLite `SequentialExecutor` |
| Observability and service reliability | Partially implemented | Local HTTP/process measurements, regression tests and SQLite rollback probe; distributed recovery outstanding |
| Benchmarking, scaling and cost analysis | Partially implemented | Local HTTP concurrency measurements; multi-host scale and cloud cost unverified |
| Deployment, Kubernetes, Terraform, AWS, production CI/CD | Not implemented | Existing local acceptance workflows cover only part of CI; deployment deferred |
| Final technical report, reproducible distributed demo and delivery evidence | Partially implemented | Local documentation and demo available; final delivery follows acceptance |
