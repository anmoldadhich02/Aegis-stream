# Authoritative implementation roadmap

The owner’s December 6 realignment takes precedence over earlier checkpoint numbering. The immediate sequence is B1, B2, B3. Prior approval permits execution. Successful execution determines completion.

| Requirement | Classification | Evidence or acceptance gate |
|---|---|---|
| Local contract, deterministic simulator, validation, HTTP API, SQLite decisions, idempotency | Implemented and verified | Existing API and concurrency tests, recorded TCP run |
| Synthetic anomaly generation, local raw landing, quarantine, import, daily backfill | Implemented and verified | Local regression tests and recorded source-digest audit |
| Local decision history, versioned rules, counterfactuals, confirmations | Implemented and verified | Replay and registry lifecycle regression tests |
| Nine-screen website and local scenario controls | Implemented and verified | Prior browser acceptance on all routes |
| Distributed telemetry exports and collectors | Implemented but unverified | Kafka and Delta collectors require live services |
| Original Phase 2 Kafka-backed MVP | Partially implemented | HTTP path works. Live streaming gate outstanding |
| B1 KRaft broker, producer, consumer, retry, offsets and dead letters | Implemented but unverified | Compose and adapter supplied; execute real broker acceptance |
| B1 runtime acceptance | Blocked | See current environment results in IMPLEMENTATION_STATUS.md |
| B2 batch and Structured Streaming, event time, watermark, deduplication, windows, behavioural features and recovery | Not implemented | After B1, run real Spark from Kafka; compare malformed, duplicate, delayed and out-of-order inputs with the local reference |
| B3 Bronze provenance, canonical Silver, Gold aggregates, late labels, idempotent backfill and quality checks | Not implemented | After B2, create, rerun, query and measure actual Delta tables |
| External data audit, EDA, statistics, feature engineering, model training and evaluation | Partially implemented | Synthetic baselines and held-out amount-band evaluation exist; external validation and trained production model outstanding |
| Point-in-time ML replay, experiment tracking, trained-model registry, promotion and rollback | Partially implemented | Local rule replay and synthetic experiments exist. Trained-model lifecycle remains outstanding |
| Orchestration and distributed backfills | Not implemented | Local backfill utility exists |
| Observability and service reliability | Partially implemented | Local HTTP/process measurements, regression tests and SQLite rollback probe; distributed recovery outstanding |
| Benchmarking, scaling and cost analysis | Partially implemented | Local HTTP concurrency measurements; multi-host scale and cloud cost unverified |
| Deployment, Kubernetes, Terraform, AWS, production CI/CD | Not implemented | Existing local acceptance workflows cover only part of CI; deployment deferred |
| Final technical report, reproducible distributed demo and delivery evidence | Partially implemented | Local documentation and demo available; final delivery follows acceptance |
