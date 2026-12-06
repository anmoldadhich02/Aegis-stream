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

The optional Python 3.11 environment in requirements-ml.txt reads one of three independent inputs. The external path acquires the ULB/Worldline September 2013 file from TensorFlow’s public mirror. The fixture path generates seeded synthetic observations with 24-hour account history, missing outcomes and four-hour label delay. The Gold path reads the B3 training table at an explicit Delta version and carries its previously computed point-in-time counts and spend into the same pipeline. Three payments in the B3 acceptance fixture are insufficient for model evaluation. Gold requires both classes in every fitting and evaluation window.

Features v1 uses log(1 + amount) and sine/cosine of elapsed daily phase. The external data's phase origin is the first observation. Gold and fixture also use log prior count, log prior spend, and log spending deviation from the prior account mean. Cold-start deviations are missing. Identifiers, future labels, confirmation times, decisions, registry versions and source PCA coordinates are excluded. Training-only median imputation and scaling apply to logistic regression. XGBoost handles missing inputs natively.

Chronological event-time boundaries are at 60% and 80% by row, retaining tied timestamps on one side. Unknown labels and labels maturing after each partition cutoff are excluded. ULB has no confirmation time, so the external run assumes 900 seconds of delay and observes the final partition through its last payment plus 900 seconds. Validation has three ordered subwindows for comparing class weighting, fitting sigmoid calibration and choosing a threshold by simulated cost. Tuning maximizes average precision within each model family. The policy compares both trained candidates and the fixed amount rule using five assumed units per false positive and 100 per missed fraud; ties favor the simpler policy. LightGBM was omitted to avoid adding a second boosted-tree family to a low-dimensional comparison.

Use an isolated environment, install requirements-ml.txt and run both commands from the repository root:

```sh
python -m offline_ml.experiment train external --cache /tmp/aegis-data --output /tmp/aegis-external
python -m offline_ml.experiment evaluate external --cache /tmp/aegis-data --output /tmp/aegis-external
```

Replace external with fixture for the reproducibility check. For a Gold snapshot use gold with --gold /path/to/training --version N for both commands. Each output directory belongs to one source and run. The manifest records the source checksum, splits, missingness, distributions, correlations, hypothesis test, training configuration, versions, seed and artifact digests. Evaluation produces the model comparison, score calibration, amount cohorts, recall intervals, confusion matrices and measured batch inference time per row. Average precision summarizes the precision-recall curve. A binary threshold rule has no probability metrics. For ULB the threshold is 1,000 native amount units; equivalence to the USD serving rule requires currency information the release lacks.

Set AEGIS_ML_REPORT to the absolute path of evaluation.json to display the actual results in the existing ML console. The API reads JSON only. The training environment alone loads trusted local model artifacts. CI uploads plots, reports, model cards and versioned artifacts without raw transaction data.

### Dataset choice

IEEE-CIS offers relative transaction time and richer anonymized features, but the Kaggle competition has separate access terms. PaySim provides simulated mobile-money steps and entities, so it cannot establish real-transaction performance. The ULB release provides actual transaction amounts, elapsed time and fraud labels, an anonymously downloadable mirror and attributed Database Contents License 1.0 terms. It lacks account and merchant identifiers and label receipt times. Public access alone was not used as evidence of an open license.

Sources: https://www.kaggle.com/c/ieee-fraud-detection/rules · https://www.kaggle.com/datasets/ealaxi/paysim1 · https://www.kaggle.com/datasets/mlg-ulb/creditcardfraud · https://github.com/tensorflow/datasets/issues/1749 · https://opendatacommons.org/licenses/dbcl/1-0/
