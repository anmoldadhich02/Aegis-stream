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
