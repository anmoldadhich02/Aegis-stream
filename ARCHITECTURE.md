# Execution boundaries

The verified local path is simulator → FastAPI → validated Transaction → versioned USD amount rule → SQLite decisions. The React dashboard reads that API. The separate local raw landing and SQLite import retain input digests and quarantine rejected lines.

B1 introduces an optional, single-node KRaft broker with a persistent volume, 384 MiB maximum JVM heap and 1 GiB container limit. Docker supplies the broker JVM. The Python producer reuses the scenario generator and publishes payments and delayed-label envelopes to separate Kafka topics. A manual-offset consumer validates payment bytes and calls the existing idempotent HTTP sink. Invalid input and permanent payload conflicts go to the dead-letter topic with original bytes and source coordinates. Kafka acknowledges the dead letter before the consumer commits. On transient HTTP failure the consumer retries with backoff and exits without committing on exhaustion. Restart with the same group. A crash between sink acknowledgement and offset commit can replay delivery; the payment store deduplicates event IDs. Dead letters use a stable source-coordinate key and may repeat after a crash.

B2 consumes Kafka in Spark with event-time state and persistent checkpoints. B3 will persist Delta transaction logs and materialize Bronze, Silver and Gold. Dashboard exports and local SQLite tables supply no execution evidence for those paths. The local rule registry tracks amount thresholds. A trained-model registry is a later component.


## B2 processing path

B2 uses Python 3.11.11, Temurin 17.0.12+7, PySpark 3.5.5 and the matching Scala 2.12 Kafka SQL connector. The optional requirements-spark.txt isolates dependencies from the application. Verified in GitHub Actions run 47633900219. The Linux workflow runs the real Spark engine with two local execution threads and the Compose KRaft broker. Multi-host execution is outside this acceptance test.

spark_pipeline.py reads the payment topic with Kafka partition and offset, applies the existing transaction contract, and deduplicates IDs within a ten-minute event-time watermark. The append-only Parquet file sink and Spark checkpoint track committed microbatches. A second independently checkpointed query emits finalized five-minute per-account windows. Both queries drain available input and can resume against the same topic and directories. Deduplication is bounded by the watermark. Behavioural features use a trailing day of strictly earlier event times and earlier offsets on the same partition. This uses the B1 single-partition/keyed-account contract. These are batch features for accepted events. Future-dated events and payments received later cannot contribute to an earlier payment's history.

Set AEGIS_SPARK_PROGRESS to the generated progress.json to display the engine's batch IDs, query IDs, event-time watermarks, input counts and dropped-late counts in the existing engineering screen. These counters are per query. The streaming payment input and downstream file input should not be added together.
