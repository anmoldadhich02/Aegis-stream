"""Drain available Kafka data and resume from the same durable query checkpoints."""
import argparse
import json
import os
from pathlib import Path

from pyspark.sql import SparkSession, functions as F, types as T

from events import Transaction
from pydantic import ValidationError

PAYMENT = T.StructType([
    T.StructField("event_id", T.StringType()),
    T.StructField("account_id", T.StringType()),
    T.StructField("occurred_at", T.TimestampType()),
    T.StructField("amount_minor", T.LongType()),
])


@F.udf(PAYMENT)
def parse_payment(raw):
    try:
        event = Transaction.model_validate_json(raw or b"")
    except ValidationError:
        return None
    return str(event.event_id), event.account_id, event.occurred_at, event.amount_minor


def drain(frame, root, name):
    query = (frame.writeStream.format("parquet").outputMode("append")
             .option("path", str(root/name))
             .option("checkpointLocation", str(root/"checkpoints"/name))
             .trigger(availableNow=True).start())
    query.awaitTermination()
    metrics = []
    for progress in query.recentProgress:
        states = progress.get("stateOperators", [])
        metrics.append({"Query":name, "Query ID":str(query.id), "Batch":progress["batchId"],
                        "Observed UTC":progress["timestamp"], "Input rows":progress["numInputRows"],
                        "Watermark":progress.get("eventTime",{}).get("watermark"),
                        "Dropped by watermark":sum(s["numRowsDroppedByWatermark"] for s in states)})
    return metrics


def run(spark, broker, topic, root):
    root = Path(root).resolve()
    raw = (spark.readStream.format("kafka").option("kafka.bootstrap.servers",broker)
           .option("subscribe",topic).option("startingOffsets","earliest").load())
    parsed = raw.select("partition","offset",parse_payment("value").alias("event")).where("event IS NOT NULL")
    events = (parsed.select("partition","offset","event.*").withWatermark("occurred_at","10 minutes")
              .dropDuplicatesWithinWatermark(["event_id"]))
    metrics = drain(events,root,"payments")
    canonical = spark.readStream.schema(events.schema).parquet(str(root/"payments"))
    windows = (canonical.withWatermark("occurred_at","10 minutes")
               .groupBy(F.window("occurred_at","5 minutes"),"account_id")
               .agg(F.count("*").alias("payments"),F.sum("amount_minor").alias("amount_minor")))
    metrics.extend(drain(windows,root,"windows"))
    if metrics:
        temp = root/"progress.tmp"
        temp.write_text(json.dumps(metrics))
        os.replace(temp,root/"progress.json")
    return metrics


def features(payments):
    current, previous = payments.alias("c"), payments.alias("p")
    # B1 uses one partition. Offset bounds enforce knowledge at ingestion;
    # a delayed historical payment cannot revise an earlier decision.
    prior = ((F.col("c.account_id")==F.col("p.account_id")) &
             (F.col("p.partition")==F.col("c.partition")) &
             (F.col("p.offset")<F.col("c.offset")) &
             (F.col("p.occurred_at")<F.col("c.occurred_at")) &
             (F.col("p.occurred_at")>=F.col("c.occurred_at")-F.expr("INTERVAL 1 DAY")))
    return (current.join(previous,prior,"left").groupBy("c.event_id")
            .agg(F.count("p.event_id").alias("prior_count"),
                 F.coalesce(F.sum("p.amount_minor"),F.lit(0)).alias("prior_amount_minor")))


def session():
    return (SparkSession.builder.appName("AegisStream-B2")
            .config("spark.sql.session.timeZone","UTC").getOrCreate())


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("root",type=Path)
    parser.add_argument("--broker",default="127.0.0.1:19092")
    parser.add_argument("--topic",default="aegis.payments")
    args = parser.parse_args()
    spark = session()
    try:
        run(spark,args.broker,args.topic,args.root)
        payments = spark.read.parquet(str(args.root/"payments"))
        features(payments).write.mode("overwrite").parquet(str(args.root/"features"))
    finally:
        spark.stop()
