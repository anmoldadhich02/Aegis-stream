"""Checkpoint raw Kafka deliveries, then reconcile a fixed Bronze snapshot into Delta."""
import argparse
import json
import os
import sqlite3
from contextlib import closing
from datetime import UTC, datetime
from pathlib import Path
from typing import Literal
from uuid import UUID

from delta.tables import DeltaTable
from pydantic import AwareDatetime, BaseModel, ConfigDict, StrictBool, ValidationError
from pyspark.sql import Window, functions as F, types as T

from spark_pipeline import features, parse_payment, session

TABLES = ("bronze","payments","labels","quarantine","daily","hourly","training")


class LabelData(BaseModel):
    model_config = ConfigDict(extra="forbid")
    event_id: UUID
    fraud: StrictBool


class Envelope(BaseModel):
    model_config = ConfigDict(extra="forbid")
    synthetic: Literal[True]
    kind: Literal["confirmation"]
    available_at: AwareDatetime
    data: LabelData


@F.udf(T.StructType([T.StructField("id",T.StringType()),T.StructField("available_at",T.TimestampType()),T.StructField("fraud",T.BooleanType())]))
def parse_label(raw):
    try:
        e = Envelope.model_validate_json(raw or b"")
    except ValidationError:
        return None
    return str(e.data.event_id), e.available_at, e.data.fraud


def capture(spark, root, broker, prefix):
    source = (spark.readStream.format("kafka").option("kafka.bootstrap.servers",broker)
              .option("subscribe",f"{prefix}.payments,{prefix}.labels").option("startingOffsets","earliest").load())
    is_payment = F.col("topic")==prefix+".payments"
    raw = (source.withColumn("schema_id",F.when(is_payment,"payment-v1").otherwise("confirmation-v1"))
           .withColumn("payment",F.when(is_payment,parse_payment("value")))
           .withColumn("label",F.when(~is_payment,parse_label("value")))
           .withColumn("event_id",F.coalesce("payment.event_id","label.id",
                       F.get_json_object(F.col("value").cast("string"),"$.event_id"),
                       F.get_json_object(F.col("value").cast("string"),"$.data.event_id")))
           .withColumn("event_time",F.coalesce("payment.occurred_at","label.available_at"))
           .withColumn("ingested_at",F.current_timestamp()))
    (raw.writeStream.format("delta").option("checkpointLocation",str(root/"capture-checkpoint"))
     .trigger(availableNow=True).start(str(root/"bronze")).awaitTermination())


def latest(spark, path):
    return DeltaTable.forPath(spark,str(path)).history(1).select("version").first()[0]


def merge(spark, path, frame, keys, mutable=False):
    if not DeltaTable.isDeltaTable(spark,str(path)):
        frame.limit(0).write.format("delta").save(str(path))
    joined = DeltaTable.forPath(spark,str(path)).alias("t").merge(
        frame.alias("s"), " AND ".join(f"t.{k}=s.{k}" for k in keys))
    if mutable:
        changed = " OR ".join(f"NOT(t.{k} <=> s.{k})" for k in frame.columns if k not in keys)
        joined = joined.whenMatchedUpdateAll(condition=changed)
    joined.whenNotMatchedInsertAll().execute()


def decisions(spark, db):
    if isinstance(db, str) and db.startswith(("postgresql", "sqlite+")):
        from sqlalchemy import select
        from db.models import DecisionRecord, TransactionRecord
        from db.store import SQLAlchemyStore

        store = SQLAlchemyStore(db)
        with store.Session() as s:
            rows = s.execute(
                select(
                    DecisionRecord.event_id,
                    DecisionRecord.action,
                    DecisionRecord.rule_version,
                    TransactionRecord.payload_json,
                ).join(TransactionRecord, TransactionRecord.event_id == DecisionRecord.event_id)
            ).all()
        rows = [(r[0], r[1], r[2], r[3]) for r in rows]
    else:
        with closing(sqlite3.connect(Path(db).resolve().as_uri()+"?mode=ro",uri=True)) as conn:
            rows = conn.execute("""SELECT event_id,json_extract(decision,'$.action'),
                json_extract(decision,'$.rule_version'),payload FROM decisions""").fetchall()
    return spark.createDataFrame(rows,"event_id string, action string, rule_version string, payload string")


def reconcile(spark,root,db):
    version = latest(spark,root/"bronze")
    raw = spark.read.format("delta").option("versionAsOf",version).load(str(root/"bronze"))
    coords = ["topic","partition","offset"]
    order = Window.partitionBy("event_id","schema_id").orderBy("partition","offset")
    valid = raw.where("payment IS NOT NULL OR label IS NOT NULL")
    ranked = (valid.withColumn("first_payment",F.first("payment").over(order))
              .withColumn("first_label",F.first("label").over(order))
              .withColumn("rank",F.row_number().over(order)))
    bad = raw.where("payment IS NULL AND label IS NULL").select(*coords,F.lit("invalid_schema").alias("reason"))
    conflict = ranked.where("NOT (payment <=> first_payment) OR NOT (label.fraud <=> first_label.fraud)")
    bad = bad.unionByName(conflict.select(*coords,F.lit("conflicting_delivery").alias("reason")))
    merge(spark,root/"quarantine",bad,coords)
    canonical = ranked.where("rank=1 AND payment IS NOT NULL").select(*coords,"payment.*")
    merge(spark,root/"payments",canonical,["event_id"])
    labels = ranked.where("rank=1 AND label IS NOT NULL").select(*coords,"event_id","label.available_at","label.fraud")
    merge(spark,root/"labels",labels,["event_id"])
    def read(name):
        return spark.read.format("delta").load(str(root/name))
    pay = read("payments")
    recorded = decisions(spark,db).withColumn("original",parse_payment("payload"))
    facts = pay.join(recorded,"event_id","left")
    if facts.where("""action IS NOT NULL AND (original IS NULL OR NOT(original.amount_minor <=> amount_minor)
        OR NOT(original.account_id <=> account_id) OR NOT(original.occurred_at <=> occurred_at))""").take(1):
        raise ValueError("Recorded decision payload differs from canonical payment")
    facts = facts.join(read("labels").select("event_id","fraud","available_at"),"event_id","left")
    training = (facts.join(features(pay),"event_id")
                .select("event_id","account_id","occurred_at","amount_minor","prior_count","prior_amount_minor",
                        "action","rule_version","available_at","fraud"))
    merge(spark,root/"training",training,["event_id"],mutable=True)
    for name,unit in (("daily","day"),("hourly","hour")):
        totals = facts.groupBy(F.date_trunc(unit,"occurred_at").alias("period")).agg(
            F.count("*").alias("payments"),F.sum("amount_minor").alias("amount_minor"),
            F.sum(F.when(F.col("action")=="review",1).otherwise(0)).alias("reviews"),
            F.count("action").alias("recorded_decisions"),F.count("fraud").alias("confirmed"),
            F.sum(F.when(F.col("fraud"),1).otherwise(0)).alias("fraud"),
            F.sum(F.col("fraud").isNull().cast("long")).alias("unknown"))
        merge(spark,root/name,totals,["period"],mutable=True)
    stats = []
    for name in TABLES:
        rev = latest(spark,root/name)
        n = spark.read.format("delta").option("versionAsOf",rev).load(str(root/name)).count()
        stats.append({"Table":name,"Version":rev,"Rows":n})
    snapshot = {"Lakehouse tables":stats,"Backfills":[{"Bronze version":version,"Status":"Completed",
                "Finished UTC":datetime.now(UTC).isoformat(),"Canonical rows":next(r["Rows"] for r in stats if r["Table"]=="payments")}]}
    temp = root/"delta-stats.tmp"
    temp.write_text(json.dumps(snapshot))
    os.replace(temp,root/"delta-stats.json")
    return snapshot


if __name__=="__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("root",type=Path)
    parser.add_argument("database",help="Existing API decision database")
    parser.add_argument("--broker",default="127.0.0.1:19092")
    parser.add_argument("--prefix",default="aegis")
    args = parser.parse_args()
    spark = session()
    try:
        capture(spark,args.root.resolve(),args.broker,args.prefix)
        reconcile(spark,args.root.resolve(),args.database)
    finally:
        spark.stop()
