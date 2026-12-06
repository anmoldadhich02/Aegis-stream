"""Live B3 fixture with independent expected values and a capture/reconcile restart."""
import json
import os
from datetime import UTC, datetime, timedelta
from pathlib import Path

from fastapi.testclient import TestClient
from api import create_app
from delta_pipeline import TABLES, capture, latest, reconcile
from events import sample_event
from kafka_pipeline import create_topics, producer, send
from spark_pipeline import run as stream, session

root = Path(os.environ["B3_ROOT"]).resolve()
broker, prefix = "127.0.0.1:19092","b3"
base = datetime(2026,1,1,tzinfo=UTC)


def main():
    root.mkdir(parents=True)
    db = root/"api.db"
    api = TestClient(create_app(str(db)))
    create_topics(broker,prefix)
    writer = producer(broker)
    def event(i, minutes, cents):
        return sample_event(i,base+timedelta(minutes=minutes)).model_copy(update={"account_id":"A","amount_minor":cents})
    first, second, late = event(0,1,200),event(1,66,120000),event(2,3,500)
    for e in (first,second,late):
        assert api.post("/transactions",json=e.model_dump(mode="json")).status_code==201
    original = api.get("/decisions").json()
    wires = []
    def put(kind,value):
        wire = value.encode()
        send(writer,prefix+"."+kind,"A",wire)
        wires.append((prefix+"."+kind,wire))
    def label(e, fraud):
        return json.dumps({"kind":"confirmation","synthetic":True,"available_at":"2026-01-03T00:00:00Z",
                           "data":{"event_id":str(e.event_id),"fraud":fraud}})
    spark = session()
    def read(name,version=None):
        reader = spark.read.format("delta")
        if version is not None:
            reader = reader.option("versionAsOf",version)
        return reader.load(str(root/name))
    def content(name):
        return sorted(str(r.asDict()) for r in read(name).collect())
    try:
        for wire in [first.model_dump_json(),first.model_dump_json(),"{",second.model_dump_json()]:
            put("payments",wire)
        stream(spark,broker,prefix+".payments",root/"b2")
        capture(spark,root,broker,prefix)
        reconcile(spark,root,db)
        original_version = latest(spark,root/"daily")
        assert read("daily").first().unknown==2
        put("payments",late.model_dump_json())
        put("payments",first.model_copy(update={"amount_minor":999}).model_dump_json())
        put("labels",label(first,True))
        put("labels",label(first,False))
        put("labels",label(second,False))
        progress = stream(spark,broker,prefix+".payments",root/"b2")
        assert any(p["Dropped by watermark"] for p in progress)
        assert str(late.event_id) not in {r.event_id for r in spark.read.parquet(str(root/"b2"/"payments")).collect()}
        capture(spark,root,broker,prefix)
        # Durable boundary: stop after Bronze commit, restart before Silver/Gold.
        spark.stop()
        spark = session()
        capture(spark,root,broker,prefix)
        stats = reconcile(spark,root,db)
        bronze = read("bronze").collect()
        assert len(bronze)==len(wires)==9
        for topic in (prefix+".payments",prefix+".labels"):
            rows = sorted((r for r in bronze if r.topic==topic),key=lambda r:r.offset)
            assert [bytes(r.value) for r in rows]==[v for t,v in wires if t==topic]
            assert [r.offset for r in rows]==list(range(len(rows)))
            assert all(r.partition==0 and r.timestamp and r.ingested_at and r.schema_id for r in rows)
        assert {r.reason for r in read("quarantine").collect()}=={"invalid_schema","conflicting_delivery"}
        expected = dict(bronze=9,payments=3,labels=2,quarantine=3,daily=1,hourly=2,training=3)
        assert {r["Table"]:r["Rows"] for r in stats["Lakehouse tables"]}==expected
        day = read("daily").first()
        assert (day.payments,day.amount_minor,day.reviews,day.confirmed,day.fraud,day.unknown)==(3,120700,1,2,1,1)
        hours = sorted((r.period.hour,r.payments,r.amount_minor,r.reviews,r.fraud,r.unknown) for r in read("hourly").collect())
        assert hours==[(0,2,700,0,1,1),(1,1,120000,1,0,0)]
        training = {r.event_id:r for r in read("training").collect()}
        for e,n,amount,outcome in [(first,0,0,True),(second,1,200,False),(late,1,200,None)]:
            row = training[str(e.event_id)]
            assert (row.prior_count,row.prior_amount_minor,row.fraud)==(n,amount,outcome)
        assert original==api.get("/decisions").json()
        assert read("daily",original_version).first().unknown==2
        before = {name:content(name) for name in TABLES}
        stats = reconcile(spark,root,db)
        assert before=={name:content(name) for name in TABLES}
        os.environ["AEGIS_DELTA_STATS"] = str(root/"delta-stats.json")
        dashboard = api.get("/console").json()["operations"]
        for metric in dashboard["Lakehouse tables"]:
            name = metric["Table"]
            assert (root/name/"_delta_log").is_dir()
            assert metric["Version"]==latest(spark,root/name)
            assert metric["Rows"]==read(name,metric["Version"]).count()==expected[name]
        assert dashboard["Backfills"][0]==stats["Backfills"][0]
        print("B3 VERIFIED",json.dumps(stats,sort_keys=True))
        print("Provenance, expired-but-valid payment, conflict policy, original decisions, delayed labels, feature leakage, repeated backfill, recovery, versioned reads and dashboard assertions passed.")
    finally:
        spark.stop()


if __name__=="__main__":
    main()
