"""Real Kafka + Spark acceptance. Each phase reopens durable streaming queries."""
import os
from datetime import UTC, date, datetime, timedelta
from pathlib import Path

from fastapi.testclient import TestClient
from pyspark.sql import functions as F

from api import create_app
from daily_metrics import rebuild
from events import sample_event
from kafka_pipeline import create_topics, producer, send
from spark_pipeline import features, run, session

root = Path(os.environ["B2_ROOT"])
broker, prefix = "127.0.0.1:19092", "acceptance-b2"
topic = prefix+".payments"
epoch = datetime(2026,1,1,tzinfo=UTC)
db = root/"reference.sqlite3"


def payment(i, minute):
    return sample_event(i,epoch+timedelta(minutes=minute)).model_copy(update={"account_id":"acct"})


def main():
    root.mkdir(parents=True,exist_ok=True)
    create_topics(broker,prefix)
    writer = producer(broker)
    first, second, delayed, advance, stale, last = [payment(i,m) for i,m in enumerate([1,4,2,25,3,26])]
    def publish(*events):
        for event in events:
            send(writer,topic,"acct",event.model_dump_json() if hasattr(event,"model_dump_json") else event)
    spark = session()
    try:
        publish(first,second,first,"{",delayed)
        initial = run(spark,broker,topic,root)
        publish(advance)
        mid = run(spark,broker,topic,root)
        publish(stale,last)
        final = run(spark,broker,topic,root)
        assert {r["Query ID"] for r in initial} == {r["Query ID"] for r in final}
        assert any(r["Query"]=="payments" and r["Dropped by watermark"]>=1 for r in final)
        run(spark,broker,topic,root)
        payments = spark.read.parquet(str(root/"payments"))
        accepted = [first,second,delayed,advance,last]
        assert sorted(r.event_id for r in payments.collect()) == sorted(str(e.event_id) for e in accepted)
        history = {r.event_id:(r.prior_count,r.prior_amount_minor) for r in features(payments).collect()}
        assert history[str(second.event_id)] == (1,first.amount_minor)
        assert history[str(delayed.event_id)] == (1,first.amount_minor)
        assert history[str(last.event_id)] == (4,sum(e.amount_minor for e in accepted[:-1]))
        rows = spark.read.parquet(str(root/"windows")).collect()
        assert [(r.window.start.minute,r.payments,r.amount_minor) for r in rows] == [
            (0,3,sum(e.amount_minor for e in (first,second,delayed)))]
        client = TestClient(create_app(str(db)))
        for e in accepted:
            assert client.post("/transactions",json=e.model_dump(mode="json")).status_code==201
        daily = payments.groupBy(F.to_date("occurred_at")).agg(F.count("*"),F.sum("amount_minor"),
                    F.sum((F.col("amount_minor")>=100000).cast("int"))).first()
        assert [(daily[0].isoformat(),*daily[1:])] == rebuild(db,date(2026,1,1),date(2026,1,1))
        print("B2 PASS: 8 Kafka records, 5 canonical events, 1 duplicate, 1 malformed, 1 expired; "
              "recovered query IDs and unchanged sink after idle restart; finalized window and SQLite parity")
        print("Measured progress:", initial, mid, final)
    finally:
        spark.stop()


if __name__=="__main__":
    main()
