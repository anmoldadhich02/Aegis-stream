"""Run against a healthy Compose broker with the API serving a fresh database."""
import json
import subprocess
import sys
import time
from uuid import uuid4

import httpx
from confluent_kafka import Consumer, TopicPartition

from kafka_pipeline import create_topics, publish

broker = "127.0.0.1:19092"
api = "http://127.0.0.1:18081"
prefix = "acceptance-" + uuid4().hex
group = prefix + "-ingest"


def worker(limit):
    subprocess.run([sys.executable,"kafka_pipeline.py","consume","--prefix",prefix,
                    "--group",group,"--url",api,"--limit",str(limit)],check=True,timeout=90)


def main():
    for attempt in range(40):
        try:
            if httpx.get(api+"/decisions").json() == []:
                break
        except httpx.TransportError:
            pass
        time.sleep(.5)
    else:
        raise RuntimeError("Acceptance requires a running API with an empty database")
    create_topics(broker,prefix)
    publish(broker,prefix,100,7)
    audit = Consumer({"bootstrap.servers":broker,"group.id":group,"enable.auto.commit":False})
    try:
        partition = TopicPartition(prefix+".payments",0)
        worker(40)
        assert audit.committed([partition],timeout=10)[0].offset == 40
        worker(66)  # new OS process, same consumer group
        assert audit.committed([partition],timeout=10)[0].offset == 106
        assert httpx.get(api+"/console").json()["total"] == 94
        audit.assign([TopicPartition(prefix+".dead",0,0)])
        origins = set()
        for _ in range(7):
            msg = audit.poll(10)
            assert msg and not msg.error()
            record = json.loads(msg.value())
            assert record["reason"] == "invalid_payment"
            origins.add(record["source"])
        assert len(origins) == 7
        assert audit.get_watermark_offsets(TopicPartition(prefix+".dead",0),timeout=10)[1] == 7
        assert audit.get_watermark_offsets(TopicPartition(prefix+".labels",0),timeout=10)[1] == 100
        print("106 deliveries, 94 unique accepted, 5 valid duplicates, 7 DLQ, 100 labels; committed offsets 40 and 106")
    finally:
        audit.close()


if __name__ == "__main__":
    main()
