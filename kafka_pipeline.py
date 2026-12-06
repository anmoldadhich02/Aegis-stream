"""B1 streaming adapter. The existing HTTP ingestion endpoint is the idempotent sink."""
import argparse
import base64
import json
import time

import httpx
from confluent_kafka import Consumer, KafkaException, Producer
from confluent_kafka.admin import AdminClient, NewTopic
from confluent_kafka import KafkaError
from pydantic import ValidationError

from events import Transaction
from scenarios import generate


def create_topics(broker, prefix):
    admin = AdminClient({"bootstrap.servers":broker})
    topics = [NewTopic(prefix + suffix, 1, 1) for suffix in (".payments",".dead",".labels")]
    for future in admin.create_topics(topics,request_timeout=15).values():
        try:
            future.result()
        except KafkaException as exc:
            if exc.args[0].code() != KafkaError.TOPIC_ALREADY_EXISTS:
                raise


def producer(broker):
    return Producer({"bootstrap.servers":broker,"enable.idempotence":True,
                     "acks":"all","message.timeout.ms":15000})


def send(client, topic, key, value):
    errors = []
    def delivered(error, message):
        if error:
            errors.append(str(error))
    client.produce(topic,key=key,value=value,on_delivery=delivered)
    if client.flush(20) or errors:
        raise RuntimeError(f"Delivery to {topic} failed: {errors}")


def publish(broker, prefix, count, seed):
    client = producer(broker)
    for row in generate(count,seed):
        if row["kind"] == "confirmation":
            send(client,prefix+".labels",row["data"]["event_id"],json.dumps(row))
        else:
            wire = row["data"]
            try:
                key = Transaction.model_validate_json(wire).account_id
            except ValidationError:
                key = None
            send(client,prefix+".payments",key,wire)


def process(message, http, writer, prefix):
    wire = message.value()
    reason = None
    try:
        payment = Transaction.model_validate_json(wire or b"")
    except ValidationError:
        reason = "invalid_payment"
    else:
        for attempt in range(4):
            try:
                response = http.post("/transactions",json=payment.model_dump(mode="json"))
                if response.status_code in (200,201):
                    return
                if response.status_code in (409,422):
                    reason = f"ingestion_{response.status_code}"
                    break
                response.raise_for_status()
            except (httpx.TransportError,httpx.HTTPStatusError):
                if attempt == 3:
                    raise
                time.sleep(0.25 * 2**attempt)
    source = f"{message.topic()}:{message.partition()}:{message.offset()}"
    send(writer,prefix+".dead",source,json.dumps({"source":source,"reason":reason,
         "value_base64":base64.b64encode(wire or b"").decode("ascii")}))


def consume(broker, prefix, group, url, limit=None):
    reader = Consumer({"bootstrap.servers":broker,"group.id":group,"auto.offset.reset":"earliest",
                       "enable.auto.commit":False})
    writer = producer(broker)
    reader.subscribe([prefix+".payments"])
    count = 0
    last = time.monotonic()
    try:
        with httpx.Client(base_url=url,timeout=5) as http:
            while limit is None or count < limit:
                msg = reader.poll(1)
                if msg is None:
                    if limit is not None and time.monotonic()-last > 40:
                        raise TimeoutError(f"Received {count} of {limit} payments")
                    continue
                if msg.error():
                    raise KafkaException(msg.error())
                process(msg,http,writer,prefix)
                offsets = reader.commit(message=msg,asynchronous=False)
                if any(part.error for part in offsets):
                    raise RuntimeError(f"Offset commit failed: {offsets}")
                count += 1
                last = time.monotonic()
    finally:
        reader.close()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action",choices=["init","produce","consume"])
    parser.add_argument("--broker",default="127.0.0.1:19092")
    parser.add_argument("--prefix",default="aegis")
    parser.add_argument("--group",default="aegis-ingest")
    parser.add_argument("--url",default="http://127.0.0.1:8000")
    parser.add_argument("--count",type=int,default=100)
    parser.add_argument("--seed",type=int,default=7)
    parser.add_argument("--limit",type=int)
    args = parser.parse_args()
    if args.action == "init":
        create_topics(args.broker,args.prefix)
    elif args.action == "produce":
        publish(args.broker,args.prefix,args.count,args.seed)
    else:
        consume(args.broker,args.prefix,args.group,args.url,args.limit)
