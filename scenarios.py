"""Produce reproducible synthetic deliveries and separate delayed ground truth."""
import argparse
import json
import random
from datetime import UTC, datetime, timedelta

from events import sample_event


def generate(count: int, seed: int):
    if count < 1:
        raise ValueError("count must be positive")
    rng = random.Random(seed)
    start = datetime(2026, 1, 1, tzinfo=UTC)
    records = []
    for index in range(count):
        # Six simultaneous events per ten-second burst.
        moment = start + timedelta(seconds=(index // 10) * 10 + max(0, index % 10 - 5))
        event = sample_event(index, moment)
        drift = index >= count // 2
        fraudulent = rng.random() < (0.12 if drift else 0.03)
        amount = rng.randint(1, 130000) * (2 if drift else 1)
        payload = event.model_dump(mode="json") | {"amount_minor": amount}
        arrival = moment + timedelta(seconds=40 if index % 13 == 0 else 0)
        wire = json.dumps(payload)
        if index % 37 == 11:
            wire = "{"
        elif index % 37 == 12:
            wire = json.dumps({k: v for k, v in payload.items() if k != "currency"})
        records.append((arrival, "payment", wire))
        if index % 17 == 0:
            records.append((arrival + timedelta(seconds=1), "payment", wire))
        records.append((moment + timedelta(days=2), "confirmation", {
            "event_id": str(event.event_id), "fraud": fraudulent}))
    for timestamp, kind, data in sorted(records, key=lambda entry: entry[0]):
        yield {"synthetic": True, "available_at": timestamp.isoformat(),
               "kind": kind, "data": data}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--count", type=int, default=100)
    parser.add_argument("--seed", type=int, default=7)
    args = parser.parse_args()
    for record in generate(args.count, args.seed):
        print(json.dumps(record))
