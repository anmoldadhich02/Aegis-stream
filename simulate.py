"""Send deterministic synthetic payments to a running local API."""

import argparse
from datetime import UTC, datetime, timedelta
from urllib.request import Request, urlopen

from events import sample_event


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--count", type=int, default=20)
    parser.add_argument("--url", default="http://127.0.0.1:8000/transactions")
    args = parser.parse_args()
    if args.count < 1:
        parser.error("count must be positive")
    start = datetime(2026, 1, 1, tzinfo=UTC)
    for index in range(args.count):
        event = sample_event(index, start + timedelta(seconds=index))
        request = Request(args.url, data=event.model_dump_json().encode(),
                          headers={"Content-Type": "application/json"})
        with urlopen(request, timeout=10) as response:
            print(response.status, response.read().decode())


if __name__ == "__main__":
    main()
