"""Repeat the synthetic audit across seeds at the same observation cutoff."""
import argparse
import json
from datetime import datetime, UTC
from pathlib import Path
from tempfile import TemporaryDirectory

from audit_scenarios import audit
from scenarios import generate


def compare(seeds, count, cutoff):
    results = []
    with TemporaryDirectory() as directory:
        sample = Path(directory) / "sample.jsonl"
        for seed in seeds:
            with sample.open("w", encoding="utf-8") as output:
                for row in generate(count, seed):
                    print(json.dumps(row), file=output)
            results.append({"seed": seed, "generated": count, **audit(sample, cutoff)})
    return results


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--seeds", nargs="+", type=int, default=[7, 17, 27])
    parser.add_argument("--count", type=int, default=1000)
    parser.add_argument("--as-of", type=datetime.fromisoformat,
                        default=datetime(2026, 1, 4, tzinfo=UTC))
    args = parser.parse_args()
    print(json.dumps(compare(args.seeds, args.count, args.as_of), indent=2))
