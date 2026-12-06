"""Audit a synthetic scenario JSONL file at an explicit observation cutoff."""
import argparse
import hashlib
import json
from datetime import datetime
from pathlib import Path
from uuid import UUID

from pydantic import ValidationError

from api import score_usd_amount_v1
from events import Transaction


def aware(value):
    stamp = datetime.fromisoformat(value)
    if stamp.utcoffset() is None:
        raise ValueError("Timestamp requires a UTC offset")
    return stamp


def audit(path, cutoff):
    if cutoff.utcoffset() is None:
        raise ValueError("Cutoff requires a UTC offset")
    digest = hashlib.sha256()
    payments, labels = {}, {}
    invalid = duplicates = 0
    with Path(path).open("rb") as source:
        for line in source:
            digest.update(line)
            row = json.loads(line)
            if row.get("synthetic") is not True:
                raise ValueError("Expected a synthetic scenario envelope")
            if aware(row["available_at"]) > cutoff:
                continue
            if row["kind"] == "confirmation":
                key = UUID(row["data"]["event_id"])
                label = row["data"]["fraud"]
                if type(label) is not bool or labels.setdefault(key, label) != label:
                    raise ValueError("Invalid or conflicting confirmation")
            elif row["kind"] == "payment":
                try:
                    event = Transaction.model_validate_json(row["data"])
                except ValidationError:
                    invalid += 1
                    continue
                if event.event_id in payments:
                    if payments[event.event_id] != event:
                        raise ValueError("Conflicting payment payloads")
                    duplicates += 1
                payments[event.event_id] = event
            else:
                raise ValueError("Unknown scenario record kind")
    matched = payments.keys() & labels.keys()
    flagged = {key for key in matched if score_usd_amount_v1(payments[key]).action == "review"}
    positives = {key for key in matched if labels[key]}
    hits = len(flagged & positives)
    baseline = dict(true_positive=hits, false_positive=len(flagged - positives),
                    false_negative=len(positives - flagged), true_negative=len(matched - flagged - positives),
                    precision=hits / len(flagged) if flagged else None,
                    recall=hits / len(positives) if positives else None)
    return dict(baseline=baseline, sha256=digest.hexdigest(), cutoff=cutoff.isoformat(),
                valid_payments=len(payments), invalid_deliveries=invalid,
                duplicate_deliveries=duplicates, labelled=len(matched),
                fraud_labels=sum(labels[key] for key in matched),
                unlabelled=len(payments)-len(matched), orphan_labels=len(labels)-len(matched))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("file")
    parser.add_argument("--as-of", type=aware, required=True)
    args = parser.parse_args()
    print(json.dumps(audit(args.file, args.as_of), indent=2))
