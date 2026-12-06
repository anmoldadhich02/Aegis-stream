import json
from datetime import datetime

from audit_scenarios import audit
from scenarios import generate


def test_audit_excludes_future_confirmations(tmp_path):
    source = tmp_path / "scenario.jsonl"
    source.write_text("".join(json.dumps(row) + "\n" for row in generate(100, 7)))
    early = audit(source, datetime.fromisoformat("2026-01-02T00:00:00Z"))
    late = audit(source, datetime.fromisoformat("2026-01-04T00:00:00Z"))
    assert early["sha256"] == late["sha256"]
    assert early["labelled"] == 0 and early["unlabelled"] == 94
    assert late["labelled"] == 94 and late["orphan_labels"] == 6
    assert (late["duplicate_deliveries"], late["invalid_deliveries"]) == (5, 7)
    assert early["baseline"]["recall"] is None
    assert early["baseline"]["precision"] is None
    counts = late["baseline"]
    assert counts["true_positive"] + counts["false_negative"] == late["fraud_labels"]
    assert sum(counts[name] for name in ("true_positive", "true_negative", "false_positive", "false_negative")) == 94
