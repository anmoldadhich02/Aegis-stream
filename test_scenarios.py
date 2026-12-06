import json

from scenarios import generate


def test_synthetic_delivery_and_label_separation():
    rows = list(generate(100, 7))
    assert rows == list(generate(100, 7))
    payments = [r["data"] for r in rows if r["kind"] == "payment"]
    confirmations = [r for r in rows if r["kind"] == "confirmation"]
    assert len(payments) == 106 and len(set(payments)) < 100
    assert len(confirmations) == 100
    assert all(row["synthetic"] for row in rows)
    assert rows[-100:] == confirmations
    assert {r["data"]["fraud"] for r in confirmations} == {True, False}
    assert "{" in payments
    decoded = [json.loads(raw) for raw in payments if raw != "{"]
    assert any("currency" not in event for event in decoded)
    assert all("fraud" not in event for event in decoded)
    times = [event["occurred_at"] for event in decoded]
    assert times != sorted(times)
