from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime

from fastapi.testclient import TestClient

from api import create_app
from events import sample_event


def test_ingest_replay_conflict_and_restart(tmp_path):
    db = str(tmp_path / "payments.db")
    client = TestClient(create_app(db))
    payload = sample_event(0, datetime(2026, 1, 1, tzinfo=UTC)).model_dump(mode="json")
    payload["amount_minor"] = 100000
    created = client.post("/transactions", json=payload)
    assert created.status_code == 201
    assert created.json()["action"] == "review"
    replay = client.post("/transactions", json=payload | {"occurred_at": "2026-01-01T05:30:00+05:30"})
    assert replay.status_code == 200 and replay.json() == created.json()
    assert client.post("/transactions", json=payload | {"amount_minor": 99999}).status_code == 409
    assert client.post("/transactions", json=payload | {"amount_minor": -1}).status_code == 422
    restarted = TestClient(create_app(db))
    assert restarted.get("/decisions").json() == [created.json()]


def test_concurrent_delivery(tmp_path):
    client = TestClient(create_app(str(tmp_path / "race.db")))
    payload = sample_event(0, datetime(2026, 1, 1, tzinfo=UTC)).model_dump(mode="json")
    payload["amount_minor"] = 99999
    with ThreadPoolExecutor(8) as pool:
        responses = list(pool.map(lambda _: client.post("/transactions", json=payload), range(8)))
    assert sorted(r.status_code for r in responses) == [200] * 7 + [201]
    assert all(r.json()["action"] == "allow" for r in responses)
    assert len(client.get("/decisions").json()) == 1


def test_historical_replay(tmp_path):
    import sqlite3
    db = str(tmp_path / "replay.db")
    client = TestClient(create_app(db))
    event = sample_event(0, datetime(2026, 1, 1, tzinfo=UTC))
    path = f"/decisions/{event.event_id}/replay"
    assert client.get(path).status_code == 404
    original = client.post("/transactions", json=event.model_dump(mode="json")).json()
    assert client.get(path).json() == {"original": original, "reproduced": original, "matches": True}
    with sqlite3.connect(db) as conn:
        conn.execute("""UPDATE decisions SET decision=json_set(decision, '$.action', 'review')""")
    assert client.get(path).json()["matches"] is False
    assert client.get("/decisions").json()[0]["action"] == "review"
    with sqlite3.connect(db) as conn:
        conn.execute("""UPDATE decisions SET decision=json_set(decision, '$.rule_version', 'unknown')""")
    assert client.get(path).status_code == 409
