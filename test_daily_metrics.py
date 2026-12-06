from datetime import date, datetime
import sqlite3

import pytest
from fastapi.testclient import TestClient

from api import create_app
from daily_metrics import rebuild
from events import sample_event


def test_replay_late_arrival_and_scoped_backfill(tmp_path):
    database = str(tmp_path / "payments.db")
    client = TestClient(create_app(database))
    first = date(2026, 1, 1)
    second = date(2026, 1, 2)

    def send(index, timestamp, amount):
        event = sample_event(index, datetime.fromisoformat(timestamp)).model_dump(mode="json")
        return client.post("/transactions", json=event | {"amount_minor": amount}).status_code

    assert send(0, "2026-01-02T02:00:00+05:30", 150000) == 201
    assert send(1, "2026-01-02T12:00:00Z", 99) == 201
    assert rebuild(database, first, second) == [
        ("2026-01-01", 1, 150000, 1), ("2026-01-02", 1, 99, 0)]
    assert send(0, "2026-01-02T02:00:00+05:30", 150000) == 200
    assert send(2, "2026-01-01T10:00:00Z", 20) == 201
    for _ in range(2):
        assert rebuild(database, first, first) == [("2026-01-01", 2, 150020, 1)]
    with sqlite3.connect(database) as conn:
        assert conn.execute("SELECT * FROM daily_metrics ORDER BY day").fetchall() == [
            ("2026-01-01", 2, 150020, 1), ("2026-01-02", 1, 99, 0)]
    with pytest.raises(ValueError):
        rebuild(database, second, first)
