"""Live acceptance test for D1 PostgreSQL persistence, Alembic migrations, rollback, restart, and SQLite parity."""
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, date, datetime
import json
import os
from pathlib import Path
import subprocess
import sys
from tempfile import TemporaryDirectory
import time

from fastapi.testclient import TestClient
from sqlalchemy import text

from api import create_app
from daily_metrics import rebuild
from db.migrate_sqlite import migrate_sqlite
from db.models import TransactionRecord
from db.store import SQLAlchemyStore
from events import sample_event
from rule_registry import change


REPO_ROOT = Path(__file__).resolve().parent


def _run_alembic(db_url: str, *args: str):
    alembic_bin = str(Path(sys.executable).with_name("alembic"))
    env = os.environ | {"AEGIS_DB_URL": db_url}
    proc = subprocess.run([alembic_bin, *args], cwd=str(REPO_ROOT), env=env, capture_output=True, text=True)
    if proc.returncode != 0:
        raise RuntimeError(f"alembic {' '.join(args)} failed:\n{proc.stdout}\n{proc.stderr}")


def _verify_store_behavior(db_url: str, restart_cmd: list[str] | None = None):
    print("[D1] 1. Running Alembic upgrade head", flush=True)
    _run_alembic(db_url, "upgrade", "head")
    store = SQLAlchemyStore(db_url)
    assert store.health_check(), "Target database is not reachable"

    # Clean tables when reusing a freshly started PostgreSQL database.
    with store.transaction() as s:
        for tbl in ("experiments", "backfills", "daily_metrics", "rule_changes", "scoring_metrics", "confirmations", "shadow_predictions", "decisions", "transactions"):
            s.execute(text(f"DELETE FROM {tbl}"))

    client = TestClient(create_app(db_url))

    # 1. Single ingest, replay, payload conflict (409), invalid payload (422).
    print("[D1] 2. Testing ingest, replay, 409, 422", flush=True)
    p0 = sample_event(0, datetime(2026, 1, 1, tzinfo=UTC)).model_dump(mode="json")
    p0["amount_minor"] = 100000
    r_create = client.post("/transactions", json=p0)
    assert r_create.status_code == 201 and r_create.json()["action"] == "review"
    r_replay = client.post("/transactions", json=p0 | {"occurred_at": "2026-01-01T05:30:00+05:30"})
    assert r_replay.status_code == 200 and r_replay.json() == r_create.json()
    assert client.post("/transactions", json=p0 | {"amount_minor": 99999}).status_code == 409
    assert client.post("/transactions", json=p0 | {"amount_minor": -1}).status_code == 422

    # 2. Concurrent duplicate deliveries (8 threads racing on the same event_id).
    print("[D1] 3. Testing 8-thread concurrent duplicates", flush=True)
    p1 = sample_event(1, datetime(2026, 1, 1, 12, tzinfo=UTC)).model_dump(mode="json")
    p1["amount_minor"] = 50000
    with ThreadPoolExecutor(8) as pool:
        res = list(pool.map(lambda _: client.post("/transactions", json=p1), range(8)))
    assert sorted(r.status_code for r in res) == [200] * 7 + [201]
    assert all(r.json()["action"] == "allow" for r in res)

    # 3. Transaction rollback on failed persistence leaves zero partial rows.
    print("[D1] 4. Testing rollback, confirmations, rule registry, and backfill", flush=True)
    bad_ev = sample_event(2, datetime(2026, 1, 2, tzinfo=UTC))
    try:
        with store.transaction() as s:
            s.add(TransactionRecord(
                event_id=str(bad_ev.event_id),
                account_id=bad_ev.account_id,
                occurred_at=bad_ev.occurred_at,
                amount_minor=1234,
                currency="USD",
                payload_json=bad_ev.model_dump_json(),
                created_at=datetime.now(UTC),
            ))
            raise RuntimeError("Simulated persistence failure")
    except RuntimeError:
        pass
    assert store.get_decision_pair(str(bad_ev.event_id)) is None

    # 4. Confirmation idempotence, conflict, time-travel history, rule promotion + rollback.
    conf_url = f"/decisions/{p0['event_id']}/confirmation"
    label = {"confirmed_at": "2026-01-02T00:00:00Z", "fraud": True}
    assert client.put(conf_url, json=label).status_code == 200
    assert client.put(conf_url, json=label).status_code == 200
    assert client.put(conf_url, json=label | {"fraud": False}).status_code == 409

    change(db_url, "usd-amount-v2")
    p3 = sample_event(3, datetime(2026, 1, 2, tzinfo=UTC)).model_dump(mode="json")
    p3["amount_minor"] = 120000
    r_v2 = client.post("/transactions", json=p3)
    assert r_v2.status_code == 201 and r_v2.json()["rule_version"] == "usd-amount-v2" and r_v2.json()["action"] == "allow"
    change(db_url, "rollback")
    assert client.get(f"/decisions/{p3['event_id']}/replay").json()["matches"] is True

    # 5. Daily backfill parity with SQLite reference.
    pg_daily = rebuild(db_url, date(2026, 1, 1), date(2026, 1, 2))
    assert pg_daily == [("2026-01-01", 2, 150000, 1), ("2026-01-02", 1, 120000, 0)]

    # 6. Database restart & persistence verification (when Compose restart command is provided).
    print("[D1] 5. Testing restart and persistence", flush=True)
    if restart_cmd:
        subprocess.run(restart_cmd, cwd=str(REPO_ROOT), check=True)
        deadline = time.monotonic() + 30.0
        while not SQLAlchemyStore(db_url).health_check():
            if time.monotonic() > deadline:
                raise TimeoutError("PostgreSQL did not accept TCP connections after restart")
            time.sleep(0.5)
    restarted_client = TestClient(create_app(db_url))
    console = restarted_client.get("/console").json()
    assert console["total"] == 3 and console["reviews"] == 1 and console["labelled"] == 1 and console["fraud"] == 1
    assert console["storage_online"] is True
    assert restarted_client.get(f"/decisions/{p0['event_id']}/replay").json()["matches"] is True
    assert restarted_client.get(f"/decisions/{p3['event_id']}/replay").json()["matches"] is True

    # 7. Safe idempotent SQLite -> PostgreSQL/SQLAlchemy migration and reference parity.
    print("[D1] 6. Testing SQLite -> target migration parity", flush=True)
    with TemporaryDirectory() as tmp:
        sq_path = Path(tmp) / "legacy.sqlite3"
        sq_client = TestClient(create_app(str(sq_path)))
        for idx, amt in [(10, 500), (11, 150000)]:
            ev = sample_event(idx, datetime(2026, 1, 3, tzinfo=UTC)).model_dump(mode="json") | {"amount_minor": amt}
            assert sq_client.post("/transactions", json=ev).status_code == 201
            assert sq_client.put(
                f"/decisions/{ev['event_id']}/confirmation",
                json={"confirmed_at": "2026-01-04T00:00:00Z", "fraud": idx == 11},
            ).status_code == 200
        sq_daily = rebuild(str(sq_path), date(2026, 1, 3), date(2026, 1, 3))
        mig1 = migrate_sqlite(sq_path, db_url)
        mig2 = migrate_sqlite(sq_path, db_url)
        assert mig1["transactions"] == 2 and mig1["confirmations"] == 2 and mig2["transactions"] == 0
        assert rebuild(db_url, date(2026, 1, 3), date(2026, 1, 3)) == sq_daily
        for idx in (10, 11):
            ev_id = str(sample_event(idx, datetime(2026, 1, 3, tzinfo=UTC)).event_id)
            assert restarted_client.get(f"/decisions/{ev_id}/replay").json()["matches"] is True

    print("POSTGRES_VERIFIED", json.dumps({"backend": store.backend_name, "total_decisions": 5, "migration_parity": True}))


def main():
    db_url = os.getenv("AEGIS_DB_URL")
    if not db_url:
        with TemporaryDirectory() as tmp:
            db_url = f"sqlite+pysqlite:///{Path(tmp) / 'test_alembic.db'}"
            _verify_store_behavior(db_url)
    else:
        restart_cmd = (
            ["docker", "compose", "--profile", "storage", "up", "-d", "--wait", "--force-recreate", "postgres"]
            if os.getenv("AEGIS_TEST_DOCKER_RESTART") == "1"
            else None
        )
        _verify_store_behavior(db_url, restart_cmd=restart_cmd)


if __name__ == "__main__":
    try:
        main()
    except Exception as exc:
        import traceback
        tb = traceback.format_exc()
        print(tb, file=sys.stderr)
        if os.getenv("GITHUB_ACTIONS") == "true":
            summary = " | ".join(
                line.strip()
                for line in tb.splitlines()
                if 'File "' in line or "Error" in line or "Exception" in line
            )[-400:]
            print(f"::error::{summary}")
        raise
