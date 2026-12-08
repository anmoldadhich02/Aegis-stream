"""Live acceptance test for D2 Redis online feature store, out-of-order safety, TTL expiry, restart, and graceful degradation."""
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime, timedelta
import json
import os
from pathlib import Path
import subprocess
from tempfile import TemporaryDirectory
import time
import traceback

from fastapi.testclient import TestClient

from api import create_app
from events import sample_event
from feature_store import RedisFeatureStore, compute_reference_features


REPO_ROOT = Path(__file__).resolve().parent


def _verify_live_redis(redis_url: str, restart_cmd: list[str] | None = None, stop_cmd: list[str] | None = None):
    store = RedisFeatureStore(redis_url)
    assert store.health_check(), f"Redis at {redis_url} is not reachable"

    # Clean test keys cleanly using pattern scan.
    for key in store.client.scan_iter("aegis:fs:*:acct:acct-d2-*"):
        store.client.delete(key)

    now = datetime.now(UTC)

    # 1. Actual Redis reads/writes, multi-window parity, future-leakage prevention.
    print("[D2] 1. Testing feature writes, rolling windows (1h/24h/7d), and reference parity", flush=True)
    acct = "acct-d2-parity"
    deltas_and_amts = [
        (-timedelta(days=5), 15000, 1),    # inside 7d
        (-timedelta(hours=10), 25000, 2),  # inside 24h + 7d
        (-timedelta(minutes=25), 40000, 3),  # inside 1h + 24h + 7d
        (-timedelta(minutes=5), 55000, 4),   # inside 1h + 24h + 7d
        (timedelta(minutes=10), 999999, 5),  # FUTURE event - must NEVER leak into query at `now`
    ]
    ref_events = []
    for idx, (delta, amt, off) in enumerate(deltas_and_amts):
        occ = now + delta
        ev = sample_event(100 + idx, occ).model_copy(update={"account_id": acct, "amount_minor": amt})
        res = store.record_event(
            event_id=str(ev.event_id),
            account_id=acct,
            occurred_at=occ,
            amount_minor=amt,
            kafka_offset=off,
            updated_at=now,
        )
        assert res["status"] == "written", res
        ref_events.append({"event_id": str(ev.event_id), "account_id": acct, "occurred_at": occ, "amount_minor": amt, "kafka_offset": off})

    got = store.read_features(acct, now, now=now)
    ref = compute_reference_features(ref_events, acct, now)
    assert got.status == "hit" and got.fallback_used is False, got
    assert got.tx_count_1h == ref["tx_count_1h"] == 2
    assert got.tx_amount_minor_1h == ref["tx_amount_minor_1h"] == 95000
    assert got.tx_count_24h == ref["tx_count_24h"] == 3
    assert got.tx_amount_minor_24h == ref["tx_amount_minor_24h"] == 120000
    assert got.tx_count_7d == ref["tx_count_7d"] == 4
    assert got.tx_amount_minor_7d == ref["tx_amount_minor_7d"] == 135000
    assert abs(got.avg_amount_minor_24h - ref["avg_amount_minor_24h"]) < 1e-6

    # 2. Idempotent duplicates and conflicting payload detection.
    print("[D2] 2. Testing duplicate event idempotence and payload conflict detection", flush=True)
    dup_ev = ref_events[2]
    assert store.record_event(
        event_id=dup_ev["event_id"],
        account_id=acct,
        occurred_at=dup_ev["occurred_at"],
        amount_minor=dup_ev["amount_minor"],
        kafka_offset=3,
    )["status"] == "duplicate"
    assert store.record_event(
        event_id=dup_ev["event_id"],
        account_id=acct,
        occurred_at=dup_ev["occurred_at"],
        amount_minor=dup_ev["amount_minor"] + 100,
        kafka_offset=3,
    )["status"] == "conflict"
    got_after_dup = store.read_features(acct, now, now=now)
    assert got_after_dup.tx_count_24h == 3 and got_after_dup.tx_amount_minor_24h == 120000

    # 3. Stale and out-of-order write protection (must NOT overwrite newer latest state).
    print("[D2] 3. Testing out-of-order and stale write protection", flush=True)
    ooo_acct = "acct-d2-ooo"
    t_new = now - timedelta(minutes=2)
    t_old = now - timedelta(minutes=30)
    ev_new = sample_event(201, t_new).model_copy(update={"account_id": ooo_acct, "amount_minor": 88000})
    ev_old = sample_event(202, t_old).model_copy(update={"account_id": ooo_acct, "amount_minor": 12000})
    ev_ancient = sample_event(203, t_new - timedelta(days=9)).model_copy(update={"account_id": ooo_acct, "amount_minor": 5000})
    assert store.record_event(event_id=str(ev_new.event_id), account_id=ooo_acct, occurred_at=t_new, amount_minor=88000, kafka_offset=20)["status"] == "written"
    ooo_res = store.record_event(event_id=str(ev_old.event_id), account_id=ooo_acct, occurred_at=t_old, amount_minor=12000, kafka_offset=19)
    assert ooo_res["status"] == "out_of_order_preserved" and ooo_res["out_of_order"] is True
    assert store.record_event(event_id=str(ev_ancient.event_id), account_id=ooo_acct, occurred_at=t_new - timedelta(days=9), amount_minor=5000, kafka_offset=1)["status"] == "expired_out_of_order"
    assert store.write_snapshot(account_id=ooo_acct, as_of=t_old, prior_count_24h=99, prior_amount_minor_24h=999999, kafka_offset=19) == "stale_rejected"
    ooo_state = store.read_features(ooo_acct, now, now=now)
    assert ooo_state.last_tx_amount_minor == 88000
    assert ooo_state.last_kafka_offset == 20

    # 4. Concurrent updates across 8 threads (mixed distinct + duplicate events).
    print("[D2] 4. Testing 8-thread concurrent feature updates", flush=True)
    conc_acct = "acct-d2-concurrent"
    conc_events = [sample_event(300 + i, now - timedelta(minutes=10 + i)).model_copy(update={"account_id": conc_acct, "amount_minor": 1000 * (i + 1)}) for i in range(8)]
    work = conc_events + conc_events[:4]  # include 4 duplicates racing with first writes
    def _send(ev):
        return store.record_event(event_id=str(ev.event_id), account_id=conc_acct, occurred_at=ev.occurred_at, amount_minor=ev.amount_minor, kafka_offset=10, updated_at=now)
    with ThreadPoolExecutor(8) as pool:
        list(pool.map(_send, work))
    conc_feat = store.read_features(conc_acct, now, now=now)
    assert conc_feat.tx_count_24h == 8
    assert conc_feat.tx_amount_minor_24h == sum(1000 * (i + 1) for i in range(8))

    # 5. Async processing delay vs synchronous read latency separation + stale threshold detection.
    print("[D2] 5. Testing processing-delay separation, stale fallback, and TTL expiry", flush=True)
    lag_acct = "acct-d2-lag"
    ev_lag = sample_event(401, now - timedelta(seconds=6)).model_copy(update={"account_id": lag_acct, "amount_minor": 25000})
    store.record_event(event_id=str(ev_lag.event_id), account_id=lag_acct, occurred_at=ev_lag.occurred_at, amount_minor=25000, kafka_offset=1, updated_at=now)
    lag_feat = store.read_features(lag_acct, now, now=now)
    assert lag_feat.feature_processing_delay_ms is not None and lag_feat.feature_processing_delay_ms >= 5500.0
    assert lag_feat.redis_read_ms < 250.0  # synchronous scoring read stays strictly bounded and separate from pipeline lag

    stale_store = RedisFeatureStore(redis_url, stale_threshold_ms=500)
    stale_acct = "acct-d2-stale"
    ev_stale = sample_event(402, now - timedelta(seconds=10)).model_copy(update={"account_id": stale_acct, "amount_minor": 19000})
    stale_store.record_event(event_id=str(ev_stale.event_id), account_id=stale_acct, occurred_at=ev_stale.occurred_at, amount_minor=19000, kafka_offset=1, updated_at=now - timedelta(seconds=3))
    stale_feat = stale_store.read_features(stale_acct, now, now=now)
    assert stale_feat.status == "stale" and stale_feat.fallback_used is True and stale_feat.tx_count_24h == 0

    ttl_store = RedisFeatureStore(redis_url, ttl_seconds=2)
    ttl_acct = "acct-d2-ttl"
    ev_ttl = sample_event(403, now - timedelta(seconds=1)).model_copy(update={"account_id": ttl_acct, "amount_minor": 15000})
    ttl_store.record_event(event_id=str(ev_ttl.event_id), account_id=ttl_acct, occurred_at=ev_ttl.occurred_at, amount_minor=15000, kafka_offset=1, updated_at=now)
    assert ttl_store.read_features(ttl_acct, now, now=now).status == "hit"
    time.sleep(2.3)
    expired_feat = ttl_store.read_features(ttl_acct, now, now=now)
    assert expired_feat.status == "missing" and expired_feat.tx_count_24h == 0

    # 6. Configured AOF restart persistence verification (wait >1s for configured appendfsync everysec).
    print("[D2] 6. Testing Redis restart persistence and FastAPI + unavailable graceful degradation", flush=True)
    if restart_cmd:
        time.sleep(1.3)
        subprocess.run(restart_cmd, cwd=str(REPO_ROOT), check=True)
        deadline = time.monotonic() + 30.0
        while not RedisFeatureStore(redis_url).health_check():
            if time.monotonic() > deadline:
                raise TimeoutError("Redis did not respond after restart")
            time.sleep(0.3)
        after_restart = store.read_features(acct, now, now=now)
        assert after_restart.status == "hit" and after_restart.tx_count_24h == 3 and after_restart.tx_amount_minor_24h == 120000

    # 7. FastAPI integration + Redis unavailability graceful degradation.
    with TemporaryDirectory() as tmp:
        db_path = str(Path(tmp) / "d2.sqlite3")
        live_client = TestClient(create_app(db_path, redis_url=redis_url))
        p_live = sample_event(501, now).model_dump(mode="json") | {"account_id": acct, "amount_minor": 100000}
        assert live_client.post("/transactions", json=p_live).status_code == 201
        feat_resp = live_client.get(f"/features/{acct}", params={"as_of": now.isoformat()}).json()
        assert feat_resp["status"] == "hit" and feat_resp["tx_count_24h"] == 3
        con_live = live_client.get("/console").json()
        assert con_live["feature_store_backend"] == "Redis" and con_live["feature_store_online"] is True

        # Unavailability check against closed port (and stopped container if provided).
        if stop_cmd:
            subprocess.run(stop_cmd, cwd=str(REPO_ROOT), check=True)
            down_url = redis_url
        else:
            down_url = "redis://127.0.0.1:16399/0"
        down_client = TestClient(create_app(db_path, redis_url=down_url))
        p_down = sample_event(502, now).model_dump(mode="json") | {"account_id": acct, "amount_minor": 50000}
        r_down = down_client.post("/transactions", json=p_down)
        assert r_down.status_code == 201 and r_down.json()["action"] == "allow"
        f_down = down_client.get(f"/features/{acct}", params={"as_of": now.isoformat()}).json()
        assert f_down["status"] == "unavailable" and f_down["fallback_used"] is True
        con_down = down_client.get("/console").json()
        assert con_down["feature_store_online"] is False
        assert con_down["feature_store_metrics"]["errors"] >= 1
        assert con_down["feature_store_metrics"]["fallbacks"] >= 1

    print("REDIS_VERIFIED", json.dumps({"metrics": store.metrics(), "degradation_ok": True}))


def _verify_offline_fallback():
    # Safe local check when Redis daemon is not running locally (live acceptance runs in CI).
    now = datetime.now(UTC)
    events = [
        {"event_id": "1", "account_id": "a", "occurred_at": now - timedelta(hours=2), "amount_minor": 100, "kafka_offset": 1},
        {"event_id": "2", "account_id": "a", "occurred_at": now - timedelta(minutes=10), "amount_minor": 200, "kafka_offset": 2},
        {"event_id": "3", "account_id": "a", "occurred_at": now + timedelta(minutes=5), "amount_minor": 999, "kafka_offset": 3},
    ]
    ref = compute_reference_features(events, "a", now)
    assert ref["tx_count_1h"] == 1 and ref["tx_count_24h"] == 2 and ref["tx_amount_minor_24h"] == 300
    down_store = RedisFeatureStore("redis://127.0.0.1:16399/0", socket_timeout=0.1, max_retries=1)
    feat = down_store.read_features("a", now)
    assert feat.status == "unavailable" and feat.fallback_used is True
    print("REDIS_OFFLINE_FALLBACK_VERIFIED", json.dumps(down_store.metrics()))


def main():
    redis_url = os.getenv("AEGIS_REDIS_URL")
    if not redis_url:
        _verify_offline_fallback()
        return
    restart_cmd = (
        ["docker", "compose", "--profile", "features", "up", "-d", "--wait", "--force-recreate", "redis"]
        if os.getenv("AEGIS_TEST_DOCKER_RESTART") == "1"
        else None
    )
    stop_cmd = (
        ["docker", "compose", "--profile", "features", "stop", "redis"]
        if os.getenv("AEGIS_TEST_DOCKER_RESTART") == "1"
        else None
    )
    _verify_live_redis(redis_url, restart_cmd=restart_cmd, stop_cmd=stop_cmd)


if __name__ == "__main__":
    try:
        main()
    except Exception as exc:
        tb = traceback.format_exc()
        print(tb, flush=True)
        condensed = " | ".join(line.strip() for line in tb.strip().splitlines()[-4:])
        print(f"::error::{type(exc).__name__}: {condensed}", flush=True)
        raise
