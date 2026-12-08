"""End-to-end integration test for D4: Kafka + Spark + Delta Lake + Redis + MLflow + FastAPI + PostgreSQL + Shadow Mode."""
from datetime import UTC, datetime, timedelta
import json
import os
from pathlib import Path
import subprocess
import sys
from tempfile import TemporaryDirectory
import time
import traceback
from types import SimpleNamespace

from fastapi.testclient import TestClient
from sqlalchemy import text

from api import create_app
from db.store import SQLAlchemyStore
from events import sample_event
from mlops.tracking import REGISTERED_MODEL_NAME, log_offline_experiment, register_verify_and_gate
from offline_ml.data import load, predictors
from offline_ml.experiment import execute


REPO_ROOT = Path(__file__).resolve().parent


def _run_alembic(db_url: str, *args: str):
    alembic_bin = str(Path(sys.executable).with_name("alembic"))
    env = os.environ | {"AEGIS_DB_URL": db_url}
    proc = subprocess.run([alembic_bin, *args], cwd=str(REPO_ROOT), env=env, capture_output=True, text=True)
    if proc.returncode != 0:
        raise RuntimeError(f"alembic {' '.join(args)} failed:\n{proc.stdout}\n{proc.stderr}")


def _run_offline(cache_dir: Path, out_dir: Path):
    for action in ("train", "evaluate"):
        execute(SimpleNamespace(action=action, source="synthetic", cache=cache_dir, output=out_dir, gold=None, version=None))


def verify_e2e():
    db_url = os.getenv("AEGIS_DB_URL")
    redis_url = os.getenv("AEGIS_REDIS_URL")
    use_kafka = os.getenv("AEGIS_E2E_KAFKA") == "1"
    broker = os.getenv("AEGIS_KAFKA_BROKER", "127.0.0.1:19092")

    with TemporaryDirectory() as tmp_raw:
        tmp = Path(tmp_raw)
        if not db_url:
            db_url = f"sqlite+pysqlite:///{tmp / 'e2e.db'}"

        print("[D4] 1. Running Alembic migrations (0001 + 0002) and cleaning tables", flush=True)
        _run_alembic(db_url, "upgrade", "head")
        store = SQLAlchemyStore(db_url)
        assert store.health_check()
        with store.transaction() as s:
            for tbl in ("experiments", "backfills", "daily_metrics", "rule_changes", "scoring_metrics", "confirmations", "shadow_predictions", "decisions", "transactions"):
                s.execute(text(f"DELETE FROM {tbl}"))

        print("[D4] 2. Training and promoting synthetic v1 and v2 in MLflow", flush=True)
        tracking_dir = tmp / "mlflow"
        cache_dir = tmp / "ml_cache"
        frame, _ = load("synthetic", cache_dir)
        sample_x = predictors(frame.iloc[:25].copy())

        out_v1 = tmp / "out_v1"
        _run_offline(cache_dir, out_v1)
        g1 = register_verify_and_gate(tracking_dir, log_offline_experiment(tracking_dir, out_v1, trigger="e2e-v1"), sample_x, auto_promote_if_eligible=True)
        out_v2 = tmp / "out_v2"
        _run_offline(cache_dir, out_v2)
        g2 = register_verify_and_gate(tracking_dir, log_offline_experiment(tracking_dir, out_v2, trigger="e2e-v2"), sample_x, auto_promote_if_eligible=True)
        v1, v2 = str(g1["version"]), str(g2["version"])

        now = datetime.now(UTC)
        acct = "acct-d4-e2e"
        if use_kafka and redis_url:
            print("[D4] 3. Publishing to Kafka -> Spark/Delta Bronze/Silver/Gold -> syncing Redis features", flush=True)
            from delta_pipeline import capture, reconcile
            from feature_store import RedisFeatureStore
            from kafka_pipeline import create_topics, producer, send
            from spark_pipeline import session as spark_session, sync_features_to_redis

            fs = RedisFeatureStore(redis_url)
            for k in fs.client.scan_iter(f"aegis:fs:*:acct:{acct}*"):
                fs.client.delete(k)

            prefix = "acceptance-d4"
            create_topics(broker, prefix)
            writer = producer(broker)
            history_events = [
                sample_event(800 + i, now - timedelta(minutes=30 - i * 5)).model_copy(
                    update={"account_id": acct, "amount_minor": 20000 + i * 10000}
                )
                for i in range(4)
            ]
            # Publish history including a duplicate to confirm deduplication.
            for ev in history_events + [history_events[1]]:
                send(writer, f"{prefix}.payments", acct, ev.model_dump_json())
            label_env = json.dumps({
                "synthetic": True,
                "kind": "confirmation",
                "available_at": (now - timedelta(minutes=1)).isoformat(),
                "data": {"event_id": str(history_events[0].event_id), "fraud": False},
            })
            send(writer, f"{prefix}.labels", acct, label_env)
            writer.flush(15)

            delta_root = tmp / "delta"
            spark = spark_session()
            try:
                capture(spark, delta_root, broker, prefix)
                delta_snap = reconcile(spark, delta_root, db_url)
                payments_df = spark.read.format("delta").load(str(delta_root / "payments"))
                sync_res = sync_features_to_redis(payments_df, feature_store=fs)
                assert sync_res["events_synced"] >= 4
                feat_live = fs.read_features(acct, now, now=now)
                assert feat_live.status == "hit" and feat_live.tx_count_24h == 4
                assert delta_snap["Lakehouse tables"], delta_snap
            finally:
                spark.stop()

        print("[D4] 4. Exercising Rule + Shadow Mode with live storage/features", flush=True)
        shadow_app = create_app(
            db_url,
            redis_url=redis_url,
            serving_mode="rule",
            mlflow_tracking_dir=tracking_dir,
            predict_timeout_s=0.15,
            shadow_mode=True,
        )
        shadow_client = TestClient(shadow_app)
        p_shadow_1 = sample_event(901, now).model_dump(mode="json") | {"account_id": acct, "amount_minor": 140000}
        p_shadow_2 = sample_event(902, now + timedelta(seconds=1)).model_dump(mode="json") | {"account_id": acct, "amount_minor": 25000}
        r1 = shadow_client.post("/transactions", json=p_shadow_1)
        r2 = shadow_client.post("/transactions", json=p_shadow_2)
        assert r1.status_code == 201 and r1.json()["serving_mode"] == "rule" and r1.json()["action"] == "review"
        assert r2.status_code == 201 and r2.json()["serving_mode"] == "rule" and r2.json()["action"] == "allow"

        sh_status = shadow_client.get("/models/shadow").json()
        assert sh_status["shadow_enabled"] is True and sh_status["total"] == 2, sh_status
        assert sh_status["errors"] == 0

        # Shadow isolation: force Redis unavailable & confirm authoritative live rule scoring still returns 201!
        isolated_app = create_app(
            db_url,
            redis_url="redis://127.0.0.1:16399/0",
            serving_mode="rule",
            mlflow_tracking_dir=tracking_dir,
            shadow_mode=True,
        )
        iso_client = TestClient(isolated_app)
        p_iso = sample_event(903, now + timedelta(seconds=2)).model_dump(mode="json") | {"account_id": acct, "amount_minor": 110000}
        r_iso = iso_client.post("/transactions", json=p_iso)
        assert r_iso.status_code == 201 and r_iso.json()["action"] == "review" and r_iso.json()["serving_mode"] == "rule"

        print("[D4] 5. Exercising Experimental ML mode, PostgreSQL lineage, replay, corruption block & rollback", flush=True)
        ml_app = create_app(
            db_url,
            redis_url=redis_url,
            serving_mode="ml_experimental",
            mlflow_tracking_dir=tracking_dir,
            predict_timeout_s=0.15,
            shadow_mode=False,
        )
        ml_client = TestClient(ml_app)
        if redis_url:
            p_ml = sample_event(904, now + timedelta(seconds=3)).model_dump(mode="json") | {"account_id": acct, "amount_minor": 220000}
            d_ml = ml_client.post("/transactions", json=p_ml)
            assert d_ml.status_code == 201 and d_ml.json()["fallback_used"] is False
            assert d_ml.json()["model_version"] == f"{REGISTERED_MODEL_NAME}:v{v2}"

            # Switch to v1, verify replay still reproduces v2, then rollback to v2.
            assert ml_client.post("/models/switch", json={"version": v1}).status_code == 200
            rep_ml = ml_client.get(f"/decisions/{p_ml['event_id']}/replay").json()
            assert rep_ml["matches"] is True
            assert ml_client.post("/models/rollback").status_code == 200

            # Delta reconciliation against final PostgreSQL decisions table when Spark is enabled!
            if use_kafka:
                from delta_pipeline import decisions as delta_decisions
                from spark_pipeline import session as spark_session
                sp = spark_session()
                try:
                    pg_df = delta_decisions(sp, db_url)
                    assert pg_df.count() >= 4
                finally:
                    sp.stop()

        print("[D4] 6. Verifying Console API and dashboard UI bundle endpoints", flush=True)
        console = shadow_client.get("/console").json()
        assert console["storage_online"] is True
        assert console["shadow_summary"] is not None and console["shadow_summary"]["total"] >= 2
        if redis_url:
            assert console["feature_store_backend"] == "Redis" and console["feature_store_online"] is True
        if (REPO_ROOT / "dashboard" / "dist" / "app.js").is_file():
            assert shadow_client.get("/").status_code == 200
            assert shadow_client.get("/app.js").status_code == 200

        print("E2E_SERVING_VERIFIED", json.dumps({
            "storage_backend": store.backend_name,
            "redis_live": bool(redis_url),
            "kafka_spark_delta": use_kafka,
            "shadow_total": sh_status["total"],
        }))


if __name__ == "__main__":
    try:
        verify_e2e()
    except Exception as exc:
        tb = traceback.format_exc()
        print(tb, flush=True)
        condensed = " | ".join(line.strip() for line in tb.strip().splitlines()[-4:])
        print(f"::error::{type(exc).__name__}: {condensed}", flush=True)
        raise
