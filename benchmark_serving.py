"""Controlled single-node benchmarks for AegisStream online serving paths, Redis features, and PostgreSQL."""
import argparse
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime, timedelta
import json
import os
from pathlib import Path
import platform
from tempfile import TemporaryDirectory
from time import perf_counter
import traceback
from types import SimpleNamespace
from uuid import uuid4

from fastapi.testclient import TestClient
from sqlalchemy import text

from api import create_app, score_version
from db.store import SQLAlchemyStore
from events import Transaction
from mlops.serving import OnlineInferenceService
from mlops.tracking import log_offline_experiment, register_verify_and_gate
from offline_ml.data import load, predictors
from offline_ml.experiment import execute


REPO_ROOT = Path(__file__).resolve().parent


def _percentile(sorted_vals: list[float], pct: float) -> float:
    if not sorted_vals:
        return 0.0
    idx = min(len(sorted_vals) - 1, max(0, round((pct / 100.0) * (len(sorted_vals) - 1))))
    return round(sorted_vals[idx], 4)


def _summarize(name: str, latencies: list[float], wall_s: float, errors: int, extra: dict | None = None) -> dict:
    s = sorted(latencies)
    n = len(latencies)
    res = {
        "scenario": name,
        "requests": n,
        "errors": errors,
        "error_rate": round(errors / n, 4) if n else 0.0,
        "wall_seconds": round(wall_s, 4),
        "rps": round(n / wall_s, 2) if wall_s > 0 else 0.0,
        "p50_ms": _percentile(s, 50),
        "p95_ms": _percentile(s, 95),
        "p99_ms": _percentile(s, 99),
        "mean_ms": round(sum(s) / n, 4) if n else 0.0,
        "max_ms": round(max(s), 4) if n else 0.0,
    }
    if extra:
        res.update(extra)
    return res


def _run_http_benchmark(client: TestClient, *, name: str, acct_id: str, warmup: int, count: int, workers: int = 1) -> dict:
    base_time = datetime.now(UTC)

    def _call(idx: int) -> tuple[float, int, dict]:
        tx = {
            "event_id": str(uuid4()),
            "account_id": acct_id,
            "occurred_at": (base_time + timedelta(milliseconds=idx)).isoformat(),
            "amount_minor": 25000 + (idx % 10) * 15000,
            "currency": "USD",
        }
        t0 = perf_counter()
        resp = client.post("/transactions", json=tx)
        dt_ms = (perf_counter() - t0) * 1000.0
        body = resp.json() if resp.status_code in (200, 201) else {}
        return dt_ms, resp.status_code, body

    for i in range(warmup):
        _call(i)

    latencies: list[float] = []
    scoring_ms: list[float] = []
    fresh_ms: list[float] = []
    errors = 0
    t_wall0 = perf_counter()
    if workers <= 1:
        results = [_call(warmup + i) for i in range(count)]
    else:
        with ThreadPoolExecutor(max_workers=workers) as pool:
            results = list(pool.map(_call, range(warmup, warmup + count)))
    wall_s = perf_counter() - t_wall0

    for dt_ms, code, body in results:
        latencies.append(dt_ms)
        if code not in (200, 201):
            errors += 1
        if "processing_latency_ms" in body and body["processing_latency_ms"] is not None:
            scoring_ms.append(float(body["processing_latency_ms"]))
        if "feature_freshness_ms" in body and body["feature_freshness_ms"] is not None:
            fresh_ms.append(float(body["feature_freshness_ms"]))

    con = client.get("/console").json()
    fs_m = con.get("feature_store_metrics") or {}
    sh = con.get("shadow_summary") or {}
    extra = {
        "workers": workers,
        "mean_scoring_ms": round(sum(scoring_ms) / len(scoring_ms), 4) if scoring_ms else None,
        "mean_feature_freshness_ms": round(sum(fresh_ms) / len(fresh_ms), 4) if fresh_ms else None,
        "cache_hit_rate": fs_m.get("hit_rate"),
        "mean_shadow_latency_ms": sh.get("mean_latency_ms"),
        "shadow_agreement_rate": sh.get("agreement_rate"),
    }
    return _summarize(name, latencies, wall_s, errors, extra=extra)


def run_benchmarks(count: int = 120, warmup: int = 20, output: Path | None = None) -> dict:
    db_url = os.getenv("AEGIS_DB_URL")
    redis_url = os.getenv("AEGIS_REDIS_URL")
    now = datetime.now(UTC)

    with TemporaryDirectory() as tmp_raw:
        tmp = Path(tmp_raw)
        tracking_dir = tmp / "mlflow"
        cache_dir = tmp / "ml_cache"
        out_dir = tmp / "out"
        for action in ("train", "evaluate"):
            execute(SimpleNamespace(action=action, source="synthetic", cache=cache_dir, output=out_dir, gold=None, version=None))
        frame, _ = load("synthetic", cache_dir)
        sample_x = predictors(frame.iloc[:25].copy())
        gate = register_verify_and_gate(
            tracking_dir,
            log_offline_experiment(tracking_dir, out_dir, trigger="bench"),
            sample_x,
            auto_promote_if_eligible=True,
        )

        # Prepare PostgreSQL schema if live AEGIS_DB_URL is set.
        if db_url:
            import subprocess, sys
            alembic_bin = str(Path(sys.executable).with_name("alembic"))
            subprocess.run([alembic_bin, "upgrade", "head"], cwd=str(REPO_ROOT), env=os.environ | {"AEGIS_DB_URL": db_url}, check=True, capture_output=True)
            st = SQLAlchemyStore(db_url)
            with st.transaction() as s:
                for tbl in ("experiments", "backfills", "daily_metrics", "rule_changes", "scoring_metrics", "confirmations", "shadow_predictions", "decisions", "transactions"):
                    s.execute(text(f"DELETE FROM {tbl}"))

        scenarios: list[dict] = []

        # 1. Baseline rule + SQLite (explicitly isolate from AEGIS_REDIS_URL)
        sq_client = TestClient(create_app(str(tmp / "bench_rule.db"), redis_url=""))
        scenarios.append(_run_http_benchmark(sq_client, name="rule_sqlite", acct_id="acct-bench", warmup=warmup, count=count))

        # 2. Direct ML service inference benchmark (isolated model predict loop)
        svc = OnlineInferenceService(tracking_dir, predict_timeout_s=0.5)
        tx_probe = Transaction(event_id=uuid4(), account_id="acct-bench", occurred_at=now, amount_minor=85000, currency="USD")
        for _ in range(warmup):
            svc.predict(tx_probe, prior_count_24h=3, prior_amount_minor_24h=90000)
        ml_lats = []
        t0_ml = perf_counter()
        for _ in range(count):
            ts = perf_counter()
            svc.predict(tx_probe, prior_count_24h=3, prior_amount_minor_24h=90000)
            ml_lats.append((perf_counter() - ts) * 1000.0)
        scenarios.append(_summarize("ml_predict_isolated", ml_lats, perf_counter() - t0_ml, 0, extra={"candidate": svc.status()["candidate_name"]}))

        # 3. Live Redis + PostgreSQL scenarios when configured (CI / Docker)
        if redis_url:
            from feature_store import RedisFeatureStore
            fs = RedisFeatureStore(redis_url)
            acct_live = "acct-bench-live"
            for k in fs.client.scan_iter(f"aegis:fs:*:acct:{acct_live}*"):
                fs.client.delete(k)
            for i in range(6):
                fs.record_event(
                    event_id=str(uuid4()),
                    account_id=acct_live,
                    occurred_at=now - timedelta(minutes=30 - i * 4),
                    amount_minor=20000 + i * 5000,
                    kafka_offset=i + 1,
                    updated_at=now,
                )
            for _ in range(warmup):
                fs.read_features(acct_live, now + timedelta(minutes=1), now=now + timedelta(minutes=1))
            r_lats = []
            t0_r = perf_counter()
            for _ in range(count):
                f_got = fs.read_features(acct_live, now + timedelta(minutes=1), now=now + timedelta(minutes=1))
                r_lats.append(f_got.redis_read_ms)
            scenarios.append(_summarize("redis_feature_read_hit", r_lats, perf_counter() - t0_r, 0, extra={"hit_rate": fs.metrics()["hit_rate"]}))

            if db_url:
                c_rule_pg = TestClient(create_app(db_url, redis_url=redis_url, serving_mode="rule"))
                scenarios.append(_run_http_benchmark(c_rule_pg, name="rule_postgres_redis", acct_id=acct_live, warmup=warmup, count=count))

                c_ml_pg = TestClient(create_app(db_url, redis_url=redis_url, serving_mode="ml_experimental", mlflow_tracking_dir=tracking_dir))
                scenarios.append(_run_http_benchmark(c_ml_pg, name="ml_experimental_postgres_redis", acct_id=acct_live, warmup=warmup, count=count))

                c_sh_pg = TestClient(create_app(db_url, redis_url=redis_url, serving_mode="rule", mlflow_tracking_dir=tracking_dir, shadow_mode=True))
                scenarios.append(_run_http_benchmark(c_sh_pg, name="rule_shadow_postgres_redis", acct_id=acct_live, warmup=warmup, count=count))

                scenarios.append(_run_http_benchmark(c_ml_pg, name="concurrent_4w_ml_postgres_redis", acct_id=acct_live, warmup=10, count=count, workers=4))

        report = {
            "generated_utc": datetime.now(UTC).isoformat(),
            "scope": "Single-node controlled benchmark (FastAPI TestClient/in-process + local or Compose backing stores; not multi-host distributed throughput)",
            "environment": {
                "platform": platform.platform(),
                "machine": platform.machine(),
                "cpu_count": os.cpu_count(),
                "python_version": platform.python_version(),
                "postgres_configured": bool(db_url and db_url.startswith("postgresql")),
                "redis_configured": bool(redis_url),
                "model_version": f"v{gate['version']}",
                "warmup_requests": warmup,
                "measured_requests": count,
            },
            "scenarios": scenarios,
        }
        if output is not None:
            output.parent.mkdir(parents=True, exist_ok=True)
            output.write_text(json.dumps(report, indent=2), encoding="utf-8")
        print("D5_BENCHMARK_COMPLETE", json.dumps(report), flush=True)
        compact = {
            "env": report["environment"]["platform"],
            "pg": report["environment"]["postgres_configured"],
            "redis": report["environment"]["redis_configured"],
            "results": [
                {"name": s["scenario"], "p50_ms": s["p50_ms"], "p95_ms": s["p95_ms"], "p99_ms": s["p99_ms"], "rps": s["rps"], "err": s["error_rate"], "hit": s.get("cache_hit_rate")}
                for s in scenarios
            ],
        }
        print(f"::notice::D5_BENCHMARK_SUMMARY {json.dumps(compact)}", flush=True)
        return report


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--count", type=int, default=120)
    parser.add_argument("--warmup", type=int, default=20)
    parser.add_argument("--output", type=Path, default=None)
    args = parser.parse_args()
    try:
        run_benchmarks(count=args.count, warmup=args.warmup, output=args.output)
    except Exception as exc:
        tb = traceback.format_exc()
        print(tb, flush=True)
        condensed = " | ".join(line.strip() for line in tb.strip().splitlines()[-4:])
        print(f"::error::{type(exc).__name__}: {condensed}", flush=True)
        raise
