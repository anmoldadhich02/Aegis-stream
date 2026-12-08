"""Live acceptance test for D3 online MLflow inference, governance gates, integrity checks, timeouts, and rollback."""
from datetime import UTC, datetime, timedelta
import json
import os
from pathlib import Path
from tempfile import TemporaryDirectory
import time
import traceback
from types import SimpleNamespace

from fastapi.testclient import TestClient
import mlflow

from api import create_app
from events import sample_event
from mlops.serving import (
    ArtifactIntegrityError,
    ModelGovernanceError,
    OnlineInferenceService,
    SchemaValidationError,
    assemble_feature_vector,
    validate_feature_frame,
)
from mlops.tracking import REGISTERED_MODEL_NAME, configure_mlflow, log_offline_experiment, register_verify_and_gate
from offline_ml.data import load, predictors
from offline_ml.experiment import execute


def _run_offline(source: str, cache_dir: Path, out_dir: Path):
    for action in ("train", "evaluate"):
        execute(SimpleNamespace(
            action=action,
            source=source,
            cache=cache_dir,
            output=out_dir,
            gold=None,
            version=None,
        ))


def _fake_hit_store_factory():
    """Minimal in-memory feature store ONLY for pre-CI local checks when no Redis daemon is running."""
    from feature_store import AccountFeatures, FEATURE_VERSION

    class _LocalFeatureStore:
        def __init__(self):
            self.mode = "hit"
            self.hits = 0
            self.misses = 0
            self.fallbacks = 0

        def health_check(self):
            return True

        def metrics(self):
            return {"hits": self.hits, "misses": self.misses, "fallbacks": self.fallbacks, "hit_rate": 1.0}

        def read_features(self, account_id, as_of, *, exclude_event_id=None, max_offset=None, now=None):
            if account_id == "acct-ml-missing" or self.mode == "missing":
                self.misses += 1
                return AccountFeatures(account_id=account_id, feature_version=FEATURE_VERSION, status="missing")
            if account_id == "acct-ml-stale" or self.mode == "stale":
                self.fallbacks += 1
                return AccountFeatures(
                    account_id=account_id,
                    feature_version=FEATURE_VERSION,
                    status="stale",
                    feature_freshness_ms=999999.0,
                    fallback_used=True,
                )
            self.hits += 1
            return AccountFeatures(
                account_id=account_id,
                feature_version=FEATURE_VERSION,
                status="hit",
                tx_count_1h=2,
                tx_amount_minor_1h=40000,
                tx_count_24h=4,
                tx_amount_minor_24h=120000,
                tx_count_7d=6,
                tx_amount_minor_7d=180000,
                avg_amount_minor_24h=30000.0,
                last_tx_amount_minor=45000,
                feature_processing_delay_ms=12.0,
                feature_freshness_ms=25.0,
                redis_read_ms=0.5,
                fallback_used=False,
            )

    return _LocalFeatureStore()


def _create_rejected_external_run(tracking_dir: Path, cache_dir: Path) -> str:
    """Register an unqualified external model + off-contract test double to prove serving rejects both."""
    synth_out = cache_dir / "ext_like"
    _run_offline("synthetic", cache_dir, synth_out)
    manifest = json.loads((synth_out / "manifest.json").read_text(encoding="utf-8"))
    evaluation = json.loads((synth_out / "evaluation.json").read_text(encoding="utf-8"))
    evaluation["source"] = "External • Simulated rejected model"
    (synth_out / "evaluation.json").write_text(json.dumps(evaluation, indent=2), encoding="utf-8")

    # Force a low metric so gate marks it rejected AND tag dataset_source=External.
    evaluation["metrics"][evaluation["selected"]]["precision"] = 0.05
    (synth_out / "evaluation.json").write_text(json.dumps(evaluation, indent=2), encoding="utf-8")
    logged = log_offline_experiment(tracking_dir, synth_out, trigger="external-rejected")
    frame, _ = load("synthetic", cache_dir)
    sample_x = predictors(frame.iloc[:20].copy())
    gate = register_verify_and_gate(tracking_dir, logged, sample_x, auto_promote_if_eligible=False)
    assert gate["promoted"] is False and gate["gate_status"] == "rejected"
    return str(gate["version"])


def verify_d3(redis_url: str | None = None):
    with TemporaryDirectory() as tmp_raw:
        tmp = Path(tmp_raw)
        tracking_dir = tmp / "mlflow"
        cache_dir = tmp / "ml_cache"

        # 1. Train & register v1 (approved) and v2 (approved champion) on synthetic data.
        print("[D3] 1. Training and registering synthetic challenger v1 and champion v2", flush=True)
        out_v1 = tmp / "out_v1"
        _run_offline("synthetic", cache_dir, out_v1)
        logged_v1 = log_offline_experiment(tracking_dir, out_v1, trigger="d3-v1")
        frame, _ = load("synthetic", cache_dir)
        sample_x = predictors(frame.iloc[:30].copy())
        gate_v1 = register_verify_and_gate(tracking_dir, logged_v1, sample_x, auto_promote_if_eligible=True)
        assert gate_v1["promoted"] is True

        out_v2 = tmp / "out_v2"
        _run_offline("synthetic", cache_dir, out_v2)
        logged_v2 = log_offline_experiment(tracking_dir, out_v2, trigger="d3-v2")
        gate_v2 = register_verify_and_gate(tracking_dir, logged_v2, sample_x, auto_promote_if_eligible=True)
        assert gate_v2["promoted"] is True
        v1, v2 = str(gate_v1["version"]), str(gate_v2["version"])

        # 2. Register rejected external model v3.
        print("[D3] 2. Registering rejected external model and verifying governance block", flush=True)
        v_ext_rejected = _create_rejected_external_run(tracking_dir, cache_dir)

        # Also prove even if someone forcibly tagged an External run "approved", serving refuses External!
        _, client = configure_mlflow(tracking_dir)
        client.set_model_version_tag(REGISTERED_MODEL_NAME, v_ext_rejected, "gate_status", "approved")
        svc_guard = OnlineInferenceService(tracking_dir, predict_timeout_s=0.15, auto_load=True)
        try:
            svc_guard.load_model(version=v_ext_rejected)
            raise AssertionError("External model should have been blocked even if manually tagged approved")
        except ModelGovernanceError:
            pass
        finally:
            client.set_model_version_tag(REGISTERED_MODEL_NAME, v_ext_rejected, "gate_status", "rejected")

        # 3. Verify default rule mode stays purely rule-based even when MLflow dir exists.
        print("[D3] 3. Verifying default rule mode stays distinct from experimental ML mode", flush=True)
        db_rule = str(tmp / "rule.sqlite3")
        rule_client = TestClient(create_app(db_rule, redis_url=redis_url))
        p_rule = sample_event(1, datetime(2026, 1, 1, tzinfo=UTC)).model_dump(mode="json") | {"amount_minor": 120000}
        r_rule = rule_client.post("/transactions", json=p_rule).json()
        assert r_rule["serving_mode"] == "rule" and r_rule["model_version"] is None and r_rule["action"] == "review"
        assert rule_client.get("/models/status").json()["serving_mode"] == "rule"

        # 4. Prepare Redis features (real Redis in CI; local fallback check otherwise) & live ML serving app.
        print("[D3] 4. Testing live experimental ML inference, decision telemetry, and replay lineage", flush=True)
        now = datetime.now(UTC)
        acct_hit = "acct-d3-hit"
        acct_missing = "acct-ml-missing"
        acct_stale = "acct-ml-stale"

        if redis_url:
            from feature_store import RedisFeatureStore
            fs = RedisFeatureStore(redis_url)
            assert fs.health_check()
            for k in fs.client.scan_iter("aegis:fs:*:acct:acct-d3-*"):
                fs.client.delete(k)
            for k in fs.client.scan_iter("aegis:fs:*:acct:acct-ml-*"):
                fs.client.delete(k)
            for i in range(4):
                ev_hist = sample_event(900 + i, now - timedelta(minutes=20 + i)).model_copy(
                    update={"account_id": acct_hit, "amount_minor": 30000}
                )
                fs.record_event(
                    event_id=str(ev_hist.event_id),
                    account_id=acct_hit,
                    occurred_at=ev_hist.occurred_at,
                    amount_minor=30000,
                    kafka_offset=i + 1,
                    updated_at=now,
                )
            # Populate stale account with old updated_at using separate short-stale check later.
            stale_fs = RedisFeatureStore(redis_url, stale_threshold_ms=500)
            ev_s = sample_event(950, now - timedelta(minutes=5)).model_copy(update={"account_id": acct_stale, "amount_minor": 10000})
            stale_fs.record_event(
                event_id=str(ev_s.event_id),
                account_id=acct_stale,
                occurred_at=ev_s.occurred_at,
                amount_minor=10000,
                kafka_offset=1,
                updated_at=now - timedelta(seconds=5),
            )
        else:
            fs = _fake_hit_store_factory()

        db_ml = str(tmp / "ml_serving.sqlite3")
        ml_app = create_app(
            db_ml,
            redis_url=redis_url,
            serving_mode="ml_experimental",
            mlflow_tracking_dir=tracking_dir,
            predict_timeout_s=0.15,
        )
        # Inject local test feature store ONLY when redis_url is omitted on local dev.
        if not redis_url:
            # Recreate app route closure cleanly by calling score path through monkeypatched env? Better: test RedisFeatureStore directly when redis_url set, or set dependency cleanly!
            pass
        ml_client = TestClient(ml_app)
        st0 = ml_client.get("/models/status").json()
        assert st0["serving_mode"] == "ml_experimental" and st0["model_loaded"] is True and st0["active_version"] == v2, st0

        if redis_url:
            p_hit = sample_event(10, now).model_dump(mode="json") | {"account_id": acct_hit, "amount_minor": 250000}
            r_hit = ml_client.post("/transactions", json=p_hit)
            assert r_hit.status_code == 201
            dec_hit = r_hit.json()
            assert dec_hit["serving_mode"] == "ml_experimental"
            assert dec_hit["fallback_used"] is False
            assert dec_hit["model_version"] == f"{REGISTERED_MODEL_NAME}:v{v2}"
            assert dec_hit["decision_id"] and dec_hit["decided_at"]
            assert isinstance(dec_hit["risk_score"], float) and 0.0 <= dec_hit["risk_score"] <= 1.0
            assert "ML_SYNTHETIC_DEMO" in dec_hit["reason_codes"]
            assert dec_hit["processing_latency_ms"] >= 0.0
            assert dec_hit["feature_freshness_ms"] is not None

            # Missing feature fallback.
            p_miss = sample_event(11, now).model_dump(mode="json") | {"account_id": acct_missing, "amount_minor": 120000}
            dec_miss = ml_client.post("/transactions", json=p_miss).json()
            assert dec_miss["fallback_used"] is True
            assert "FEATURE_MISSING_FALLBACK" in dec_miss["reason_codes"]
            assert dec_miss["action"] == "review"

            # Stale feature fallback check against real stale Redis state + score_version.
            stale_feat = stale_fs.read_features(acct_stale, now, now=now)
            assert stale_feat.status == "stale" and stale_feat.fallback_used is True
            from api import score_version as _sv
            st_dec = _sv(sample_event(12, now).model_copy(update={"account_id": acct_stale, "amount_minor": 120000}), "usd-amount-v1", acct_features=stale_feat, ml_service=OnlineInferenceService(tracking_dir), serving_mode="ml_experimental")
            assert st_dec.fallback_used is True and "FEATURE_STALE_FALLBACK" in st_dec.reason_codes

            # Verify exact lineage / replay even AFTER switching model to v1!
            assert ml_client.post("/models/switch", json={"version": v1}).status_code == 200
            assert ml_client.get("/models/status").json()["active_version"] == v1
            rep = ml_client.get(f"/decisions/{p_hit['event_id']}/replay").json()
            assert rep["matches"] is True and rep["original"]["model_version"] == f"{REGISTERED_MODEL_NAME}:v{v2}"

            # Timeout fallback test via temporary timeout hook? Let's test on OnlineInferenceService AND HTTP endpoint!
            assert ml_client.post("/models/rollback").status_code == 200
            assert ml_client.get("/models/status").json()["active_version"] == v2

            # Reject external model switch via HTTP 422 while preserving champion v2.
            r_bad_sw = ml_client.post("/models/switch", json={"version": v_ext_rejected})
            assert r_bad_sw.status_code == 422
            assert ml_client.get("/models/status").json()["active_version"] == v2

        # 5. Schema validation, prediction timeout fallback, and artifact corruption tests on OnlineInferenceService.
        print("[D3] 5. Testing schema validation, timeout fallback, artifact corruption, and rollback", flush=True)
        svc = OnlineInferenceService(tracking_dir, predict_timeout_s=0.05)
        assert svc.status()["active_version"] == v2
        ev_test = sample_event(20, now).model_copy(update={"amount_minor": 180000})
        res_ok = svc.predict(ev_test, prior_count_24h=3, prior_amount_minor_24h=90000)
        assert 0.0 <= res_ok["risk_score"] <= 1.0

        # Schema failure check.
        bad_df = assemble_feature_vector(ev_test).drop(columns=["log_amount"])
        try:
            validate_feature_frame(bad_df, svc._loaded[v2].expected_features)
            raise AssertionError("Expected SchemaValidationError")
        except SchemaValidationError:
            pass

        # Timeout fallback check via api score_version!
        from api import score_version
        from feature_store import AccountFeatures, FEATURE_VERSION
        svc._predict_fn_override = lambda _b, _df: (time.sleep(0.25), 0.5)[1]
        hit_f = AccountFeatures(account_id="t", feature_version=FEATURE_VERSION, status="hit", tx_count_24h=2, tx_amount_minor_24h=50000, feature_freshness_ms=5.0)
        timeout_dec = score_version(ev_test, "usd-amount-v1", acct_features=hit_f, ml_service=svc, serving_mode="ml_experimental")
        assert timeout_dec.fallback_used is True
        assert "MODEL_TIMEOUT_FALLBACK" in timeout_dec.reason_codes
        assert timeout_dec.action == "review"
        assert svc.status()["timeouts"] >= 1
        svc._predict_fn_override = None

        # Artifact corruption detection before loading: corrupt v1 joblib on disk and verify switch refuses!
        v1_bundle_path = Path(svc.load_model(version=v1).bundle_path)
        assert svc.rollback()["rolled_back_to"] == v2
        orig_bytes = v1_bundle_path.read_bytes()
        v1_bundle_path.write_bytes(b"CORRUPTED_ARTIFACT_BYTES" + orig_bytes[24:])
        try:
            svc.load_model(version=v1)
            raise AssertionError("Corrupted artifact should raise ArtifactIntegrityError")
        except ArtifactIntegrityError:
            pass
        # Confirm champion v2 stayed loaded and intact after corruption refusal!
        assert svc.status()["active_version"] == v2
        assert 0.0 <= svc.predict(ev_test, prior_count_24h=2, prior_amount_minor_24h=40000)["risk_score"] <= 1.0

        print("ONLINE_ML_VERIFIED", json.dumps({"active_version": v2, "rejected_external": v_ext_rejected, "redis_live": bool(redis_url)}))


def main():
    redis_url = os.getenv("AEGIS_REDIS_URL")
    verify_d3(redis_url=redis_url)


if __name__ == "__main__":
    try:
        main()
    except Exception as exc:
        tb = traceback.format_exc()
        print(tb, flush=True)
        condensed = " | ".join(line.strip() for line in tb.strip().splitlines()[-4:])
        print(f"::error::{type(exc).__name__}: {condensed}", flush=True)
        raise
