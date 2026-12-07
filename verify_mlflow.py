"""Live acceptance test for C3 MLflow tracking, PyFunc reload, rejection, promotion, drift, and rollback."""
import json
import os
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace

from fastapi.testclient import TestClient
from mlflow.tracking import MlflowClient
import numpy as np

from api import create_app
from events import sample_event
from mlops.monitoring import export_mlflow_status, monitor_drift_and_outcomes
from mlops.tracking import (
    REGISTERED_MODEL_NAME,
    configure_mlflow,
    log_offline_experiment,
    register_verify_and_gate,
    rollback_champion,
)
from offline_ml.data import load, predictors, split
from offline_ml.experiment import execute, prob
import joblib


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


def main():
    with TemporaryDirectory() as tmp:
        base = Path(tmp)
        cache_dir = Path(os.environ.get("AEGIS_ML_CACHE", str(base / "cache")))
        tracking_dir = base / "mlflow_store"
        status_path = base / "mlflow-status.json"
        _, client = configure_mlflow(tracking_dir)

        # 1. External dataset (causal Time+Amount): log to MLflow and verify candidate REJECTION.
        ext_out = base / "ext_out"
        _run_offline("external", cache_dir, ext_out)
        f_ext, _ = load("external", cache_dir)
        (_, _, ext_test), _ = split(f_ext)
        x_ext_sample = predictors(f_ext).loc[ext_test[:50]]
        ext_run = log_offline_experiment(tracking_dir, ext_out, trigger="scheduled")
        ext_gate = register_verify_and_gate(tracking_dir, ext_run, x_ext_sample)
        assert ext_gate["promoted"] is False and ext_gate["gate_status"] == "rejected", ext_gate
        assert ext_gate["version"] == "1"

        # 2. Fixture dataset v1: passes gate, PyFunc reload parity verified, promoted to champion (v2).
        fix_out = base / "fix_out"
        _run_offline("fixture", cache_dir, fix_out)
        f_fix, _ = load("fixture", cache_dir)
        tr_ix, val_ix, te_ix = split(f_fix)[0]
        x_fix = predictors(f_fix)
        fix_run = log_offline_experiment(tracking_dir, fix_out, trigger="baseline_eval")
        fix_gate = register_verify_and_gate(tracking_dir, fix_run, x_fix.loc[te_ix])
        assert fix_gate["promoted"] is True and fix_gate["gate_status"] == "approved", fix_gate
        champ_v2 = client.get_model_version_by_alias(REGISTERED_MODEL_NAME, "champion")
        assert str(champ_v2.version) == str(fix_gate["version"]) == "2"

        # 3. Drift monitoring on shifted features & degraded delayed outcomes -> triggers retraining WITHOUT auto-promotion.
        bundle = joblib.load(fix_run["bundle_path"])
        ref_x = x_fix.loc[val_ix]
        ref_probs = prob(bundle, ref_x)
        shifted_x = x_fix.loc[te_ix].copy()
        shifted_x["log_amount"] = shifted_x["log_amount"] + 3.0
        shifted_x["log_prior_sum"] = shifted_x["log_prior_sum"] + 2.5
        shifted_probs = prob(bundle, shifted_x)
        y_te = f_fix.loc[te_ix, "y"].astype(int).to_numpy()
        degraded_actions = np.zeros_like(y_te, dtype=bool)
        drift_report = monitor_drift_and_outcomes(
            tracking_dir,
            ref_x,
            shifted_x,
            ref_probs,
            shifted_probs,
            fix_run["metrics"],
            y_te,
            degraded_actions,
        )
        assert drift_report["Drift alert"] is True and drift_report["Trigger retraining"] is True
        assert drift_report["Auto promoted"] is False

        # Retrain candidate triggered by drift alert; stage without auto-promotion, confirm champion stays v2.
        retrain_run = log_offline_experiment(tracking_dir, fix_out, trigger="drift_alert")
        retrain_staged = register_verify_and_gate(
            tracking_dir, retrain_run, x_fix.loc[te_ix], auto_promote_if_eligible=False
        )
        assert retrain_staged["promoted"] is False and retrain_staged["gate_status"] == "pending_manual_approval"
        assert str(client.get_model_version_by_alias(REGISTERED_MODEL_NAME, "champion").version) == "2"

        # 4. Controlled promotion of challenger v4, followed by rollback to v2.
        challenger_run = log_offline_experiment(tracking_dir, fix_out, trigger="manual_promotion")
        challenger_gate = register_verify_and_gate(tracking_dir, challenger_run, x_fix.loc[te_ix], auto_promote_if_eligible=True)
        assert challenger_gate["promoted"] is True and str(challenger_gate["previous_champion"]) == "2"
        assert str(client.get_model_version_by_alias(REGISTERED_MODEL_NAME, "champion").version) == str(challenger_gate["version"])

        rb = rollback_champion(tracking_dir)
        assert str(rb["champion_version"]) == "2"
        assert str(client.get_model_version_by_alias(REGISTERED_MODEL_NAME, "champion").version) == "2"

        # 5. Export MLflow telemetry and verify /console parity AND untouched live rule serving.
        exported = export_mlflow_status(tracking_dir, status_path)
        assert len(exported["MLflow experiments"]) >= 4
        assert len(exported["Model versions"]) >= 4
        assert len(exported["Drift measurements"]) >= 1
        assert [e["Action"] for e in exported["Promotion and rollback history"]][:3] == [
            "Rollback",
            "Promoted",
            "Staged (no auto-promote)",
        ]

        os.environ["AEGIS_MLFLOW_STATUS"] = str(status_path)
        api_client = TestClient(create_app(str(base / "api.db")))
        ops = api_client.get("/console").json()["operations"]
        assert ops["MLflow experiments"] == exported["MLflow experiments"]
        assert ops["Model versions"] == exported["Model versions"]
        assert ops["Drift measurements"] == exported["Drift measurements"]
        assert ops["Promotion and rollback history"] == exported["Promotion and rollback history"]

        # Verify live serving remains deterministic usd-amount-v1 (never replaced by experimental ML models).
        from datetime import UTC, datetime
        sample_tx = sample_event(5, datetime(2026, 1, 1, tzinfo=UTC)).model_copy(update={"amount_minor": 100000})
        decision = api_client.post("/transactions", json=sample_tx.model_dump(mode="json")).json()
        assert decision["rule_version"] == "usd-amount-v1" and decision["action"] == "review"

        print(
            "MLFLOW_VERIFIED",
            json.dumps({
                "rejected_version": ext_gate["version"],
                "promoted_champion": "2",
                "rolled_back_from": rb["rolled_back_from"],
                "restored_champion": rb["champion_version"],
                "drift_max_feature_psi": drift_report["Max feature PSI"],
                "experiments_logged": len(exported["MLflow experiments"]),
                "live_rule_version": decision["rule_version"],
            }),
        )


if __name__ == "__main__":
    main()
