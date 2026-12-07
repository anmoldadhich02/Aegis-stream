"""MLflow tracking, PyFunc packaging, promotion gating, and rollback for offline AegisStream models."""
from datetime import UTC, datetime
import json
import os
from pathlib import Path
import tempfile

import joblib
import mlflow
from mlflow.tracking import MlflowClient
import numpy as np
import pandas as pd

from offline_ml.data import digest
from offline_ml.experiment import prob


PROMOTION_CRITERIA = {
    "min_cost_opt_precision": 0.25,
    "min_cost_opt_recall": 0.40,
    "min_average_precision": 0.15,
    "max_ece": 0.05,
    "must_beat_baseline_cost": True,
    "require_live_schema_compatibility": True,
}

REGISTERED_MODEL_NAME = "aegis-fraud-offline-candidate"
EXPERIMENT_NAME = "aegisstream-fraud-offline"


class AegisCalibratedModel(mlflow.pyfunc.PythonModel):
    """MLflow PyFunc wrapper around a serialized AegisStream joblib bundle."""

    def load_context(self, context):
        self.bundle = joblib.load(context.artifacts["bundle_joblib"])

    def predict(self, context, model_input: pd.DataFrame) -> np.ndarray:
        return prob(self.bundle, model_input)


def configure_mlflow(tracking_dir: Path) -> tuple[str, MlflowClient]:
    """Configure an isolated SQLite-backed MLflow tracking and registry store."""
    tracking_dir = Path(tracking_dir).resolve()
    tracking_dir.mkdir(parents=True, exist_ok=True)
    uri = f"sqlite:///{tracking_dir / 'mlflow.db'}"
    mlflow.set_tracking_uri(uri)
    client = MlflowClient(tracking_uri=uri)
    if client.get_experiment_by_name(EXPERIMENT_NAME) is None:
        client.create_experiment(EXPERIMENT_NAME, artifact_location=(tracking_dir / "mlartifacts").as_uri())
    mlflow.set_experiment(EXPERIMENT_NAME)
    return uri, client


def log_offline_experiment(
    tracking_dir: Path,
    output_dir: Path,
    trigger: str = "manual",
) -> dict:
    """Log an offline_ml evaluation directory (manifest, evaluation, plots, card, models) to MLflow."""
    _, client = configure_mlflow(tracking_dir)
    output_dir = Path(output_dir).resolve()
    manifest = json.loads((output_dir / "manifest.json").read_text(encoding="utf-8"))
    evaluation = json.loads((output_dir / "evaluation.json").read_text(encoding="utf-8"))

    selected_name = evaluation["selected"]
    selected_metrics = evaluation["metrics"][selected_name]
    baseline_metrics = evaluation["metrics"]["Amount rule"]
    selected_cfg = manifest["configuration"][selected_name]
    bundle_path = output_dir / f"{selected_name}.joblib"
    if digest(bundle_path) != selected_cfg["artifact_sha256"]:
        raise ValueError("Candidate artifact SHA-256 mismatch before MLflow logging")

    with mlflow.start_run(run_name=f"{evaluation['source'].split('•')[0].strip()}-{selected_name}-{trigger}") as parent_run:
        mlflow.set_tags({
            "dataset_source": evaluation["source"],
            "dataset_sha256": evaluation["sha256"],
            "feature_version": evaluation.get("feature_version", "unknown"),
            "selected_model": selected_name,
            "deployment_boundary": "offline_only",
            "trigger": trigger,
            "git_sha": str(evaluation.get("git", "local")),
            "live_schema_compatible": str("V1" not in manifest.get("features", [])),
        })
        mlflow.log_params({
            "source": evaluation["source"],
            "dataset_sha256": evaluation["sha256"],
            "feature_version": evaluation.get("feature_version", "unknown"),
            "feature_count": len(manifest.get("features", [])),
            "seed": manifest.get("seed"),
            "selected_model": selected_name,
            "selected_hyperparams": selected_cfg.get("selected_hyperparams"),
            "threshold_cost_optimal": selected_cfg.get("threshold"),
            "artifact_sha256": selected_cfg.get("artifact_sha256"),
            "baseline_cost_units": baseline_metrics["cost_units"],
        })

        for metric_key in ("precision", "recall", "f1", "average_precision", "roc_auc", "brier", "brier_skill_score", "ece", "cost_units", "batch_us_per_row"):
            val = selected_metrics.get(metric_key)
            if val is not None:
                mlflow.log_metric(metric_key, float(val))
        mlflow.log_metric("baseline_cost_units", float(baseline_metrics["cost_units"]))
        mlflow.log_metric("validation_cost", float(evaluation["validation_cost"][selected_name]))

        ops = selected_metrics.get("operating_points", {})
        if "capacity_1pct" in ops:
            mlflow.log_metric("cap1pct_precision", float(ops["capacity_1pct"]["precision"]))
            mlflow.log_metric("cap1pct_recall", float(ops["capacity_1pct"]["recall"]))
        if "fpr_1pct" in ops:
            mlflow.log_metric("fpr1pct_recall", float(ops["fpr_1pct"]["recall"]))

        # Log shared evaluation artifacts and model card.
        for filename in ("manifest.json", "evaluation.json", "MODEL_CARD.md", "eda.png", "evaluation.png"):
            fpath = output_dir / filename
            if fpath.is_file():
                mlflow.log_artifact(str(fpath))

        # Log child challenger/baseline runs for direct comparison inside the experiment.
        for candidate_name, cand_metrics in evaluation["metrics"].items():
            with mlflow.start_run(run_name=f"candidate-{candidate_name}", nested=True):
                mlflow.set_tag("candidate_name", candidate_name)
                mlflow.set_tag("candidate_role", "baseline" if candidate_name in ("Amount rule", "Empirical baseline") else "challenger")
                if candidate_name in manifest["configuration"]:
                    mlflow.log_params({
                        "hyperparams": manifest["configuration"][candidate_name].get("selected_hyperparams"),
                        "artifact_sha256": manifest["configuration"][candidate_name].get("artifact_sha256"),
                    })
                for mk in ("precision", "recall", "f1", "average_precision", "roc_auc", "brier", "ece", "cost_units"):
                    if cand_metrics.get(mk) is not None:
                        mlflow.log_metric(mk, float(cand_metrics[mk]))

        # Log PyFunc model artifact for the selected candidate.
        mlflow.pyfunc.log_model(
            artifact_path="model",
            python_model=AegisCalibratedModel(),
            artifacts={"bundle_joblib": str(bundle_path)},
        )
        run_id = parent_run.info.run_id

    return {
        "run_id": run_id,
        "selected_model": selected_name,
        "artifact_sha256": selected_cfg["artifact_sha256"],
        "bundle_path": str(bundle_path),
        "metrics": selected_metrics,
        "baseline_cost_units": baseline_metrics["cost_units"],
        "dataset_sha256": evaluation["sha256"],
        "feature_version": evaluation.get("feature_version", "unknown"),
        "live_schema_compatible": "V1" not in manifest.get("features", []),
    }


def evaluate_promotion_gate(logged_run: dict) -> tuple[bool, list[str]]:
    """Evaluate candidate metrics and schema compatibility against pre-defined promotion criteria."""
    m = logged_run["metrics"]
    reasons = []
    if m["precision"] < PROMOTION_CRITERIA["min_cost_opt_precision"]:
        reasons.append(f"precision {m['precision']:.3f} < {PROMOTION_CRITERIA['min_cost_opt_precision']}")
    if m["recall"] < PROMOTION_CRITERIA["min_cost_opt_recall"]:
        reasons.append(f"recall {m['recall']:.3f} < {PROMOTION_CRITERIA['min_cost_opt_recall']}")
    ap = m.get("average_precision") or 0.0
    if ap < PROMOTION_CRITERIA["min_average_precision"]:
        reasons.append(f"average_precision {ap:.4f} < {PROMOTION_CRITERIA['min_average_precision']}")
    ece = m.get("ece")
    if ece is None or ece > PROMOTION_CRITERIA["max_ece"]:
        reasons.append(f"ece {ece} > {PROMOTION_CRITERIA['max_ece']}")
    if PROMOTION_CRITERIA["must_beat_baseline_cost"] and m["cost_units"] >= logged_run["baseline_cost_units"]:
        reasons.append(f"cost_units {m['cost_units']} >= baseline {logged_run['baseline_cost_units']}")
    if PROMOTION_CRITERIA["require_live_schema_compatibility"] and not logged_run["live_schema_compatible"]:
        reasons.append("off-contract PCA features (V1-V28) incompatible with live Transaction schema")
    return len(reasons) == 0, reasons


def _append_lifecycle_event(lifecycle_path: Path, event: dict):
    events = json.loads(lifecycle_path.read_text(encoding="utf-8")) if lifecycle_path.exists() else []
    events.insert(0, event)
    lifecycle_path.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.NamedTemporaryFile(mode="w", dir=lifecycle_path.parent, delete=False, encoding="utf-8") as tmp:
        json.dump(events[:50], tmp, indent=2)
        temp_name = tmp.name
    os.replace(temp_name, lifecycle_path)


def register_verify_and_gate(
    tracking_dir: Path,
    logged_run: dict,
    sample_x,
    auto_promote_if_eligible: bool = True,
) -> dict:
    """Register candidate in MLflow Registry, verify PyFunc reload parity, and enforce promotion gate."""
    _, client = configure_mlflow(tracking_dir)
    mv = mlflow.register_model(f"runs:/{logged_run['run_id']}/model", REGISTERED_MODEL_NAME)
    version = str(mv.version)

    # Verify MLflow PyFunc reload matches the local joblib bundle bit-for-bit.
    local_bundle = joblib.load(logged_run["bundle_path"])
    if digest(Path(logged_run["bundle_path"])) != logged_run["artifact_sha256"]:
        raise ValueError("Bundle artifact SHA-256 verification failed")
    reloaded = mlflow.pyfunc.load_model(f"models:/{REGISTERED_MODEL_NAME}/{version}")
    if not np.array_equal(prob(local_bundle, sample_x), reloaded.predict(sample_x)):
        raise AssertionError("Reloaded MLflow model predictions differ from serialized joblib bundle")

    eligible, reasons = evaluate_promotion_gate(logged_run)
    client.set_model_version_tag(REGISTERED_MODEL_NAME, version, "dataset_sha256", logged_run["dataset_sha256"])
    client.set_model_version_tag(REGISTERED_MODEL_NAME, version, "feature_version", logged_run["feature_version"])
    client.set_model_version_tag(REGISTERED_MODEL_NAME, version, "artifact_sha256", logged_run["artifact_sha256"])

    lifecycle_path = Path(tracking_dir) / "lifecycle_events.json"
    now = datetime.now(UTC).isoformat()

    if not eligible:
        client.set_model_version_tag(REGISTERED_MODEL_NAME, version, "gate_status", "rejected")
        client.set_model_version_tag(REGISTERED_MODEL_NAME, version, "gate_reasons", "; ".join(reasons))
        client.set_registered_model_alias(REGISTERED_MODEL_NAME, "rejected-latest", version)
        _append_lifecycle_event(lifecycle_path, {
            "Model": REGISTERED_MODEL_NAME,
            "Version": str(version),
            "Action": "Rejected",
            "Candidate": logged_run["selected_model"],
            "Reason": "; ".join(reasons),
            "Recorded UTC": now,
        })
        return {"version": version, "promoted": False, "gate_status": "rejected", "reasons": reasons}

    if not auto_promote_if_eligible:
        client.set_model_version_tag(REGISTERED_MODEL_NAME, version, "gate_status", "pending_manual_approval")
        client.set_registered_model_alias(REGISTERED_MODEL_NAME, "challenger", version)
        _append_lifecycle_event(lifecycle_path, {
            "Model": REGISTERED_MODEL_NAME,
            "Version": str(version),
            "Action": "Staged (no auto-promote)",
            "Candidate": logged_run["selected_model"],
            "Reason": "Drift-triggered candidate requires explicit manual approval",
            "Recorded UTC": now,
        })
        return {"version": version, "promoted": False, "gate_status": "pending_manual_approval", "reasons": []}

    previous_champion = None
    try:
        previous_champion = client.get_model_version_by_alias(REGISTERED_MODEL_NAME, "champion").version
    except Exception:
        pass
    if previous_champion:
        client.set_model_version_tag(REGISTERED_MODEL_NAME, version, "previous_champion", str(previous_champion))
        client.set_registered_model_alias(REGISTERED_MODEL_NAME, "previous-champion", str(previous_champion))

    client.set_model_version_tag(REGISTERED_MODEL_NAME, version, "gate_status", "approved")
    client.set_registered_model_alias(REGISTERED_MODEL_NAME, "champion", version)
    _append_lifecycle_event(lifecycle_path, {
        "Model": REGISTERED_MODEL_NAME,
        "Version": str(version),
        "Action": "Promoted",
        "Candidate": logged_run["selected_model"],
        "Reason": f"Passed all promotion gates (previous champion: {previous_champion or 'none'})",
        "Recorded UTC": now,
    })
    return {
        "version": version,
        "promoted": True,
        "gate_status": "approved",
        "previous_champion": previous_champion,
        "reasons": [],
    }


def rollback_champion(tracking_dir: Path, target_version: str | None = None) -> dict:
    """Restore the MLflow champion alias to the prior champion version without touching live rule serving."""
    _, client = configure_mlflow(tracking_dir)
    current = client.get_model_version_by_alias(REGISTERED_MODEL_NAME, "champion")
    if target_version is None:
        target_version = current.tags.get("previous_champion")
        if not target_version:
            target_version = client.get_model_version_by_alias(REGISTERED_MODEL_NAME, "previous-champion").version
    client.set_registered_model_alias(REGISTERED_MODEL_NAME, "champion", str(target_version))
    client.set_model_version_tag(REGISTERED_MODEL_NAME, current.version, "gate_status", "rolled_back")
    _append_lifecycle_event(Path(tracking_dir) / "lifecycle_events.json", {
        "Model": REGISTERED_MODEL_NAME,
        "Version": str(target_version),
        "Action": "Rollback",
        "Candidate": f"restored from v{current.version}",
        "Reason": f"Rolled back champion alias from v{current.version} to v{target_version}",
        "Recorded UTC": datetime.now(UTC).isoformat(),
    })
    return {"rolled_back_from": str(current.version), "champion_version": str(target_version)}
