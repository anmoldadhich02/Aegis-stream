"""Feature/prediction drift monitoring, delayed evaluation tracking, and MLflow dashboard export."""
from datetime import UTC, datetime
import json
import os
from pathlib import Path
import tempfile

import numpy as np
from scipy import stats

from offline_ml.experiment import metric
from .tracking import EXPERIMENT_NAME, REGISTERED_MODEL_NAME, configure_mlflow


def population_stability_index(expected: np.ndarray, actual: np.ndarray, bins: int = 10) -> float:
    """Compute Population Stability Index (PSI) using reference quantile bin edges."""
    exp = np.asarray(expected, dtype=float)
    act = np.asarray(actual, dtype=float)
    exp = exp[np.isfinite(exp)]
    act = act[np.isfinite(act)]
    if len(exp) == 0 or len(act) == 0:
        return 0.0
    edges = np.unique(np.quantile(exp, np.linspace(0.0, 1.0, bins + 1)))
    if len(edges) < 2:
        return 0.0
    edges[0] = -np.inf
    edges[-1] = np.inf
    exp_counts, _ = np.histogram(exp, bins=edges)
    act_counts, _ = np.histogram(act, bins=edges)
    exp_pct = np.clip(exp_counts / max(1, len(exp)), 1e-6, 1.0)
    act_pct = np.clip(act_counts / max(1, len(act)), 1e-6, 1.0)
    return float(np.sum((act_pct - exp_pct) * np.log(act_pct / exp_pct)))


def monitor_drift_and_outcomes(
    tracking_dir: Path,
    ref_x,
    cur_x,
    ref_probs: np.ndarray,
    cur_probs: np.ndarray,
    ref_metrics: dict,
    cur_y: np.ndarray,
    cur_actions: np.ndarray,
    psi_threshold: float = 0.25,
    degradation_threshold: float = 0.10,
) -> dict:
    """Monitor feature PSI, score PSI, and delayed ground-truth precision/recall degradation."""
    feature_psis = {}
    for col in ref_x.columns:
        if col.startswith("V"):
            continue
        feature_psis[col] = population_stability_index(ref_x[col].to_numpy(), cur_x[col].to_numpy())
    max_feat, max_feat_psi = max(feature_psis.items(), key=lambda kv: kv[1])
    score_psi = population_stability_index(ref_probs, cur_probs)
    _, score_ks_p = stats.ks_2samp(ref_probs, cur_probs)

    cur_eval = metric(np.asarray(cur_y, dtype=int), np.asarray(cur_actions, dtype=bool), cur_probs)
    precision_drop = float(ref_metrics["precision"] - cur_eval["precision"])
    recall_drop = float(ref_metrics["recall"] - cur_eval["recall"])

    feature_drift_alert = max_feat_psi >= psi_threshold
    score_drift_alert = score_psi >= psi_threshold
    perf_alert = (precision_drop >= degradation_threshold) or (recall_drop >= degradation_threshold)
    trigger_retraining = bool(feature_drift_alert or score_drift_alert or perf_alert)

    report = {
        "Observed UTC": datetime.now(UTC).isoformat(),
        "Max feature": max_feat,
        "Max feature PSI": round(max_feat_psi, 4),
        "Score PSI": round(score_psi, 4),
        "Score KS p": round(float(score_ks_p), 6),
        "Precision drop": round(precision_drop, 4),
        "Recall drop": round(recall_drop, 4),
        "Drift alert": trigger_retraining,
        "Trigger retraining": trigger_retraining,
        "Auto promoted": False,
        "feature_psis": {k: round(v, 4) for k, v in feature_psis.items()},
        "current_precision": round(cur_eval["precision"], 4),
        "current_recall": round(cur_eval["recall"], 4),
    }

    drift_path = Path(tracking_dir) / "drift_measurements.json"
    rows = json.loads(drift_path.read_text(encoding="utf-8")) if drift_path.exists() else []
    summary_row = {k: v for k, v in report.items() if k != "feature_psis"}
    rows.insert(0, summary_row)
    with tempfile.NamedTemporaryFile(mode="w", dir=Path(tracking_dir), delete=False, encoding="utf-8") as tmp:
        json.dump(rows[:30], tmp, indent=2)
        temp_name = tmp.name
    os.replace(temp_name, drift_path)
    return report


def export_mlflow_status(tracking_dir: Path, output_path: Path) -> dict:
    """Query MLflow tracking/registry & drift logs and write a read-only JSON export for /console."""
    _, client = configure_mlflow(tracking_dir)
    exp = client.get_experiment_by_name(EXPERIMENT_NAME)
    runs = client.search_runs(
        experiment_ids=[exp.experiment_id],
        filter_string="tags.deployment_boundary = 'offline_only'",
        order_by=["attributes.start_time DESC"],
        max_results=30,
    )
    exp_rows = [
        {
            "Run ID": r.info.run_id[:8],
            "Run name": r.info.run_name,
            "Candidate": r.data.tags.get("selected_model"),
            "Feature version": r.data.params.get("feature_version"),
            "PR-AUC": round(r.data.metrics["average_precision"], 4) if "average_precision" in r.data.metrics else None,
            "Cost": int(r.data.metrics["cost_units"]) if "cost_units" in r.data.metrics else None,
            "Trigger": r.data.tags.get("trigger"),
        }
        for r in runs
    ]

    reg_rows = []
    versions = client.search_model_versions(f"name='{REGISTERED_MODEL_NAME}'")
    try:
        reg_model = client.get_registered_model(REGISTERED_MODEL_NAME)
        aliases_by_version = {}
        for alias, ver in (reg_model.aliases or {}).items():
            aliases_by_version.setdefault(str(ver), []).append(alias)
    except Exception:
        aliases_by_version = {}

    for mv in sorted(versions, key=lambda v: int(v.version), reverse=True):
        reg_rows.append({
            "Model": mv.name,
            "Version": f"v{mv.version}",
            "Aliases": ", ".join(sorted(aliases_by_version.get(str(mv.version), []))) or "none",
            "Gate status": mv.tags.get("gate_status", "unknown"),
            "Feature version": mv.tags.get("feature_version"),
            "Run ID": mv.run_id[:8],
        })

    drift_path = Path(tracking_dir) / "drift_measurements.json"
    drift_rows = json.loads(drift_path.read_text(encoding="utf-8")) if drift_path.exists() else []
    lifecycle_path = Path(tracking_dir) / "lifecycle_events.json"
    lifecycle_rows = json.loads(lifecycle_path.read_text(encoding="utf-8")) if lifecycle_path.exists() else []

    payload = {
        "MLflow experiments": exp_rows,
        "Model versions": reg_rows,
        "Drift measurements": drift_rows,
        "Promotion and rollback history": lifecycle_rows,
    }
    output_path = Path(output_path)
    output_path.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.NamedTemporaryFile(mode="w", dir=output_path.parent, delete=False, encoding="utf-8") as tmp:
        json.dump(payload, tmp, indent=2)
        temp_name = tmp.name
    os.replace(temp_name, output_path)
    return payload
