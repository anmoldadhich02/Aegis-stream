"""Online MLflow model loading, artifact SHA-256 verification, schema validation, timeout, and fallback serving."""
from collections import deque
from concurrent.futures import ThreadPoolExecutor, TimeoutError as FuturesTimeoutError
from dataclasses import dataclass
from datetime import UTC, datetime
import json
import math
from pathlib import Path
from threading import Lock
from time import perf_counter
from typing import Any

import joblib
import numpy as np
import pandas as pd

from events import Transaction
from mlops.tracking import REGISTERED_MODEL_NAME, configure_mlflow, rollback_champion
from offline_ml.data import digest
from offline_ml.experiment import prob


class ModelGovernanceError(ValueError):
    """Raised when an unverified, rejected, or off-contract external model is requested."""


class ArtifactIntegrityError(ValueError):
    """Raised when a model artifact fails SHA-256 integrity verification before loading."""


class SchemaValidationError(ValueError):
    """Raised when input payload or assembled feature vector violates model contract."""


@dataclass
class LoadedModel:
    """Immutable snapshot of a validated, warmed-up online ML model."""

    model_name: str
    version: str
    candidate_name: str
    dataset_source: str
    feature_version: str
    artifact_sha256: str
    bundle_path: str
    threshold: float
    expected_features: list[str]
    bundle: dict


def assemble_feature_vector(
    event: Transaction,
    *,
    prior_count_24h: int = 0,
    prior_amount_minor_24h: int = 0,
    global_tx_5m: float = 0.0,
    global_tx_1h: float = 0.0,
    global_amt_ratio_1h: float = 0.0,
) -> pd.DataFrame:
    """Assemble live feature frame matching the offline_ml.data.predictors contract."""
    if event.amount_minor < 0 or not math.isfinite(event.amount_minor):
        raise SchemaValidationError("Transaction amount_minor must be finite and non-negative")
    amount = float(event.amount_minor) / 100.0
    t_sec = float(event.occurred_at.astimezone(UTC).timestamp())
    phase = 2.0 * math.pi * (t_sec % 86400.0) / 86400.0
    cents = int(round((amount - math.floor(amount)) * 100))
    log_amt = math.log1p(amount)

    log_count = math.log1p(max(0, int(prior_count_24h)))
    prior_sum = max(0, int(prior_amount_minor_24h)) / 100.0
    log_prior_sum = math.log1p(prior_sum)
    if prior_count_24h > 0:
        spending_dev = log_amt - math.log1p(prior_sum / float(prior_count_24h))
    else:
        spending_dev = float("nan")

    row = {
        "log_amount": log_amt,
        "phase_sin": math.sin(phase),
        "phase_cos": math.cos(phase),
        "phase_sin2": math.sin(2.0 * phase),
        "phase_cos2": math.cos(2.0 * phase),
        "is_zero_amount": float(amount == 0.0),
        "is_small_amount": float(amount <= 2.0),
        "is_round_amount": float(cents % 100 == 0),
        "cents_fraction": float(cents % 100) / 100.0,
        "global_tx_5m": float(global_tx_5m),
        "global_tx_1h": float(global_tx_1h),
        "global_amt_ratio_1h": float(global_amt_ratio_1h),
        "log_count": log_count,
        "log_prior_sum": log_prior_sum,
        "spending_deviation": spending_dev,
    }
    return pd.DataFrame([row])


def validate_feature_frame(df: pd.DataFrame, expected_features: list[str]) -> pd.DataFrame:
    """Verify exact feature contract, numeric types, and finite bounds before model invocation."""
    if df.empty or len(df) != 1:
        raise SchemaValidationError(f"Expected 1-row feature frame, got {len(df)}")
    missing = [col for col in expected_features if col not in df.columns]
    if missing:
        raise SchemaValidationError(f"Missing required model features: {missing}")
    ordered = df[expected_features]
    for col in expected_features:
        val = ordered[col].iloc[0]
        if col != "spending_deviation" and (pd.isna(val) or not np.isfinite(float(val))):
            raise SchemaValidationError(f"Feature {col} is non-finite or missing: {val}")
        if col == "spending_deviation" and not pd.isna(val) and not np.isfinite(float(val)):
            raise SchemaValidationError(f"Feature spending_deviation is infinite: {val}")
    return ordered


def _resolve_bundle_path(client, run_id: str, model_uri: str) -> Path:
    """Download MLflow model artifact cleanly and locate its serialized joblib bundle."""
    import mlflow

    local_dir = Path(mlflow.artifacts.download_artifacts(artifact_uri=model_uri))
    candidates = list(local_dir.rglob("*.joblib"))
    if not candidates:
        # Also check run root artifacts if stored outside model/artifacts
        alt_dir = Path(client.download_artifacts(run_id, "model"))
        candidates = list(alt_dir.rglob("*.joblib"))
    if not candidates:
        raise ArtifactIntegrityError(f"No .joblib bundle found in MLflow artifact {model_uri}")
    return candidates[0]


class OnlineInferenceService:
    """Manages verified MLflow model loading, warm-up, bounded-timeout inference, and rollback."""

    def __init__(
        self,
        tracking_dir: str | Path,
        *,
        model_name: str = REGISTERED_MODEL_NAME,
        alias: str = "champion",
        predict_timeout_s: float = 0.15,
        auto_load: bool = True,
    ):
        self.tracking_dir = Path(tracking_dir).resolve()
        self.model_name = model_name
        self.alias = alias
        self.predict_timeout_s = float(predict_timeout_s)
        self._lock = Lock()
        self._executor = ThreadPoolExecutor(max_workers=2, thread_name_prefix="aegis-ml-infer")
        self._loaded: dict[str, LoadedModel] = {}
        self._active_version: str | None = None
        self._history: list[str] = []
        self._last_error: str | None = None
        self._recent_global: deque[tuple[float, float]] = deque(maxlen=5000)
        self._stats = {
            "predictions": 0,
            "fallbacks": 0,
            "timeouts": 0,
            "schema_failures": 0,
            "load_failures": 0,
        }
        self._predict_fn_override = None  # Optional test hook for timeout fault injection
        if auto_load:
            try:
                self.load_model(alias=alias)
            except Exception as exc:
                self._last_error = f"{type(exc).__name__}: {exc}"
                self._stats["load_failures"] += 1

    def status(self) -> dict:
        with self._lock:
            active = self._loaded.get(self._active_version) if self._active_version else None
            stats = dict(self._stats)
            history = list(self._history)
            last_err = self._last_error
        return {
            "model_loaded": active is not None,
            "model_name": self.model_name,
            "active_version": active.version if active else None,
            "candidate_name": active.candidate_name if active else None,
            "dataset_source": active.dataset_source if active else None,
            "feature_version": active.feature_version if active else None,
            "artifact_sha256": active.artifact_sha256 if active else None,
            "threshold": active.threshold if active else None,
            "version_history": history,
            "last_error": last_err,
            **stats,
        }

    def load_model(self, *, version: str | None = None, alias: str | None = None) -> LoadedModel:
        """Load, govern-check, SHA-256 verify, and warm up a candidate model before activation."""
        try:
            _, client = configure_mlflow(self.tracking_dir)
            if version is not None:
                mv = client.get_model_version(self.model_name, str(version))
            else:
                mv = client.get_model_version_by_alias(self.model_name, alias or self.alias)

            gate_status = mv.tags.get("gate_status")
            if gate_status != "approved":
                raise ModelGovernanceError(
                    f"Model {self.model_name} v{mv.version} rejected by governance gate (gate_status={gate_status!r})"
                )

            run = client.get_run(mv.run_id)
            if run.data.tags.get("live_schema_compatible") != "True":
                raise ModelGovernanceError(
                    f"Model v{mv.version} uses off-contract schema incompatible with live transactions"
                )
            dataset_source = run.data.tags.get("dataset_source", "")
            if "external" in dataset_source.lower():
                raise ModelGovernanceError(
                    f"External model v{mv.version} ({dataset_source}) is barred from online promotion/serving"
                )

            expected_sha = mv.tags.get("artifact_sha256") or run.data.params.get("artifact_sha256")
            if not expected_sha:
                raise ArtifactIntegrityError(f"Model v{mv.version} lacks expected artifact_sha256 metadata")

            bundle_path = _resolve_bundle_path(client, mv.run_id, f"runs:/{mv.run_id}/model")
            actual_sha = digest(bundle_path)
            if actual_sha != expected_sha:
                raise ArtifactIntegrityError(
                    f"Artifact SHA-256 mismatch for v{mv.version}: expected {expected_sha}, got {actual_sha}"
                )

            bundle = joblib.load(bundle_path)
            model_obj = bundle.get("model")
            if "features" in bundle:
                expected_features = list(bundle["features"])
            elif hasattr(model_obj, "feature_names_in_"):
                expected_features = [str(c) for c in model_obj.feature_names_in_]
            else:
                expected_features = [
                    "log_amount", "phase_sin", "phase_cos", "phase_sin2", "phase_cos2",
                    "is_zero_amount", "is_small_amount", "is_round_amount", "cents_fraction",
                    "global_tx_5m", "global_tx_1h", "global_amt_ratio_1h",
                    "log_count", "log_prior_sum", "spending_deviation",
                ]
            raw_thr = bundle.get("threshold")
            if isinstance(raw_thr, dict) and "threshold" in raw_thr:
                threshold = float(raw_thr["threshold"])
            elif raw_thr is not None:
                threshold = float(raw_thr)
            else:
                threshold = 0.5

            # Warm-up inference with synthetic 1-row contract vector before exposing version live.
            warmup_tx = Transaction(
                event_id="00000000-0000-0000-0000-000000000000",
                account_id="warmup-acct",
                occurred_at=datetime(2026, 1, 1, tzinfo=UTC),
                amount_minor=50000,
                currency="USD",
            )
            warmup_df = validate_feature_frame(
                assemble_feature_vector(warmup_tx, prior_count_24h=2, prior_amount_minor_24h=30000),
                expected_features,
            )
            warmup_score = float(prob(bundle, warmup_df)[0])
            if not (0.0 <= warmup_score <= 1.0 and math.isfinite(warmup_score)):
                raise RuntimeError(f"Warm-up produced invalid probability: {warmup_score}")

            loaded = LoadedModel(
                model_name=self.model_name,
                version=str(mv.version),
                candidate_name=run.data.tags.get("selected_model", "ml-candidate"),
                dataset_source=dataset_source,
                feature_version=mv.tags.get("feature_version", "decision-features-v2"),
                artifact_sha256=actual_sha,
                bundle_path=str(bundle_path),
                threshold=threshold,
                expected_features=expected_features,
                bundle=bundle,
            )
            with self._lock:
                self._loaded[loaded.version] = loaded
                if self._active_version != loaded.version:
                    if self._active_version is not None:
                        self._history.append(self._active_version)
                    self._active_version = loaded.version
                self._last_error = None
            return loaded
        except Exception as exc:
            with self._lock:
                self._stats["load_failures"] += 1
                self._last_error = f"{type(exc).__name__}: {exc}"
            raise

    def rollback(self, target_version: str | None = None) -> dict:
        """Roll back to previous known-good model version in both service and MLflow alias."""
        with self._lock:
            prev = target_version or (self._history[-1] if self._history else None)
        if prev is not None and prev in self._loaded:
            loaded = self.load_model(version=prev)
            return {"rolled_back_to": loaded.version, "artifact_sha256": loaded.artifact_sha256}
        res = rollback_champion(self.tracking_dir, target_version=target_version)
        loaded = self.load_model(version=res["champion_version"])
        return {"rolled_back_to": loaded.version, "artifact_sha256": loaded.artifact_sha256}

    def _compute_global_context(self, t_sec: float, amount: float) -> tuple[float, float, float]:
        with self._lock:
            c_5m = sum(1 for ts, _ in self._recent_global if t_sec - 300.0 <= ts < t_sec)
            vals_1h = [amt for ts, amt in self._recent_global if t_sec - 3600.0 <= ts < t_sec]
            self._recent_global.append((t_sec, amount))
        c_1h = len(vals_1h)
        if vals_1h:
            ratio = math.log1p(amount) - math.log1p(sum(vals_1h) / len(vals_1h))
        else:
            ratio = 0.0
        return math.log1p(c_5m), math.log1p(c_1h), ratio

    def predict(
        self,
        event: Transaction,
        *,
        prior_count_24h: int = 0,
        prior_amount_minor_24h: int = 0,
        model_version: str | None = None,
        record_global: bool = True,
        feature_snapshot: dict | None = None,
    ) -> dict[str, Any]:
        """Score an event using loaded/requested MLflow model with schema check & timeout guard."""
        with self._lock:
            if model_version is not None:
                ver = model_version.split(":v")[-1] if ":v" in model_version else model_version
                active = self._loaded.get(ver)
            else:
                active = self._loaded.get(self._active_version) if self._active_version else None
        if active is None and model_version is not None:
            ver = model_version.split(":v")[-1] if ":v" in model_version else model_version
            active = self.load_model(version=ver)
        if active is None:
            raise RuntimeError("No verified experimental ML model is currently loaded")

        t_sec = float(event.occurred_at.astimezone(UTC).timestamp())
        amt = float(event.amount_minor) / 100.0
        if feature_snapshot is not None:
            prior_count_24h = int(feature_snapshot.get("prior_count_24h", 0))
            prior_amount_minor_24h = int(feature_snapshot.get("prior_amount_minor_24h", 0))
            g5m = float(feature_snapshot.get("global_tx_5m", 0.0))
            g1h = float(feature_snapshot.get("global_tx_1h", 0.0))
            grat = float(feature_snapshot.get("global_amt_ratio_1h", 0.0))
        elif record_global:
            g5m, g1h, grat = self._compute_global_context(t_sec, amt)
        else:
            g5m = g1h = grat = 0.0

        try:
            df = assemble_feature_vector(
                event,
                prior_count_24h=prior_count_24h,
                prior_amount_minor_24h=prior_amount_minor_24h,
                global_tx_5m=g5m,
                global_tx_1h=g1h,
                global_amt_ratio_1h=grat,
            )
            df = validate_feature_frame(df, active.expected_features)
        except SchemaValidationError:
            with self._lock:
                self._stats["schema_failures"] += 1
                self._stats["fallbacks"] += 1
            raise

        def _run_model() -> float:
            if self._predict_fn_override is not None:
                return float(self._predict_fn_override(active.bundle, df))
            return float(prob(active.bundle, df)[0])

        fut = self._executor.submit(_run_model)
        try:
            score = fut.result(timeout=self.predict_timeout_s)
        except FuturesTimeoutError as exc:
            fut.cancel()
            with self._lock:
                self._stats["timeouts"] += 1
                self._stats["fallbacks"] += 1
            raise TimeoutError(f"ML inference exceeded timeout ({self.predict_timeout_s:.3f}s)") from exc

        if not (0.0 <= score <= 1.0 and math.isfinite(score)):
            raise SchemaValidationError(f"Model produced invalid score {score}")

        with self._lock:
            self._stats["predictions"] += 1

        review = score >= active.threshold
        reasons = ["ML_SYNTHETIC_DEMO", "RISK_ABOVE_THRESHOLD" if review else "RISK_BELOW_THRESHOLD"]
        if event.amount_minor >= 100000:
            reasons.append("HIGH_AMOUNT")
        if prior_count_24h >= 3:
            reasons.append("ELEVATED_24H_VELOCITY")
        if not pd.isna(df["spending_deviation"].iloc[0]) and float(df["spending_deviation"].iloc[0]) > 1.0:
            reasons.append("SPENDING_SPIKE")

        return {
            "action": "review" if review else "allow",
            "risk_score": round(score, 6),
            "threshold": active.threshold,
            "reason_codes": reasons,
            "model_version": f"{active.model_name}:v{active.version}",
            "feature_version": active.feature_version,
            "reason": f"Experimental ML score {score:.3f} ({'at/above' if review else 'below'} {active.threshold:.3f})",
            "feature_snapshot": {
                "prior_count_24h": int(prior_count_24h),
                "prior_amount_minor_24h": int(prior_amount_minor_24h),
                "global_tx_5m": g5m,
                "global_tx_1h": g1h,
                "global_amt_ratio_1h": grat,
            },
        }
