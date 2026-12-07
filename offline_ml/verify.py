"""Check the acceptance artifacts and the read-only console adapter."""
import json
import os
from pathlib import Path
from tempfile import TemporaryDirectory

import joblib
import numpy as np
from fastapi.testclient import TestClient

from api import create_app
from .data import load, predictors, split
from .experiment import metric, prob


def verify(base):
    """Verify chronological boundaries, causal invariance, determinism, metrics, and dashboard parity."""
    one, two = base / "fixture", base / "repeat"
    f, _ = load("fixture", base / "cache")
    parts, cuts = split(f)
    for i, indices in enumerate(parts):
        assert f.loc[indices, "y"].notna().all() and (f.loc[indices, "ready"] <= cuts[i]).all()
        if i:
            assert f.loc[parts[i - 1], "t"].max() < f.loc[indices, "t"].min()
    assert sum(map(len, parts)) < len(f) - f.y.isna().sum()
    for i in (100, 1000, 3000):
        r = f.iloc[i]
        prior = f[(f.account == r.account) & (f.t < r.t) & (f.t >= r.t - 86400)]
        assert r["count"] == len(prior) and np.isclose(r.prior_sum, prior.amount.sum())

    x = predictors(f)
    assert x.equals(predictors(f.assign(y=0, ready=0, account=0)))
    assert x.iloc[:500].equals(predictors(f.iloc[:500]))

    for name in ("Empirical baseline", "Logistic regression", "XGBoost", "LightGBM"):
        a, b = [joblib.load(d / (name + ".joblib")) for d in (one, two)]
        assert np.array_equal(prob(a, x), prob(b, x))
        assert a["threshold"] == b["threshold"]
        assert a["operating_points"] == b["operating_points"]

    toy = metric(np.array([0, 0, 1, 1]), np.array([0, 1, 0, 1]), None)
    assert toy["matrix"] == [[1, 1], [1, 1]] and toy["precision"] == toy["recall"] == 0.5 and toy["cost_units"] == 105

    with TemporaryDirectory() as tmp:
        client = TestClient(create_app(str(Path(tmp) / "api.db")))
        for ds in ("fixture", "external", "external-pca"):
            ds_dir = base / ds
            if not ds_dir.exists():
                continue
            path = ds_dir / "evaluation.json"
            payload = json.loads(path.read_text())
            assert (ds_dir / "MODEL_CARD.md").is_file()
            assert (ds_dir / "eda.png").is_file()
            assert (ds_dir / "evaluation.png").is_file()
            assert "mann_whitney_p" in payload["eda"] and "train_val_amount_ks" in payload["eda"]
            for model_name in ("Empirical baseline", "Logistic regression", "XGBoost", "LightGBM"):
                m = payload["metrics"][model_name]
                assert "ece" in m and "brier_skill_score" in m
                assert set(m["operating_points"]) == {"cost_optimal", "f1_optimal", "capacity_1pct", "fpr_1pct"}
                assert "error_analysis_at_capacity_1pct" in m
            os.environ["AEGIS_ML_REPORT"] = str(path)
            assert client.get("/console").json()["ml_evaluation"] == payload
    print(
        "ML_VERIFIED temporal partitions, mature labels, prior-only features, "
        "deterministic predictions, reload, operating points, calibration, error analysis, dashboard parity"
    )


if __name__ == "__main__":
    import sys
    verify(Path(sys.argv[1]))
