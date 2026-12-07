"""Check the Gold reader and end-to-end training/evaluation against Delta versions in the B3 schema."""
import json
from pathlib import Path
from types import SimpleNamespace
from tempfile import TemporaryDirectory

import numpy as np
import pandas as pd
from deltalake import write_deltalake

from .data import SEED, load, predictors
from .experiment import execute


def verify():
    """Verify pinned Delta reads, delayed confirmation invariance, and full Gold train/evaluate."""
    with TemporaryDirectory() as tmp:
        root = Path(tmp)
        data = pd.DataFrame({
            "event_id": ["a", "b", "c"],
            "account_id": ["x"] * 3,
            "occurred_at": pd.date_range("2025-01-01", periods=3, freq="h", tz="UTC"),
            "amount_minor": [100, 200, 300],
            "prior_count": [0, 1, 2],
            "prior_amount_minor": [0, 100, 300],
            "action": ["allow"] * 3,
            "rule_version": ["usd-amount-v1"] * 3,
            "available_at": pd.to_datetime(["2025-01-03", "2025-01-03", None], utc=True),
            "fraud": pd.array([True, False, None], dtype="boolean"),
        })
        table = str(root / "training")
        write_deltalake(table, data)
        old, manifest = load("gold", root, table, 0)
        data.loc[2, "fraud"] = True
        data.loc[2, "available_at"] = pd.Timestamp("2025-01-04", tz="UTC")
        write_deltalake(table, data, mode="overwrite")
        new, _ = load("gold", root, table, 1)
        again, same = load("gold", root, table, 0)
        assert again.equals(old) and same["sha256"] == manifest["sha256"]
        assert old.y.isna().sum() == 1 and new.y.isna().sum() == 0
        assert predictors(old).equals(predictors(new))
        assert old.prior_sum.tolist() == [0, 1, 3]

        # End-to-end train + evaluate on a realistic 600-row Gold Delta snapshot.
        rng = np.random.default_rng(SEED)
        n = 600
        occ = pd.date_range("2025-02-01", periods=n, freq="10min", tz="UTC")
        amt = np.maximum(100, np.rint(rng.lognormal(8.8, 1.4, n))).astype(int)
        fraud = rng.random(n) < (0.08 + 0.30 * (amt >= 50000))
        gold_df = pd.DataFrame({
            "event_id": [f"g-{i:04d}" for i in range(n)],
            "account_id": [f"acct-{i % 25}" for i in range(n)],
            "occurred_at": occ,
            "amount_minor": amt,
            "prior_count": (np.arange(n) // 25).astype(int),
            "prior_amount_minor": ((np.arange(n) // 25) * 15000).astype(int),
            "action": np.where(amt >= 100000, "review", "allow"),
            "rule_version": ["usd-amount-v1"] * n,
            "available_at": occ + pd.Timedelta(hours=2),
            "fraud": pd.array(fraud, dtype="boolean"),
        })
        gold_table = root / "gold_full"
        write_deltalake(str(gold_table), gold_df)
        out_dir = root / "gold_out"
        for action in ("train", "evaluate"):
            execute(SimpleNamespace(
                action=action,
                source="gold",
                cache=root / "cache",
                output=out_dir,
                gold=gold_table,
                version=0,
            ))
        report = json.loads((out_dir / "evaluation.json").read_text())
        assert report["source"] == "Gold Delta version 0"
        assert "XGBoost" in report["metrics"] and "LightGBM" in report["metrics"]
        print("ML_GOLD_VERIFIED pinned Delta version, nullable outcome, feature stability, end-to-end Gold train/evaluate")


if __name__ == "__main__":
    verify()
