"""Construct immutable inputs and feature matrices for offline temporal experiments."""
from hashlib import sha256
from pathlib import Path
from urllib.request import urlopen
import shutil

import numpy as np
import pandas as pd

URL = "https://storage.googleapis.com/download.tensorflow.org/data/creditcard.csv"
SEED = 7321
VERSION = "decision-features-v2"


def digest(path):
    """Compute the streaming SHA-256 hex digest of a file."""
    with open(path, "rb") as stream:
        h = sha256()
        for block in iter(lambda: stream.read(1 << 20), b""):
            h.update(block)
    return h.hexdigest()


def _load_external_csv(directory, include_pca=False):
    """Download, checksum-verify, deduplicate, and format the ULB/Worldline dataset."""
    path = directory / "creditcard.csv"
    if not path.exists():
        tmp = path.with_suffix(".part")
        with urlopen(URL, timeout=120) as src, tmp.open("wb") as dst:
            shutil.copyfileobj(src, dst)
        tmp.replace(path)
    checksum = digest(path)
    lock = Path(__file__).with_name("external.sha256")
    if lock.exists() and checksum != lock.read_text().strip():
        raise ValueError("External data differs from the pinned release")
    df = pd.read_csv(path)
    v_cols = [f"V{i}" for i in range(1, 29)]
    expected = {"Amount", "Time", "Class", *v_cols}
    if set(df) != expected or len(df) != 284807 or not df.Class.dropna().isin([0, 1]).all():
        raise ValueError("Unexpected ULB release")
    missing = df.isna().sum().astype(int).to_dict()
    raw_count = len(df)
    duplicates = int(df.duplicated().sum())
    df = df.drop_duplicates().copy()
    # Time is elapsed seconds. The origin is a coordinate, not a real calendar date.
    data = {"t": df.Time, "amount": df.Amount, "y": df.Class, "ready": df.Time + 900}
    if include_pca:
        for col in v_cols:
            data[col] = df[col]
        source_label = "External (PCA ablation) • ULB / Worldline, September 2013"
        limitations = (
            "Two days. Off-contract benchmark including V1–V28 PCA coordinates whose fit window "
            "is undocumented in the public release (risk of unsupervised transductive leakage across "
            "the 2-day file; unavailable in AegisStream live schema). No account, merchant, currency "
            "conversion or label receipt timestamps. Assumed 15-minute maturity."
        )
    else:
        source_label = "External • ULB / Worldline, September 2013"
        limitations = (
            "Two days. No account, merchant, currency conversion or label receipt timestamps. "
            "Assumed 15-minute maturity. Released PCA fit provenance is unknown; V1–V28 excluded."
        )
    frame = pd.DataFrame(data)
    provenance = {
        "source": source_label,
        "url": URL,
        "license": "Database Contents License 1.0",
        "sha256": checksum,
        "limitations": limitations,
    }
    return frame, provenance, raw_count, duplicates, missing


def load(source, directory, gold=None, version=None):
    """Load and validate an immutable chronological frame and its provenance manifest."""
    directory.mkdir(parents=True, exist_ok=True)
    if source in ("external", "external-pca"):
        frame, provenance, raw_count, duplicates, missing = _load_external_csv(
            directory, include_pca=(source == "external-pca")
        )
    else:
        if source == "gold":
            from deltalake import DeltaTable
            if version is None or gold is None:
                raise ValueError("Gold requires a table and explicit Delta version")
            df = DeltaTable(str(gold), version=version).to_pandas()
            provenance = {
                "source": f"Gold Delta version {version}",
                "table": str(gold),
                "version": version,
                "limitations": "Input inherits upstream provenance and the B3 account history contract.",
            }
        else:
            rng = np.random.default_rng(SEED)
            n = 6000
            t = pd.date_range("2025-01-01", periods=n, freq="5min", tz="UTC")
            amount = np.maximum(1, np.rint(rng.lognormal(8.8, 1.5, n))).astype(int)
            y = rng.random(n) < (0.025 + 0.28 * (amount >= 50000))
            df = pd.DataFrame({
                "event_id": np.arange(n),
                "account_id": rng.integers(0, 70, n),
                "amount_minor": amount,
                "occurred_at": t,
                "fraud": y.astype(object),
                "available_at": t + pd.Timedelta(hours=4),
            })
            df.loc[df.index % 43 == 0, ["fraud", "available_at"]] = [None, pd.NaT]
            g = df.set_index("occurred_at").groupby("account_id").amount_minor.rolling("1D", closed="left")
            for field, series in [("prior_count", g.count()), ("prior_amount_minor", g.sum())]:
                df[field] = series.droplevel(0).reindex(t).fillna(0).to_numpy()
            provenance = {
                "source": "Synthetic • AegisStream CI fixture",
                "license": "Synthetic fixture generated in-repo (not real transaction data)",
                "limitations": "Generated account traffic and labels. No external validation from this fixture.",
            }
        missing = df.isna().sum().astype(int).to_dict()
        raw_count = len(df)
        duplicates = int(df.duplicated().sum())
        df = df.drop_duplicates().sort_values("event_id")
        if df.event_id.isna().any() or df.event_id.duplicated().any() or not df.fraud.dropna().isin([False, True]).all():
            raise ValueError("Invalid canonical id or outcome")

        def seconds(series):
            dates = pd.to_datetime(series, utc=True)
            return (dates - pd.Timestamp("1970-01-01", tz="UTC")).dt.total_seconds()

        frame = pd.DataFrame({
            "t": seconds(df.occurred_at),
            "amount": df.amount_minor / 100,
            "ready": seconds(df.available_at),
            "y": df.fraud,
            "count": df.prior_count,
            "prior_sum": df.prior_amount_minor / 100,
            "account": df.account_id,
        })
        provenance["sha256"] = sha256(df.to_csv(index=False).encode()).hexdigest()

    if frame[["amount", "t"]].isna().any().any() or not np.isfinite(frame[["amount", "t"]]).all().all() or (frame.amount < 0).any() or (frame.ready < frame.t).any():
        raise ValueError("Invalid time, maturity or amount")
    frame = frame.sort_values("t", kind="stable").reset_index(drop=True)
    provenance.update(
        raw_rows=raw_count,
        duplicates=duplicates,
        rows=len(frame),
        missing=missing,
        unknown=int(frame.y.isna().sum()),
        fraud=int(frame.y.sum()),
        min_time=float(frame.t.min()),
        max_time=float(frame.t.max()),
    )
    return frame, provenance


def predictors(f):
    """Build strictly causal decision-time features from a chronologically ordered frame."""
    phase = 2 * np.pi * (f.t % 86400) / 86400
    cents = np.round((f.amount - np.floor(f.amount)) * 100).astype(int)
    log_amt = np.log1p(f.amount)
    t_index = pd.to_datetime(f.t, unit="s", origin="unix", utc=True)
    amt_series = pd.Series(f.amount.to_numpy(), index=t_index)
    roll_1h_mean = amt_series.rolling("1h", closed="left").mean()
    x = pd.DataFrame(
        {
            "log_amount": log_amt.to_numpy(),
            "phase_sin": np.sin(phase).to_numpy(),
            "phase_cos": np.cos(phase).to_numpy(),
            "phase_sin2": np.sin(2 * phase).to_numpy(),
            "phase_cos2": np.cos(2 * phase).to_numpy(),
            "is_zero_amount": (f.amount == 0).astype(float).to_numpy(),
            "is_small_amount": (f.amount <= 2.0).astype(float).to_numpy(),
            "is_round_amount": (cents % 100 == 0).astype(float).to_numpy(),
            "cents_fraction": (cents % 100).to_numpy() / 100.0,
            "global_tx_5m": np.log1p(amt_series.rolling("5min", closed="left").count().fillna(0).to_numpy()),
            "global_tx_1h": np.log1p(amt_series.rolling("1h", closed="left").count().fillna(0).to_numpy()),
            "global_amt_ratio_1h": np.where(
                roll_1h_mean.notna(),
                log_amt.to_numpy() - np.log1p(roll_1h_mean.fillna(0).to_numpy()),
                0.0,
            ),
        },
        index=f.index,
    )
    if "count" in f:
        x["log_count"] = np.log1p(f["count"])
        x["log_prior_sum"] = np.log1p(f.prior_sum)
        mean = f.prior_sum.div(f["count"].replace(0, np.nan))
        x["spending_deviation"] = x.log_amount - np.log1p(mean)
    for col in [f"V{i}" for i in range(1, 29)]:
        if col in f:
            x[col] = f[col].to_numpy()
    return x


def split(f):
    """Partition chronologically into 60% train, 20% validation, 20% test with label-maturity gating."""
    boundaries = [float(f.t.quantile(q, interpolation="higher")) for q in (.60, .80)]
    end = float(f.t.max() + (900 if "account" not in f else 0))
    a, b = boundaries
    known = f.y.notna() & f.ready.notna()
    masks = [(f.t < a) & (f.ready < a), (f.t >= a) & (f.t < b) & (f.ready < b), (f.t >= b) & (f.ready <= end)]
    parts = [f.index[m & known].to_numpy() for m in masks]
    if any(f.loc[p, "y"].nunique() != 2 for p in parts):
        raise ValueError("Insufficient mature examples of both classes in a chronological split")
    return parts, [a, b, end]
