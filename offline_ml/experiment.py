"""Train offline candidates or evaluate serialized candidates against a pinned snapshot."""
import argparse
import json
import math
import os
import platform
import sys
from importlib.metadata import version
from pathlib import Path
from time import perf_counter_ns

import joblib
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import numpy as np
import pandas as pd
from lightgbm import LGBMClassifier
from scipy import stats
from sklearn.base import clone
from sklearn.impute import SimpleImputer
from sklearn.linear_model import LogisticRegression
from sklearn.metrics import (
    average_precision_score,
    brier_score_loss,
    confusion_matrix,
    f1_score,
    precision_recall_curve,
    precision_score,
    recall_score,
    roc_auc_score,
)
from sklearn.pipeline import make_pipeline
from sklearn.preprocessing import StandardScaler
from xgboost import XGBClassifier

from .data import SEED, VERSION, digest, load, predictors, split
from .models import EmpiricalAmountPhaseBaseline

FP_COST = 5
FN_COST = 100


def loss(y, a):
    """Compute assumed asymmetric decision cost (5 per false positive, 100 per missed fraud)."""
    return int(FN_COST * np.sum((y == 1) & (a == 0)) + FP_COST * np.sum((y == 0) & (a == 1)))


def _calibration_summary(y, p, max_bins=6):
    """Compute quantile calibration bins with sample counts and Expected Calibration Error."""
    frame = pd.DataFrame({"y": y, "p": p})
    try:
        bins = pd.qcut(frame["p"], q=max_bins, duplicates="drop")
    except ValueError:
        bins = pd.Series(0, index=frame.index)
    grouped = frame.groupby(bins, observed=True).agg(
        count=("y", "size"),
        predicted=("p", "mean"),
        observed=("y", "mean"),
    )
    ece = float(np.sum((grouped["count"] / len(frame)) * np.abs(grouped["observed"] - grouped["predicted"])))
    rows = [
        {
            "count": int(row["count"]),
            "predicted": float(row["predicted"]),
            "observed": float(row["observed"]),
        }
        for _, row in grouped.iterrows()
    ]
    return rows, ece


def metric(y, a, p):
    """Compute confusion matrix, classification rates, PR/ROC AUCs, calibration, and cost."""
    tn, fp, fn, tp = map(int, confusion_matrix(y, a, labels=[0, 1]).ravel())
    interval = stats.binomtest(tp, tp + fn).proportion_ci() if tp + fn else None
    pos = int(y.sum())
    base_rate = pos / len(y) if len(y) else 0.0
    ap = average_precision_score(y, p) if p is not None and pos else None
    brier = brier_score_loss(y, p) if p is not None else None
    climatology_brier = base_rate * (1.0 - base_rate)
    bss = (1.0 - brier / climatology_brier) if brier is not None and climatology_brier > 0 else None
    return dict(
        n=len(y),
        positive=pos,
        precision=precision_score(y, a, zero_division=0),
        recall=recall_score(y, a, zero_division=0),
        f1=f1_score(y, a, zero_division=0),
        fpr=fp / (tn + fp) if tn + fp else None,
        fnr=fn / (tp + fn) if tp + fn else None,
        matrix=[[tn, fp], [fn, tp]],
        recall_ci=[interval.low, interval.high] if interval else None,
        average_precision=ap,
        ap_lift=(ap / base_rate) if ap is not None and base_rate > 0 else None,
        roc_auc=roc_auc_score(y, p) if p is not None and len(np.unique(y)) == 2 else None,
        brier=brier,
        brier_skill_score=bss,
        cost_units=loss(y, a),
    )


def _proportion_test(mask_a, y):
    """Run a 2x2 chi-square test comparing fraud rates where mask_a is True vs False."""
    if not mask_a.any() or mask_a.all():
        return None
    table = pd.crosstab(mask_a.astype(int), y.astype(int)).reindex(index=[0, 1], columns=[0, 1], fill_value=0)
    if (table.sum(axis=1) == 0).any() or (table.sum(axis=0) == 0).any():
        return None
    chi2, p_val, _, _ = stats.chi2_contingency(table, correction=False)
    rate_a = float(y[mask_a].mean())
    rate_b = float(y[~mask_a].mean())
    return {
        "rate_true": rate_a,
        "rate_false": rate_b,
        "count_true": int(mask_a.sum()),
        "count_false": int((~mask_a).sum()),
        "chi2": float(chi2),
        "p_value": float(p_val),
    }


def eda(f, x, parts, out):
    """Run training-only EDA, statistical hypothesis tests, and train-vs-val covariate shift check."""
    ix, val_ix, _ = parts
    d = f.loc[ix].copy()
    y = d.y.astype(int)
    groups = [np.log1p(d.amount[y == i]) for i in (1, 0)]
    test = stats.mannwhitneyu(*groups)
    effect = 2 * test.statistic / (len(groups[0]) * len(groups[1])) - 1

    fig, ax = plt.subplots(2, 2, figsize=(10, 7))
    for a, label in zip(groups, ["fraud", "legitimate"]):
        ax[0, 0].hist(a, bins=35, density=True, alpha=0.5, label=label)
    ax[0, 0].set_title("Log-amount density (train)")
    ax[0, 0].set_xlabel("log(1 + amount)")
    ax[0, 0].legend()

    hour = (d.t // 3600).astype(int)
    y.groupby(hour).mean().plot(ax=ax[0, 1], ylabel="Fraud fraction", xlabel="Elapsed hour / epoch hour")
    ax[0, 1].set_title("Fraud rate by hour (train)")

    corr_cols = [c for c in x.columns if not c.startswith("V")][:15]
    corr = x.loc[ix, corr_cols].assign(outcome=y).corr(method="spearman")
    im = ax[1, 0].imshow(corr, vmin=-1, vmax=1, cmap="coolwarm")
    ax[1, 0].set_xticks(range(len(corr)), corr.columns, rotation=90, fontsize=7)
    ax[1, 0].set_yticks(range(len(corr)), corr.columns, fontsize=7)
    ax[1, 0].set_title("Spearman correlations (train)")
    fig.colorbar(im, ax=ax[1, 0])

    if "account" in d:
        ax[1, 1].hist(d.groupby("account").size(), bins=20)
        ax[1, 1].set_xlabel("Transactions per account")
        ax[1, 1].set_title("Account transaction counts (train)")
    else:
        ax[1, 1].bar(["legitimate", "fraud"], y.value_counts().reindex([0, 1]))
        ax[1, 1].set_yscale("log")
        ax[1, 1].set_title("Class imbalance (train, log scale)")
    fig.tight_layout()
    fig.savefig(out / "eda.png")
    plt.close(fig)

    q1, q3 = d.amount.quantile([0.25, 0.75])
    ks_stat, ks_p = stats.ks_2samp(np.log1p(d.amount), np.log1p(f.loc[val_ix, "amount"]))
    return {
        "scope": "mature training partition (plus label-free train vs validation covariate shift check)",
        "train_fraud_rate": float(y.mean()),
        "imbalance_ratio": float((1 - y).sum() / max(1, y.sum())),
        "amount_fraud_median": float(d.amount[y == 1].median()),
        "amount_legitimate_median": float(d.amount[y == 0].median()),
        "rank_biserial": float(effect),
        "mann_whitney_p": float(test.pvalue),
        "micro_amount_test": _proportion_test(d.amount <= 2.0, y),
        "phase_cos_test": _proportion_test(x.loc[ix, "phase_cos"] >= 0.0, y),
        "train_val_amount_ks": {"statistic": float(ks_stat), "p_value": float(ks_p)},
        "high_amount_iqr_outliers": int((d.amount > q3 + 1.5 * (q3 - q1)).sum()),
        "caveat": "Rank, proportion, KS tests and binomial recall intervals assume independent observations; temporal dependence can understate uncertainty.",
        "features": x.loc[ix].describe().to_dict(),
        "spearman": corr.to_dict(),
    }


def prob(bundle, x):
    """Predict Platt-calibrated probabilities from a serialized model bundle."""
    raw = bundle["model"].predict_proba(x)[:, 1]
    logit = np.log(np.clip(raw, 1e-7, 1 - 1e-7) / np.clip(1 - raw, 1e-7, 1))
    return bundle["calibrator"].predict_proba(logit.reshape(-1, 1))[:, 1]


def _inner_chronological_folds(f, train_ix, y):
    """Build expanding chronological folds within train for hyperparameter tuning."""
    tr_t = f.loc[train_ix, "t"]
    q50, q75 = tr_t.quantile([0.50, 0.75])
    folds = [
        (train_ix[tr_t < q50], train_ix[(tr_t >= q50) & (tr_t < q75)]),
        (train_ix[tr_t < q75], train_ix[tr_t >= q75]),
    ]
    if all(len(a) > 0 and len(b) > 0 and y.loc[a].nunique() == 2 and y.loc[b].nunique() == 2 for a, b in folds):
        return folds
    q70 = tr_t.quantile(0.70)
    single = [(train_ix[tr_t < q70], train_ix[tr_t >= q70])]
    if y.loc[single[0][0]].nunique() == 2 and y.loc[single[0][1]].nunique() == 2:
        return single
    return None


def _select_operating_points(y_pol, p_pol):
    """Derive cost-optimal, F1-optimal, 1%-capacity, and 1%-FPR thresholds strictly from validation."""
    prec, rec, pr_thresh = precision_recall_curve(y_pol, p_pol)
    all_thresholds = np.unique(np.r_[0.0, pr_thresh, np.nextafter(1.0, 2.0)])
    # Cost-optimal threshold (prefers higher threshold on ties to avoid unnecessary alerts)
    best_cost, cost_thresh = min(
        (loss(y_pol, p_pol >= t), -float(t), float(t)) for t in all_thresholds
    )[0::2]

    # F1-optimal threshold over finite PR thresholds with recall > 0
    if len(pr_thresh) > 0:
        f1s = 2 * prec[:-1] * rec[:-1] / np.maximum(prec[:-1] + rec[:-1], 1e-12)
        best_i = int(np.argmax(f1s))
        f1_thresh = float(pr_thresh[best_i])
    else:
        f1_thresh = cost_thresh

    cap_thresh = float(np.quantile(p_pol, 0.99))
    neg_scores = p_pol[y_pol == 0]
    fpr_thresh = float(np.quantile(neg_scores, 0.99)) if len(neg_scores) else cap_thresh

    return {
        "cost_optimal": cost_thresh,
        "f1_optimal": f1_thresh,
        "capacity_1pct": cap_thresh,
        "fpr_1pct": fpr_thresh,
    }, int(best_cost)


def _candidate_specs(pos_weight):
    """Return hyperparameter grids per model family."""
    sqrt_w = float(np.sqrt(pos_weight))
    return {
        "Empirical baseline": [
            ("smoothing=20", EmpiricalAmountPhaseBaseline(smoothing=20.0)),
        ],
        "Logistic regression": [
            (
                f"C={c},cw={cw}",
                make_pipeline(
                    SimpleImputer(strategy="median"),
                    StandardScaler(),
                    LogisticRegression(C=c, class_weight=cw, max_iter=1000, random_state=SEED),
                ),
            )
            for c in (0.05, 0.25, 1.0, 5.0)
            for cw in (None, "balanced")
        ],
        "XGBoost": [
            (
                f"depth={d},spw={round(spw, 2)}",
                XGBClassifier(
                    n_estimators=120,
                    max_depth=d,
                    learning_rate=0.05,
                    min_child_weight=10,
                    reg_lambda=5.0,
                    tree_method="hist",
                    scale_pos_weight=spw,
                    n_jobs=1,
                    random_state=SEED,
                ),
            )
            for d in (2, 3)
            for spw in (1.0, sqrt_w, float(pos_weight))
        ],
        "LightGBM": [
            (
                f"leaves={nl},spw={round(spw, 2)}",
                LGBMClassifier(
                    n_estimators=120,
                    num_leaves=nl,
                    learning_rate=0.05,
                    min_child_samples=50,
                    reg_lambda=5.0,
                    scale_pos_weight=spw,
                    n_jobs=1,
                    random_state=SEED,
                    verbose=-1,
                ),
            )
            for nl in (7, 15)
            for spw in (1.0, sqrt_w, float(pos_weight))
        ],
    }


def fit(f, x, parts, out):
    """Tune hyperparameters in chronological train folds, then calibrate and threshold on validation."""
    train, val, _ = parts
    y = f.y.fillna(0).astype(int)
    folds = _inner_chronological_folds(f, train, y)

    v = f.loc[val]
    if folds is not None:
        v_mid = v.t.quantile(0.5)
        cal = val[v.t < v_mid]
        policy = val[v.t >= v_mid]
        val_boundaries = [float(v_mid)]
        val_sizes = [len(cal), len(policy)]
    else:
        t1, t2 = v.t.quantile([1 / 3, 2 / 3])
        tune = val[v.t < t1]
        cal = val[(v.t >= t1) & (v.t < t2)]
        policy = val[v.t >= t2]
        folds = [(train, tune)]
        val_boundaries = [float(t1), float(t2)]
        val_sizes = [len(tune), len(cal), len(policy)]

    for ix in (cal, policy):
        if y.loc[ix].nunique() != 2:
            raise ValueError("Validation subwindow has insufficient labels")

    y_pol = y.loc[policy].to_numpy()
    costs = {"Amount rule": loss(y_pol, f.loc[policy, "amount"].to_numpy() >= 1000)}
    val_aps = {"Amount rule": -1.0}
    val_briers = {"Amount rule": 1.0}
    config = {}

    pos_count = max(1, int(y.loc[train].sum()))
    pos_weight = float((len(train) - pos_count) / pos_count)

    for name, candidates in _candidate_specs(pos_weight).items():
        scored = []
        for label, estimator in candidates:
            aps = []
            for ftr, fva in folds:
                est = clone(estimator)
                est.fit(x.loc[ftr], y.loc[ftr])
                aps.append(average_precision_score(y.loc[fva], est.predict_proba(x.loc[fva])[:, 1]))
            scored.append((float(np.mean(aps)), label, estimator))
        inner_ap, best_label, best_est = max(scored, key=lambda item: item[0])
        model = clone(best_est)
        model.fit(x.loc[train], y.loc[train])

        raw_cal = model.predict_proba(x.loc[cal])[:, 1].clip(1e-7, 1 - 1e-7)
        calibrator = LogisticRegression(random_state=SEED).fit(
            np.log(raw_cal / (1 - raw_cal)).reshape(-1, 1), y.loc[cal]
        )
        bundle = {"model": model, "calibrator": calibrator}
        p_pol = prob(bundle, x.loc[policy])
        operating_points, cost = _select_operating_points(y_pol, p_pol)
        bundle["threshold"] = operating_points["cost_optimal"]
        bundle["operating_points"] = operating_points

        artifact = out / (name + ".joblib")
        joblib.dump(bundle, artifact)
        assert np.array_equal(p_pol, prob(joblib.load(artifact), x.loc[policy]))

        costs[name] = cost
        val_aps[name] = float(average_precision_score(y_pol, p_pol))
        val_briers[name] = float(brier_score_loss(y_pol, p_pol))
        config[name] = {
            "selected_hyperparams": best_label,
            "threshold": operating_points["cost_optimal"],
            "operating_points": operating_points,
            "tuning_ap": inner_ap,
            "validation_policy_ap": val_aps[name],
            "validation_policy_brier": val_briers[name],
            "artifact_sha256": digest(artifact),
        }

    # Select by minimum validation cost, breaking ties by higher validation AP then lower Brier.
    selected = min(costs, key=lambda k: (costs[k], -val_aps[k], val_briers[k]))
    return {
        "selected": selected,
        "validation_cost": costs,
        "configuration": config,
        "validation_boundaries": val_boundaries,
        "validation_sizes": val_sizes,
    }


def _operating_metrics(y, p, operating_points):
    """Evaluate all secondary operating thresholds chosen on validation."""
    out = {}
    for label, thresh in operating_points.items():
        a = p >= thresh
        m = metric(y, a, p)
        out[label] = {
            "threshold": float(thresh),
            "flagged": int(a.sum()),
            "precision": m["precision"],
            "recall": m["recall"],
            "f1": m["f1"],
            "fpr": m["fpr"],
            "matrix": m["matrix"],
            "cost_units": m["cost_units"],
        }
    return out


def _error_analysis(f_test, y, p, a):
    """Summarize false positives and false negatives relative to true positives/negatives."""
    amt = f_test["amount"].to_numpy()
    groups = {
        "true_positive": (y == 1) & a,
        "false_positive": (y == 0) & a,
        "false_negative": (y == 1) & (~a),
        "true_negative": (y == 0) & (~a),
    }
    summary = {}
    for name, mask in groups.items():
        n = int(mask.sum())
        summary[name] = {
            "count": n,
            "median_amount": float(np.median(amt[mask])) if n else None,
            "small_amount_share": float(np.mean(amt[mask] <= 2.0)) if n else None,
            "mean_prob": float(np.mean(p[mask])) if n else None,
        }
    return summary


def evaluate(f, x, test, out):
    """Evaluate the rule baseline and serialized models on the chronological test window."""
    f_test = f.loc[test]
    y = f_test["y"].astype(int).to_numpy()
    amounts = f_test["amount"].to_numpy()
    phase_cos = x.loc[test, "phase_cos"].to_numpy()
    fig, axes = plt.subplots(1, 2, figsize=(10, 4.2))
    rows = {}
    candidates = ("Amount rule", "Empirical baseline", "Logistic regression", "XGBoost", "LightGBM")
    cohort_masks = [
        ("below_100", amounts < 100),
        ("100_to_999", (amounts >= 100) & (amounts < 1000)),
        ("below_1000", amounts < 1000),
        ("at_least_1000", amounts >= 1000),
        ("off_peak_phase", phase_cos >= 0.0),
        ("daytime_phase", phase_cos < 0.0),
    ]

    for name in candidates:
        bundle = None if name == "Amount rule" else joblib.load(out / (name + ".joblib"))

        def infer():
            if bundle is None:
                return amounts >= 1000, None
            p = prob(bundle, x.loc[test])
            return p >= bundle["threshold"], p

        a, p = infer()
        times = []
        for _ in range(5):
            start = perf_counter_ns()
            infer()
            times.append((perf_counter_ns() - start) / len(y) / 1000)
        row = metric(y, a, p)
        row["batch_us_per_row"] = float(np.median(times))
        row["cohorts"] = {
            label: metric(y[m], a[m], None if p is None else p[m])
            for label, m in cohort_masks
            if m.any()
        }
        if p is not None and bundle is not None:
            cal_rows, ece = _calibration_summary(y, p, max_bins=6)
            row["ece"] = ece
            row["calibration"] = cal_rows
            row["operating_points"] = _operating_metrics(y, p, bundle["operating_points"])
            op_key = "capacity_1pct" if "capacity_1pct" in bundle["operating_points"] else "f1_optimal"
            row["error_analysis_at_capacity_1pct"] = _error_analysis(
                f_test, y, p, p >= bundle["operating_points"][op_key]
            )
            pred = [b["predicted"] for b in cal_rows]
            obs = [b["observed"] for b in cal_rows]
            axes[0].plot(pred, obs, "o-", label=name)
            prec, rec, _ = precision_recall_curve(y, p)
            axes[1].plot(rec, prec, label=f"{name} (AP={row['average_precision']:.4f})")
        rows[name] = row

    axes[0].plot([0, 1], [0, 1], "k:")
    axes[0].set(title="Calibration (test)", xlabel="Predicted probability", ylabel="Observed fraction")
    axes[0].legend(fontsize=7)
    axes[1].set(title="Precision-Recall (test)", xlabel="Recall", ylabel="Precision")
    axes[1].legend(fontsize=7)
    fig.tight_layout()
    fig.savefig(out / "evaluation.png")
    plt.close(fig)
    return rows


def _write_model_card(stored, rows, out):
    """Write a transparent offline-only model card with metrics, cohorts, and caveats."""
    lines = [
        f"# Offline Model Card — {stored['selected']}",
        "",
        f"- **Source:** {stored['source']}",
        f"- **Data SHA-256:** `{stored['sha256']}`",
        f"- **Feature contract:** `{stored['feature_version']}` ({len(stored['features'])} features)",
        f"- **Selection rule:** Minimum validation cost ({FP_COST} units per false review, {FN_COST} per missed fraud), tie-broken by validation PR-AUC then Brier score.",
        f"- **Deployment status:** Offline evaluation only — NOT integrated into live scoring.",
        f"- **Limitations:** {stored['limitations']}",
        "",
        "## Held-out Test Metrics (Cost-Optimal vs Top-1% Review Capacity)",
        "",
        "| Model | PR-AUC | ROC-AUC | Cost-Opt P / R / F1 | Top-1% Cap P / R / F1 | Recall@1%FPR | Brier | ECE |",
        "|---|---:|---:|---|---|---:|---:|---:|",
    ]
    for name, m in rows.items():
        ap = f"{m['average_precision']:.4f}" if m["average_precision"] is not None else "—"
        auc = f"{m['roc_auc']:.4f}" if m["roc_auc"] is not None else "—"
        cost_prf = f"{m['precision']:.3f} / {m['recall']:.3f} / {m['f1']:.3f}"
        ops = m.get("operating_points", {})
        cap = ops.get("capacity_1pct")
        cap_prf = f"{cap['precision']:.3f} / {cap['recall']:.3f} / {cap['f1']:.3f}" if cap else "—"
        fpr1 = ops.get("fpr_1pct")
        r_fpr1 = f"{fpr1['recall']:.3f}" if fpr1 else "—"
        brier = f"{m['brier']:.5f}" if m["brier"] is not None else "—"
        ece = f"{m['ece']:.5f}" if m.get("ece") is not None else "—"
        lines.append(f"| {name} | {ap} | {auc} | {cost_prf} | {cap_prf} | {r_fpr1} | {brier} | {ece} |")
    lines.extend([
        "",
        "See `evaluation.json` and `manifest.json` for full confusion matrices, hypothesis tests, cohorts, error analysis, and checksums.",
        "",
    ])
    (out / "MODEL_CARD.md").write_text("\n".join(lines), encoding="utf-8")


def _json_safe(value):
    """Recursively convert NaN/Inf floats to None so serialized JSON is strict RFC 8259."""
    if isinstance(value, float):
        return value if math.isfinite(value) else None
    if isinstance(value, dict):
        return {k: _json_safe(v) for k, v in value.items()}
    if isinstance(value, list):
        return [_json_safe(v) for v in value]
    return value


def execute(args):
    """Run train or evaluate against a deterministic chronological split."""
    f, manifest = load(args.source, args.cache, args.gold, args.version)
    parts, bounds = split(f)
    x = predictors(f)
    out = args.output
    out.mkdir(parents=True, exist_ok=True)
    lockfile = out / "manifest.json"
    if args.action == "train":
        manifest.update(
            features=list(x),
            feature_version=VERSION,
            seed=SEED,
            boundaries=bounds,
            splits=[{"rows": len(i), "fraud": int(f.loc[i, "y"].sum())} for i in parts],
            git=os.environ.get("GITHUB_SHA", "local"),
            cpu=platform.machine(),
            cpu_count=os.cpu_count(),
            platform=platform.platform(),
            python=sys.version,
            packages={
                p: version(p)
                for p in ["numpy", "pandas", "scipy", "scikit-learn", "matplotlib", "joblib", "xgboost", "lightgbm"]
            },
        )
        manifest["eda"] = eda(f, x, parts, out)
        manifest.update(fit(f, x, parts, out))
        lockfile.write_text(json.dumps(_json_safe(manifest), indent=2, allow_nan=False))
    else:
        stored = json.loads(lockfile.read_text())
        if stored["sha256"] != manifest["sha256"] or stored["boundaries"] != bounds or stored["features"] != list(x):
            raise ValueError("Evaluation inputs differ from training manifest")
        for name, config in stored["configuration"].items():
            if digest(out / (name + ".joblib")) != config["artifact_sha256"]:
                raise ValueError("Artifact checksum mismatch")
        rows = evaluate(f, x, parts[2], out)
        report = {
            k: stored[k]
            for k in [
                "source",
                "sha256",
                "limitations",
                "feature_version",
                "features",
                "raw_rows",
                "rows",
                "fraud",
                "unknown",
                "duplicates",
                "splits",
                "selected",
                "validation_cost",
                "configuration",
                "eda",
                "git",
                "boundaries",
            ]
        }
        report["metrics"] = rows
        report = _json_safe(report)
        (out / "evaluation.json").write_text(json.dumps(report, indent=2, allow_nan=False))
        _write_model_card(stored, rows, out)
        compact = {
            **{k: v for k, v in report.items() if k not in ("metrics", "eda", "configuration", "features")},
            "metrics": {
                k: {
                    a: b
                    for a, b in v.items()
                    if a not in ("cohorts", "calibration", "error_analysis_at_capacity_1pct")
                }
                for k, v in rows.items()
            },
        }
        print("ML_RESULT " + json.dumps(compact, allow_nan=False))


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("action", choices=["train", "evaluate"])
    p.add_argument("source", choices=["fixture", "external", "external-pca", "gold"])
    p.add_argument("--cache", type=Path, required=True)
    p.add_argument("--output", type=Path, required=True)
    p.add_argument("--gold", type=Path)
    p.add_argument("--version", type=int)
    execute(p.parse_args())
