"""Picklable statistical baselines for offline fraud evaluation."""
import numpy as np
from sklearn.base import BaseEstimator


class EmpiricalAmountPhaseBaseline(BaseEstimator):
    """Laplace-smoothed empirical fraud rate over training amount deciles and day/night phase."""

    def __init__(self, smoothing: float = 20.0):
        self.smoothing = float(smoothing)

    def _bins(self, x):
        log_amt = np.asarray(x["log_amount"], dtype=float)
        amt_bin = np.searchsorted(self.edges_[1:-1], log_amt, side="right")
        nocturnal = (np.asarray(x["phase_cos"], dtype=float) >= 0.0).astype(int)
        return amt_bin * 2 + nocturnal

    def fit(self, x, y):
        """Fit amount-decile edges and smoothed cell fraud rates on training data only."""
        y_arr = np.asarray(y, dtype=float)
        self.prior_ = float(y_arr.mean())
        log_amt = np.asarray(x["log_amount"], dtype=float)
        edges = np.unique(np.quantile(log_amt, np.linspace(0.0, 1.0, 11)))
        if len(edges) < 2:
            edges = np.array([-np.inf, np.inf])
        else:
            edges[0] = -np.inf
            edges[-1] = np.inf
        self.edges_ = edges
        n_cells = (len(edges) - 1) * 2
        cells = self._bins(x)
        counts = np.bincount(cells, minlength=n_cells).astype(float)
        pos = np.bincount(cells, weights=y_arr, minlength=n_cells).astype(float)
        self.rates_ = (pos + self.smoothing * self.prior_) / (counts + self.smoothing)
        return self

    def predict_proba(self, x):
        """Return calibrated-scale empirical probabilities [[1-p, p], ...]."""
        p = np.clip(self.rates_[self._bins(x)], 1e-7, 1.0 - 1e-7)
        return np.column_stack([1.0 - p, p])
