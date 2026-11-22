"""Offline / online evaluation metrics (spec section 9).

MLflow metric names cannot contain ``=``, so slice metrics are logged as
``pr_auc__wiki_enwiki`` / ``pr_auc__user_kind_anonymous``.
"""

from __future__ import annotations

import math
import pickle
import time
from collections.abc import Callable
from pathlib import Path
from typing import Any

import numpy as np
import pandas as pd
from sklearn.metrics import (
    average_precision_score,
    brier_score_loss,
    precision_recall_curve,
    roc_auc_score,
    roc_curve,
)

from wikipulse.features import FEATURE_COLUMNS

SLICE_COLUMNS = ("wiki", "user_kind")


def _two_classes(y: np.ndarray) -> bool:
    return len(np.unique(y)) == 2


def pr_auc(y_true: Any, scores: Any) -> float:
    """Average precision (area under the PR curve); NaN if only one class is present."""
    y = np.asarray(y_true).astype(int)
    if len(y) == 0 or not _two_classes(y):
        return float("nan")
    return float(average_precision_score(y, np.asarray(scores, dtype=float)))


def roc_auc(y_true: Any, scores: Any) -> float:
    """ROC-AUC; NaN if only one class is present."""
    y = np.asarray(y_true).astype(int)
    if len(y) == 0 or not _two_classes(y):
        return float("nan")
    return float(roc_auc_score(y, np.asarray(scores, dtype=float)))


def precision_at_k(y_true: Any, scores: Any, k: int) -> float:
    """Share of positives among the ``k`` highest scores (all rows if fewer than ``k``)."""
    y = np.asarray(y_true).astype(int)
    if len(y) == 0 or k <= 0:
        return float("nan")
    order = np.argsort(-np.asarray(scores, dtype=float), kind="stable")[: min(k, len(y))]
    return float(y[order].mean())


def precision_at_fraction(y_true: Any, scores: Any, fraction: float) -> float:
    """Precision among the top ``fraction`` of rows (at least one row)."""
    n = len(np.asarray(y_true))
    return precision_at_k(y_true, scores, max(1, int(math.ceil(n * fraction))))


def recall_at_fpr(y_true: Any, scores: Any, max_fpr: float = 0.01) -> float:
    """Highest recall reachable with a false-positive rate <= ``max_fpr``."""
    y = np.asarray(y_true).astype(int)
    if len(y) == 0 or not _two_classes(y):
        return float("nan")
    fpr, tpr, _ = roc_curve(y, np.asarray(scores, dtype=float))
    eligible = tpr[fpr <= max_fpr]
    return float(eligible.max()) if eligible.size else 0.0


def brier(y_true: Any, scores: Any) -> float:
    """Brier score (lower is better)."""
    y = np.asarray(y_true).astype(int)
    if len(y) == 0:
        return float("nan")
    return float(brier_score_loss(y, np.clip(np.asarray(scores, dtype=float), 0, 1)))


def best_f1_threshold(y_true: Any, scores: Any) -> float:
    """Threshold that maximizes F1 (spec: chosen on the validation split)."""
    y = np.asarray(y_true).astype(int)
    if len(y) == 0 or not _two_classes(y):
        return 0.5
    precision, recall, thresholds = precision_recall_curve(y, np.asarray(scores, dtype=float))
    f1 = 2 * precision[:-1] * recall[:-1] / np.clip(precision[:-1] + recall[:-1], 1e-12, None)
    return float(thresholds[int(np.nanargmax(f1))])


def slice_metrics(
    frame: pd.DataFrame, y_col: str = "y", score_col: str = "score"
) -> dict[str, float]:
    """PR-AUC per slice (``wiki`` and ``user_kind``), named ``pr_auc__<col>_<value>``."""
    metrics: dict[str, float] = {}
    for column in SLICE_COLUMNS:
        if column not in frame.columns:
            continue
        for value, group in frame.groupby(column):
            metrics[f"pr_auc__{column}_{value}"] = pr_auc(group[y_col], group[score_col])
    return metrics


def classification_metrics(y_true: Any, scores: Any) -> dict[str, float]:
    """The headline offline metrics."""
    return {
        "pr_auc": pr_auc(y_true, scores),
        "roc_auc": roc_auc(y_true, scores),
        "precision_at_100": precision_at_k(y_true, scores, 100),
        "precision_at_1pct": precision_at_fraction(y_true, scores, 0.01),
        "recall_at_fpr_1pct": recall_at_fpr(y_true, scores, 0.01),
        "brier": brier(y_true, scores),
    }


def latency_p95_ms_per_row(
    predict: Callable[[pd.DataFrame], Any], frame: pd.DataFrame, n_rows: int = 200
) -> float:
    """p95 latency (ms) of single-row predictions, the way the model-server calls the model."""
    rows = frame[FEATURE_COLUMNS].head(n_rows)
    if rows.empty:
        return float("nan")
    predict(rows.iloc[[0]])  # warm-up
    timings = []
    for i in range(len(rows)):
        start = time.perf_counter()
        predict(rows.iloc[[i]])
        timings.append((time.perf_counter() - start) * 1000.0)
    return float(np.percentile(timings, 95))


def model_size_kb(model: Any) -> float:
    """Pickled model size in KiB."""
    return len(pickle.dumps(model)) / 1024.0


def plot_pr_curve(y_true: Any, scores: Any, path: Path, title: str = "PR curve") -> Path:
    """Save a precision-recall curve PNG."""
    import matplotlib

    matplotlib.use("Agg")
    import matplotlib.pyplot as plt

    fig, ax = plt.subplots(figsize=(5, 4))
    y = np.asarray(y_true).astype(int)
    if _two_classes(y):
        precision, recall, _ = precision_recall_curve(y, np.asarray(scores, dtype=float))
        ax.plot(recall, precision, label=f"AP={pr_auc(y, scores):.3f}")
        ax.axhline(y.mean(), linestyle="--", color="grey", label="base rate")
    ax.set_xlabel("Recall")
    ax.set_ylabel("Precision")
    ax.set_title(title)
    ax.legend(loc="upper right")
    fig.tight_layout()
    path.parent.mkdir(parents=True, exist_ok=True)
    fig.savefig(path, dpi=100)
    plt.close(fig)
    return path
