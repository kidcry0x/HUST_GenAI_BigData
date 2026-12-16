"""Online metrics on the matured window (spec sections 8 and 11).

A prediction is in the matured window when its label window (48 h) has passed.
It is positive when a label row exists with ``reverted`` and
``labeled_at <= event_time + LABEL_WINDOW_HOURS`` (``y`` column computed in SQL).

The ratio compares the online PR-AUC with the offline PR-AUC of the model versions
that scored the window, on the same wiki, weighted by how many rows each version
scored. Because labels mature after 48 h, the window can be scored by a version
that is no longer the champion; dividing by the current champion's score would
then compare two different models.
"""

from __future__ import annotations

import math
from collections.abc import Callable, Sequence
from dataclasses import dataclass, field

import pandas as pd

from wikipulse.training.evaluate import pr_auc, precision_at_k

DEFAULT_KS = (10, 50, 100)
ALL_WIKIS = "all"

# (model_version, wiki) -> offline PR-AUC of that version on that wiki, or None.
OfflineReference = Callable[[str, str], float | None]


@dataclass
class OnlineMetrics:
    """Online metrics for one wiki (or ``all``)."""

    wiki: str
    window_size: int
    positives: int
    pr_auc: float
    revert_rate: float
    predicted_positive_rate: float
    benchmark_pr_auc: float
    benchmark_window_size: int
    pr_auc_ratio: float
    precision_at_k: dict[int, float] = field(default_factory=dict)
    reference_pr_auc: float = float("nan")


def _ratio(online: float, offline: float | None) -> float:
    if offline is None or offline <= 0 or math.isnan(online):
        return float("nan")
    return online / offline


def reference_pr_auc(
    frame: pd.DataFrame, offline: OfflineReference | None, fallback: float | None
) -> float | None:
    """Row-weighted offline PR-AUC of the versions that scored ``frame``.

    Each row counts with the offline PR-AUC of its ``model_version`` on its wiki;
    rows without one use ``fallback`` (the champion's overall score), and rows with
    neither are left out. Without ``offline`` or a ``model_version`` column the
    result is ``fallback``.
    """
    if offline is None or not len(frame) or "model_version" not in frame.columns:
        return fallback
    total, weight = 0.0, 0
    counts = frame.groupby([frame["model_version"].astype("string"), "wiki"], dropna=False).size()
    for (version, wiki), n in counts.items():
        value = offline(str(version), str(wiki)) if pd.notna(version) else None
        if value is None or value <= 0:
            value = fallback
        if value is not None:
            total += float(value) * int(n)
            weight += int(n)
    return total / weight if weight else None


def metrics_for(
    frame: pd.DataFrame,
    wiki: str,
    champion_pr_auc: float | None,
    ks: Sequence[int] = DEFAULT_KS,
    offline: OfflineReference | None = None,
) -> OnlineMetrics:
    """Compute online metrics for one group of matured predictions."""
    n = len(frame)
    reference = reference_pr_auc(frame, offline, champion_pr_auc)
    y = frame["y"].astype(int) if n else pd.Series(dtype=int)
    online = pr_auc(y, frame["score"]) if n else float("nan")
    bench = frame[frame["benchmark_probability"].notna()] if n else frame
    bench_pr_auc = (
        pr_auc(bench["y"].astype(int), bench["benchmark_probability"])
        if len(bench)
        else float("nan")
    )
    return OnlineMetrics(
        wiki=wiki,
        window_size=n,
        positives=int(y.sum()) if n else 0,
        pr_auc=online,
        revert_rate=float(y.mean()) if n else float("nan"),
        predicted_positive_rate=float(frame["predicted_label"].astype(bool).mean())
        if n
        else float("nan"),
        benchmark_pr_auc=bench_pr_auc,
        benchmark_window_size=len(bench),
        pr_auc_ratio=_ratio(online, reference),
        precision_at_k={k: precision_at_k(y, frame["score"], k) if n else float("nan") for k in ks},
        reference_pr_auc=reference if reference is not None else float("nan"),
    )


def compute_online_metrics(
    frame: pd.DataFrame,
    champion_pr_auc: float | None,
    wikis: Sequence[str] = (),
    ks: Sequence[int] = DEFAULT_KS,
    offline: OfflineReference | None = None,
) -> list[OnlineMetrics]:
    """Metrics per wiki (every wiki in ``wikis`` is reported, even when empty) plus ``all``.

    ``offline`` gives the reference per scoring version and wiki; without it the
    ratio divides by ``champion_pr_auc``.
    """
    names = list(dict.fromkeys([*wikis, *(frame["wiki"].unique() if len(frame) else [])]))
    results = []
    for wiki in names:
        group = frame[frame["wiki"] == wiki] if len(frame) else frame
        results.append(metrics_for(group, str(wiki), champion_pr_auc, ks, offline))
    results.append(metrics_for(frame, ALL_WIKIS, champion_pr_auc, ks, offline))
    return results
