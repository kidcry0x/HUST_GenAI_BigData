"""Online metrics on the matured window (spec sections 8 and 11).

A prediction is in the matured window when its label window (48 h) has passed.
It is positive when a label row exists with ``reverted`` and
``labeled_at <= event_time + LABEL_WINDOW_HOURS`` (``y`` column computed in SQL).
"""

from __future__ import annotations

import math
from collections.abc import Sequence
from dataclasses import dataclass, field

import pandas as pd

from wikipulse.training.evaluate import pr_auc, precision_at_k

DEFAULT_KS = (10, 50, 100)
ALL_WIKIS = "all"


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


def _ratio(online: float, offline: float | None) -> float:
    if offline is None or offline <= 0 or math.isnan(online):
        return float("nan")
    return online / offline


def metrics_for(
    frame: pd.DataFrame,
    wiki: str,
    champion_pr_auc: float | None,
    ks: Sequence[int] = DEFAULT_KS,
) -> OnlineMetrics:
    """Compute online metrics for one group of matured predictions."""
    n = len(frame)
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
        pr_auc_ratio=_ratio(online, champion_pr_auc),
        precision_at_k={k: precision_at_k(y, frame["score"], k) if n else float("nan") for k in ks},
    )


def compute_online_metrics(
    frame: pd.DataFrame,
    champion_pr_auc: float | None,
    wikis: Sequence[str] = (),
    ks: Sequence[int] = DEFAULT_KS,
) -> list[OnlineMetrics]:
    """Metrics per wiki (every wiki in ``wikis`` is reported, even when empty) plus ``all``."""
    names = list(dict.fromkeys([*wikis, *(frame["wiki"].unique() if len(frame) else [])]))
    results = []
    for wiki in names:
        group = frame[frame["wiki"] == wiki] if len(frame) else frame
        results.append(metrics_for(group, str(wiki), champion_pr_auc, ks))
    results.append(metrics_for(frame, ALL_WIKIS, champion_pr_auc, ks))
    return results
