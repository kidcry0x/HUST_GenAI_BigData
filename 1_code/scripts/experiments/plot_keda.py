"""Figure of Experiment 4 (KEDA): consumer lag and stream-scorer replicas during the replays.

Two panels with a shared time axis (two measures of different scale: no dual axis), one series per
replay factor. Reads ``2_results/experiments/k8s_keda.json`` (scripts/experiments/k8s_keda.py).

    python scripts/experiments/plot_keda.py
"""

from __future__ import annotations

import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import figstyle  # noqa: E402
from hostenv import RESULTS  # noqa: E402


def main() -> None:
    data = json.loads((RESULTS / "k8s_keda.json").read_text("utf-8"))
    figstyle.apply()
    import matplotlib.pyplot as plt

    fig, (ax_lag, ax_rep) = plt.subplots(2, 1, figsize=(6.3, 4.6), sharex=True)
    for i, level in enumerate(data["levels"]):
        s = level["summary"]
        t0 = s["start"]
        label = f"×{s['factor']:g} ({s['rate']:g} sự kiện/s)"
        lags = [(e["t"] - t0, e["lag"]) for e in level["events"] if e["kind"] == "lag"]
        reps = [(r["t"] - t0, r["replicas"]) for r in level["replicas"]]
        lags = [(t, v) for t, v in lags if t >= -5]
        reps = [(t, v) for t, v in reps if t >= -5]
        st = figstyle.style(i)
        ax_lag.plot([t for t, _ in lags], [v for _, v in lags], label=label, **st)
        ax_rep.step([t for t, _ in reps], [v for _, v in reps], where="post", label=label, **st)
    for ax in (ax_lag, ax_rep):
        ax.axvspan(0, 300, color=figstyle.GRID, alpha=0.5, lw=0, zorder=0)
    # lagThreshold of the ScaledObject (per replica); explained in the caption
    ax_lag.axhline(50, color=figstyle.TEXT_2, lw=0.8, ls=(0, (2, 2)))
    ax_lag.set_ylabel("Consumer lag (thông điệp)")
    ax_rep.set_ylabel("Số bản sao\nstream-scorer")
    ax_rep.set_xlabel("Thời gian từ lúc bắt đầu phát lại (s); vùng xám: đang phát lại")
    ax_rep.set_yticks(range(0, 7))
    ax_rep.set_ylim(0, 6.5)
    ax_lag.set_ylim(bottom=0)
    ax_lag.legend(loc="upper right")
    fig.align_ylabels((ax_lag, ax_rep))
    print(figstyle.save(fig, "exp_keda.png"))


if __name__ == "__main__":
    main()
