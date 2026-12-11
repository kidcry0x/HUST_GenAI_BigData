"""Experiment 3: online performance per day, from ``predictions``, ``labels`` and
``benchmark_scores`` in PostgreSQL (same label rule as ``wikipulse.monitoring.online``: positive
when ``mw-reverted`` arrives within 48 h of the edit).

A day is *matured* when its last edit is older than 48 h. Days that are not matured yet are
reported with their label age (``min_label_age_h``) and are provisional: some of their reverts
have not happened yet. Agreement with Wikimedia (Spearman, top-1 % overlap) and the fallback share
need no label and are final for every day.

``observed_<H>h`` repeats the metrics with a shorter label window that has already closed: only
edits older than H hours, positive when reverted within H hours. It is the fair online number while
the 48 h labels are still open (biased low against the 48 h offline labels, never optimistic).
Rows are also split by the model version that scored them.

    python scripts/experiments/online_eval.py --offline-pr-auc 3=0.3284,4=0.3736
"""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path
from typing import Any

sys.path.insert(0, str(Path(__file__).resolve().parent))
from hostenv import RESULTS, load_host_env  # noqa: E402

load_host_env()

import numpy as np  # noqa: E402
import pandas as pd  # noqa: E402

from wikipulse.config import get_settings  # noqa: E402
from wikipulse.training.evaluate import pr_auc, precision_at_k  # noqa: E402

QUERY = """
select p.wiki, p.rev_id, p.event_time, p.scored_at, p.score, p.source, p.model_version,
       b.probability as wikimedia,
       coalesce(l.reverted and l.labeled_at <= p.event_time + interval '48 hours', false) as y,
       case when l.reverted then l.labeled_at end as reverted_at,
       now() as now
from predictions p
left join labels l using (wiki, rev_id)
left join benchmark_scores b using (wiki, rev_id)
"""


def top_overlap(a: pd.Series, b: pd.Series, fraction: float = 0.01) -> float:
    k = max(1, int(len(a) * fraction))
    top_a = set(a.nlargest(k).index)
    top_b = set(b.nlargest(k).index)
    return len(top_a & top_b) / k


def day_metrics(group: pd.DataFrame, offline: float | None) -> dict[str, Any]:
    if group.empty:
        return {"edits": 0}
    y = group["y"].astype(int)
    model = group[group["source"] == "model"]
    both = group[group["wikimedia"].notna()]
    row: dict[str, Any] = {
        "edits": len(group),
        "positives": int(y.sum()),
        "revert_rate": float(y.mean()),
        "min_label_age_h": float(
            (group["now"].iloc[0] - group["event_time"].max()) / pd.Timedelta(hours=1)
        ),
        "pr_auc": pr_auc(y, group["score"]),
        "pr_auc_model_rows": pr_auc(model["y"].astype(int), model["score"]),
        "precision_at_100": precision_at_k(y, group["score"], 100),
        "wikimedia_rows": len(both),
        "pr_auc_wikimedia": pr_auc(both["y"].astype(int), both["wikimedia"]),
        "pr_auc_ours_on_wikimedia_rows": pr_auc(both["y"].astype(int), both["score"]),
        "spearman_wikimedia": float(both["score"].corr(both["wikimedia"], method="spearman")),
        "top1pct_overlap_wikimedia": top_overlap(both["score"], both["wikimedia"]),
        "fallback_share": float((group["source"] != "model").mean()),
        "event_to_score_p50_s": float(
            ((group["scored_at"] - group["event_time"]) / pd.Timedelta(seconds=1)).median()
        ),
        "event_to_score_p95_s": float(
            np.percentile((group["scored_at"] - group["event_time"]) / pd.Timedelta(seconds=1), 95)
        ),
    }
    reverted = group[group["reverted_at"].notna()]
    if len(reverted):
        row["reverted_scored_before_revert"] = float(
            (reverted["scored_at"] < reverted["reverted_at"]).mean()
        )
    row["pr_auc_ratio_offline"] = row["pr_auc"] / offline if offline else None
    row["matured"] = row["min_label_age_h"] >= 48
    return row


def plot_rolling(seen: pd.DataFrame, hours: float, width_h: int = 3) -> Path | None:
    """PR-AUC over rolling ``width_h``-hour windows of edit time (closed ``hours`` labels)."""
    import figstyle
    import matplotlib.dates as mdates
    import matplotlib.pyplot as plt

    start = seen["event_time"].min().floor("h")
    end = seen["event_time"].max().ceil("h")
    points = []
    t = start + pd.Timedelta(hours=width_h)
    while t <= end:
        win = seen[
            (seen["event_time"] > t - pd.Timedelta(hours=width_h)) & (seen["event_time"] <= t)
        ]
        model = win[win["source"] == "model"]
        wm = win[win["wikimedia"].notna()]
        if win["y"].sum() >= 20:
            points.append(
                {
                    "t": t - pd.Timedelta(hours=width_h / 2),
                    "all": pr_auc(win["y"].astype(int), win["score"]),
                    "model": pr_auc(model["y"].astype(int), model["score"]),
                    "wikimedia": pr_auc(wm["y"].astype(int), wm["wikimedia"]),
                    "fallback": float((win["source"] != "model").mean()),
                }
            )
        t += pd.Timedelta(hours=1)
    if not points:
        return None
    frame = pd.DataFrame(points)
    figstyle.apply()
    fig, ax = plt.subplots(figsize=(6.6, 2.8))
    series = [
        ("all", "WikiPulse, mọi bản sửa (gồm điểm dự phòng)", 1),
        ("model", "WikiPulse, chỉ bản sửa do mô hình chấm", 2),
        ("wikimedia", "Mô hình Wikimedia", 3),
    ]
    for key, label, slot in series:
        ax.plot(
            frame["t"], frame[key], label=label, marker="o", markersize=3, **figstyle.style(slot)
        )
    bins = seen.set_index("event_time")["source"].ne("model").resample("10min").mean()
    heavy = bins[bins > 0.5]
    if len(heavy):
        ax.axvspan(
            heavy.index.min(),
            heavy.index.max() + pd.Timedelta(minutes=10),
            color=figstyle.GRID,
            alpha=0.8,
            zorder=0,
        )
        ax.annotate(
            "điểm từ Lift Wing\n(champion chưa nạp)",
            (heavy.index.min() + pd.Timedelta(minutes=5), 0.02),
            fontsize=7,
            color=figstyle.TEXT_2,
        )
    ax.set_ylim(0, max(0.5, float(frame[["all", "model", "wikimedia"]].max().max()) + 0.05))
    ax.set_ylabel(f"PR-AUC (nhãn {hours:g} h)")
    ax.set_xlabel(f"Giờ sửa (UTC), cửa sổ trượt {width_h} giờ")
    ax.xaxis.set_major_formatter(mdates.DateFormatter("%H:%M\n%d/%m"))
    ax.legend(loc="upper left", ncol=1)
    fig.tight_layout()
    return figstyle.save(fig, "exp_online_rolling.png", also=RESULTS)


def main() -> None:
    import psycopg

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--offline-pr-auc",
        default="",
        help="offline PR-AUC per model version, e.g. 3=0.3284,4=0.3736",
    )
    parser.add_argument("--observed-hours", type=float, default=12.0)
    parser.add_argument("--out", default=str(RESULTS / "online.json"))
    args = parser.parse_args()
    offline = {
        k.strip(): float(v) for k, v in (x.split("=") for x in args.offline_pr_auc.split(",") if x)
    }
    with psycopg.connect(get_settings().postgres_dsn) as conn:
        cur = conn.execute(QUERY)
        frame = pd.DataFrame(cur.fetchall(), columns=[c.name for c in cur.description])
    for col in ("event_time", "scored_at", "reverted_at", "now"):
        frame[col] = pd.to_datetime(frame[col], utc=True)
    frame["score"] = frame["score"].astype(float)
    frame["wikimedia"] = frame["wikimedia"].astype(float)
    frame["day"] = frame["event_time"].dt.strftime("%Y-%m-%d")
    result: dict[str, Any] = {
        "rows": len(frame),
        "from": str(frame["event_time"].min()),
        "to": str(frame["event_time"].max()),
        "now": str(frame["now"].iloc[0]),
        "model_versions": frame.groupby("model_version", dropna=False).size().to_dict(),
        "sources": frame.groupby("source").size().to_dict(),
        "days": {},
        "by_wiki": {},
    }
    for day, group in frame.groupby("day"):
        result["days"][day] = day_metrics(group, None)
    for wiki, group in frame.groupby("wiki"):
        result["by_wiki"][wiki] = day_metrics(group, None)
    result["all"] = day_metrics(frame, None)
    result["by_model_version"] = {
        str(v): day_metrics(g, offline.get(str(v))) for v, g in frame.groupby("model_version")
    }

    hours = args.observed_hours
    window = pd.Timedelta(hours=hours)
    seen = frame[frame["event_time"] <= frame["now"] - window].copy()
    seen["y"] = seen["reverted_at"].notna() & (seen["reverted_at"] <= seen["event_time"] + window)
    key = f"observed_{hours:g}h"
    result[key] = {
        "label_hours": hours,
        "rows": len(seen),
        "days": {d: day_metrics(g, None) for d, g in seen.groupby("day")},
        "by_wiki": {w: day_metrics(g, None) for w, g in seen.groupby("wiki")},
        "by_model_version": {
            str(v): day_metrics(g, offline.get(str(v))) for v, g in seen.groupby("model_version")
        },
        "all": day_metrics(seen, None),
    }
    figure = plot_rolling(seen, hours)
    if figure:
        print(f"figure -> {figure}", file=sys.stderr)
    Path(args.out).write_text(json.dumps(result, indent=2, default=str), encoding="utf-8")
    print(json.dumps(result, indent=2, default=str))


if __name__ == "__main__":
    main()
