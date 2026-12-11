"""Experiment 8: signs of a degenerate feedback loop with Wikimedia's model.

(a) Feature importance (gain share) of every LightGBM training run in MLflow, oldest first, and
    its concentration (share of the top 3 features).
(b) Agreement with Wikimedia: Spearman on the offline subset (``subset_scores.parquet`` from
    ``offline_compare.py``) and per day online (``online.json`` from ``online_eval.py``).
(c) Edits grouped by Wikimedia score (low / medium / high): revert rate and PR-AUC of M2 in each
    group. If our model only re-ranked what Wikimedia already flags, it would be no better than
    chance inside a group.

    python scripts/experiments/feedback.py
"""

from __future__ import annotations

import json
import sys
from pathlib import Path
from typing import Any

sys.path.insert(0, str(Path(__file__).resolve().parent))
from hostenv import RESULTS, load_host_env  # noqa: E402

load_host_env()

import figstyle  # noqa: E402
import numpy as np  # noqa: E402
import pandas as pd  # noqa: E402

from wikipulse.training.evaluate import pr_auc  # noqa: E402

EXPERIMENT = "wikipulse-revert-risk"
GROUPS = [(0.0, 0.2, "thấp (< 0,2)"), (0.2, 0.5, "trung bình"), (0.5, 1.01, "cao (≥ 0,5)")]


def importance_runs() -> list[dict[str, Any]]:
    import mlflow

    client = mlflow.MlflowClient()
    exp = client.get_experiment_by_name(EXPERIMENT)
    runs = client.search_runs(
        [exp.experiment_id], order_by=["attributes.start_time ASC"], max_results=200
    )
    out: list[dict[str, Any]] = []
    seen: set[str] = set()
    for run in runs:
        if not run.info.run_name.startswith("lightgbm-"):
            continue
        dataset = run.info.run_name.removeprefix("lightgbm-")
        if dataset in seen:  # the same dataset trained twice: keep the first run
            continue
        seen.add(dataset)
        path = client.download_artifacts(run.info.run_id, "feature_importance.csv")
        table = pd.read_csv(path)
        share = table.set_index("feature")["gain"] / table["gain"].sum()
        out.append(
            {
                "run_id": run.info.run_id,
                "dataset": dataset,
                "start": pd.Timestamp(run.info.start_time, unit="ms", tz="UTC").isoformat(),
                "pr_auc": run.data.metrics.get("pr_auc"),
                "top3_share": float(share.sort_values(ascending=False).head(3).sum()),
                "gain_share": share.to_dict(),
            }
        )
    return out


def groups(frame: pd.DataFrame) -> list[dict[str, Any]]:
    rows = []
    for low, high, name in GROUPS:
        g = frame[(frame.wikimedia_score >= low) & (frame.wikimedia_score < high)]
        y = g["y"].astype(int)
        rows.append(
            {
                "group": name,
                "edits": len(g),
                "positives": int(y.sum()),
                "revert_rate": float(y.mean()) if len(g) else None,
                "pr_auc_m2": pr_auc(y, g["m2"]) if len(g) else None,
                "pr_auc_wikimedia": pr_auc(y, g["wikimedia_score"]) if len(g) else None,
            }
        )
    return rows


def plot(runs: list[dict[str, Any]], top: int = 8) -> Path:
    import matplotlib.pyplot as plt

    figstyle.apply()
    latest = pd.Series(runs[-1]["gain_share"]).sort_values(ascending=False)
    features = list(latest.head(top).index)[::-1]
    fig, ax = plt.subplots(figsize=(6.4, 3.4))
    height = 0.8 / len(runs)
    y = np.arange(len(features))
    for i, run in enumerate(runs):
        values = [run["gain_share"].get(f, 0.0) for f in features]
        label = f"{run['dataset'][:8]} ({run['start'][:10]}, top-3 {run['top3_share']:.0%})"
        ax.barh(
            y + (i - (len(runs) - 1) / 2) * height,
            values,
            height=height * 0.9,
            color=figstyle.SERIES[i],
            label=label,
        )
    ax.set_yticks(y, features)
    ax.set_xlabel("Tỉ trọng gain trong mô hình LightGBM")
    ax.grid(axis="y", visible=False)
    ax.legend(loc="lower right", title="Tập dữ liệu huấn luyện")
    fig.tight_layout()
    return figstyle.save(fig, "exp_feature_importance.png", also=RESULTS)


def main() -> None:
    result: dict[str, Any] = {"runs": importance_runs()}
    subset = RESULTS / "subset_scores.parquet"
    if subset.exists():
        frame = pd.read_parquet(subset)
        result["offline_spearman_m2_wikimedia"] = float(
            frame["m2"].corr(frame["wikimedia_score"], method="spearman")
        )
        result["offline_groups"] = groups(frame)
    online = RESULTS / "online.json"
    if online.exists():
        days = json.loads(online.read_text(encoding="utf-8"))["days"]
        result["online_spearman_by_day"] = {
            d: {
                "spearman": v["spearman_wikimedia"],
                "top1pct_overlap": v["top1pct_overlap_wikimedia"],
            }
            for d, v in days.items()
        }
    figure = plot(result["runs"])
    out = RESULTS / "feedback.json"
    out.write_text(json.dumps(result, indent=2, default=str), encoding="utf-8")
    print(json.dumps({k: v for k, v in result.items() if k != "runs"}, indent=2, default=str))
    for run in result["runs"]:
        top = sorted(run["gain_share"].items(), key=lambda kv: -kv[1])[:5]
        print(
            run["dataset"],
            run["start"][:16],
            f"pr_auc {run['pr_auc']:.4f}",
            f"top3 {run['top3_share']:.2f}",
            [(f, round(v, 3)) for f, v in top],
        )
    print(f"-> {out}, {figure}")


if __name__ == "__main__":
    main()
