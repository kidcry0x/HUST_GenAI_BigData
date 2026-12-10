"""Experiment 7 (data choice): how much history should a retrain use?

Rolling origin on D1: for each origin T, the evaluation window is [T, T + 2 days) and M2 is
trained on the N days that end 48 h before T (the label window: at retrain time T, newer edits
have no matured label yet). Same LightGBM parameters and seed as the pipeline; several origins,
so the answer does not rest on a single split.

    python scripts/experiments/retrain_window.py --dataset-id <id>
"""

from __future__ import annotations

import argparse
import json
import sys
import time
from pathlib import Path
from typing import Any

sys.path.insert(0, str(Path(__file__).resolve().parent))
from hostenv import RESULTS, load_host_env  # noqa: E402

load_host_env()

import numpy as np  # noqa: E402
import pandas as pd  # noqa: E402

from wikipulse.config import get_settings  # noqa: E402
from wikipulse.storage import s3  # noqa: E402
from wikipulse.training import evaluate  # noqa: E402
from wikipulse.training.dataset import LABEL_COLUMN, load_dataset  # noqa: E402
from wikipulse.training.train import (  # noqa: E402
    DEFAULT_LGBM_PARAMS,
    fit_lightgbm,
    lgbm_params,
    score_fn,
)

GAP = pd.Timedelta(hours=48)
EVAL = pd.Timedelta(days=2)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--dataset-id", default="")
    parser.add_argument("--windows", default="3,7,14,all")
    parser.add_argument("--origins", type=int, default=3, help="origins 2 days apart, newest last")
    parser.add_argument("--out", default=str(RESULTS / "retrain_window.json"))
    args = parser.parse_args()
    dataset_id = args.dataset_id or json.loads((RESULTS / "d1.json").read_text())["dataset_id"]
    settings = get_settings()
    bundle = load_dataset(s3.filesystem_from_settings(settings), settings.s3_bucket, dataset_id)
    frame = pd.concat([bundle.train, bundle.valid], ignore_index=True)
    frame["event_time"] = pd.to_datetime(frame["event_time"], utc=True)
    frame = frame.sort_values(["event_time", "rev_id"], kind="stable").reset_index(drop=True)
    first, last = frame["event_time"].min(), frame["event_time"].max()
    print(f"dataset {dataset_id}: {len(frame)} rows, {first} .. {last}", flush=True)

    origins = [last - EVAL - i * EVAL for i in range(args.origins)][::-1]
    rows: list[dict[str, Any]] = []
    for origin in origins:
        valid = frame[(frame.event_time >= origin) & (frame.event_time < origin + EVAL)]
        train_end = origin - GAP
        for window in args.windows.split(","):
            start = first if window == "all" else train_end - pd.Timedelta(days=float(window))
            if start < first:
                continue
            train = frame[(frame.event_time >= start) & (frame.event_time < train_end)]
            y = train[LABEL_COLUMN].astype(int)
            began = time.perf_counter()
            model = fit_lightgbm(train, y, lgbm_params(y, DEFAULT_LGBM_PARAMS, 42))
            seconds = time.perf_counter() - began
            scores = score_fn(model)(valid)
            yv = valid[LABEL_COLUMN].astype(int)
            row = {
                "origin": origin.isoformat(),
                "window": window,
                "train_days": round((train_end - start) / pd.Timedelta(days=1), 2),
                "train_rows": len(train),
                "train_positives": int(y.sum()),
                "valid_rows": len(valid),
                "valid_positives": int(yv.sum()),
                "pr_auc": evaluate.pr_auc(yv, scores),
                "train_seconds": seconds,
                **{
                    k: v
                    for k, v in evaluate.slice_metrics(
                        valid.assign(score=scores), LABEL_COLUMN
                    ).items()
                    if k.startswith("pr_auc__wiki")
                },
            }
            rows.append(row)
            print(json.dumps(row), flush=True)

    table = pd.DataFrame(rows)
    summary = (
        table.groupby("window", sort=False)
        .agg(
            train_days=("train_days", "mean"),
            train_rows=("train_rows", "mean"),
            pr_auc_mean=("pr_auc", "mean"),
            pr_auc_std=("pr_auc", "std"),
            train_seconds=("train_seconds", "mean"),
            origins=("origin", "count"),
        )
        .reset_index()
    )
    # rank of each window within its origin (1 = best), averaged over origins
    table["rank"] = table.groupby("origin")["pr_auc"].rank(ascending=False)
    summary["mean_rank"] = summary["window"].map(table.groupby("window")["rank"].mean())
    result = {
        "dataset_id": dataset_id,
        "gap_hours": 48,
        "eval_days": 2,
        "origins": [o.isoformat() for o in origins],
        "rows": rows,
        "summary": json.loads(summary.replace({np.nan: None}).to_json(orient="records")),
    }
    Path(args.out).write_text(json.dumps(result, indent=2), encoding="utf-8")
    print(summary.to_string(index=False))


if __name__ == "__main__":
    main()
