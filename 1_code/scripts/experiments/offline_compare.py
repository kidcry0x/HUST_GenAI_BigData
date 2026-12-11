"""Experiment 1: offline comparison of M0 (rules), M1 (LogReg), M2 (LightGBM) and Wikimedia.

Uses the production code paths (``wikipulse.training.train`` fit functions and
``wikipulse.training.evaluate`` metrics) on a saved dataset. M1 and M2 are trained with
several seeds (mean and standard deviation); LightGBM keeps the fixed default
hyper-parameters of the pipeline (no tuning on the validation split). Wikimedia's model is
scored on the validation edits that have a Wikimedia score (``wikimedia_scores.py``); the other
models are re-scored on that same subset for a like-for-like comparison.

    python scripts/experiments/offline_compare.py --dataset-id <id>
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

import figstyle  # noqa: E402
import numpy as np  # noqa: E402
import pandas as pd  # noqa: E402

from wikipulse.config import get_settings  # noqa: E402
from wikipulse.features import FEATURE_COLUMNS  # noqa: E402
from wikipulse.rules import score_rules  # noqa: E402
from wikipulse.storage import s3  # noqa: E402
from wikipulse.training import evaluate  # noqa: E402
from wikipulse.training.dataset import LABEL_COLUMN, load_dataset  # noqa: E402
from wikipulse.training.train import (  # noqa: E402
    DEFAULT_LGBM_PARAMS,
    fit_lightgbm,
    fit_logreg,
    lgbm_params,
    score_fn,
)

SEEDS = (42, 7, 13, 21, 99)


def rules_scores(frame: pd.DataFrame) -> np.ndarray:
    return np.array([score_rules(r) for r in frame[FEATURE_COLUMNS].to_dict("records")])


def rules_latency_p95_ms(frame: pd.DataFrame, n_rows: int = 200) -> float:
    rows = frame[FEATURE_COLUMNS].head(n_rows).to_dict("records")
    timings = []
    for row in rows:
        start = time.perf_counter()
        score_rules(row)
        timings.append((time.perf_counter() - start) * 1000.0)
    return float(np.percentile(timings, 95))


def metrics_for(frame: pd.DataFrame, scores: np.ndarray) -> dict[str, float]:
    y = frame[LABEL_COLUMN].astype(int)
    out = evaluate.classification_metrics(y, scores)
    out.update(evaluate.slice_metrics(frame.assign(score=scores), y_col=LABEL_COLUMN))
    return {k: float(v) for k, v in out.items()}


def mean_std(runs: list[dict[str, float]]) -> dict[str, dict[str, float]]:
    keys = sorted(set().union(*runs))
    return {
        k: {
            "mean": float(np.nanmean([r.get(k, np.nan) for r in runs])),
            "std": float(np.nanstd([r.get(k, np.nan) for r in runs], ddof=1))
            if len(runs) > 1
            else 0.0,
        }
        for k in keys
    }


def slice_counts(frame: pd.DataFrame) -> dict[str, dict[str, int]]:
    out: dict[str, dict[str, int]] = {}
    for column in evaluate.SLICE_COLUMNS:
        if column in frame.columns:
            grouped = frame.groupby(column)[LABEL_COLUMN]
            out[column] = {
                str(k): {"rows": int(v.size), "positives": int(v.sum())}  # type: ignore[dict-item]
                for k, v in grouped
            }
    return out


def plot(curves: list[tuple[str, list[tuple[str, np.ndarray, np.ndarray]]]], name: str) -> Path:
    import matplotlib.pyplot as plt
    from sklearn.metrics import precision_recall_curve

    figstyle.apply()
    fig, axes = plt.subplots(1, len(curves), figsize=(3.4 * len(curves), 3.2), sharey=True)
    axes = np.atleast_1d(axes)
    for ax, (title, series) in zip(axes, curves, strict=True):
        base = None
        for i, (label, y, scores) in enumerate(series):
            precision, recall, _ = precision_recall_curve(y, scores)
            ap = evaluate.pr_auc(y, scores)
            ap_text = f"{ap:.3f}".replace(".", ",")
            ax.plot(recall, precision, label=f"{label} (PR-AUC {ap_text})", **figstyle.style(i))
            base = float(np.mean(y))
        if base is not None:
            ax.axhline(base, color=figstyle.TEXT_2, linewidth=0.8, linestyle=(0, (2, 2)))
            ax.annotate(
                f"tỉ lệ dương {base:.3f}".replace(".", ","),
                (0.01, base),
                xytext=(2, 3),
                textcoords="offset points",
                ha="left",
                fontsize=7,
                color=figstyle.TEXT_2,
            )
        ax.set_title(title)
        ax.set_xlabel("Recall")
        ax.set_xlim(0, 1)
        ax.set_ylim(0, 1)
        ax.legend(loc="upper right")
    axes[0].set_ylabel("Precision")
    fig.tight_layout()
    return figstyle.save(fig, name, also=RESULTS)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--dataset-id", default="")
    parser.add_argument("--seeds", default=",".join(map(str, SEEDS)))
    parser.add_argument("--scores", default=str(RESULTS / "wikimedia_scores.parquet"))
    parser.add_argument("--out", default=str(RESULTS / "offline.json"))
    parser.add_argument("--figure", default="exp_pr_curve.png")
    args = parser.parse_args()
    dataset_id = args.dataset_id or json.loads((RESULTS / "d1.json").read_text())["dataset_id"]
    seeds = [int(s) for s in args.seeds.split(",")]

    settings = get_settings()
    bundle = load_dataset(s3.filesystem_from_settings(settings), settings.s3_bucket, dataset_id)
    train, valid = bundle.train, bundle.valid
    y_train = train[LABEL_COLUMN].astype(int)
    print(f"dataset {dataset_id}: train {len(train)}, valid {len(valid)}", flush=True)

    result: dict[str, Any] = {
        "dataset_id": dataset_id,
        "manifest": bundle.manifest,
        "seeds": seeds,
        "valid_slices": slice_counts(valid),
    }
    m0 = rules_scores(valid)
    result["m0"] = {**metrics_for(valid, m0), "latency_p95_ms_per_row": rules_latency_p95_ms(valid)}

    runs: dict[str, list[dict[str, float]]] = {"m1": [], "m2": []}
    first: dict[str, Any] = {}
    for seed in seeds:
        for name in ("m1", "m2"):
            start = time.perf_counter()
            if name == "m1":
                model = fit_logreg(train, y_train, seed)
            else:
                model = fit_lightgbm(
                    train, y_train, lgbm_params(y_train, DEFAULT_LGBM_PARAMS, seed)
                )
            fit_seconds = time.perf_counter() - start
            scores = score_fn(model)(valid)
            metrics = metrics_for(valid, scores)
            metrics["train_seconds"] = fit_seconds
            metrics["latency_p95_ms_per_row"] = evaluate.latency_p95_ms_per_row(
                score_fn(model), valid
            )
            metrics["model_size_kb"] = evaluate.model_size_kb(model)
            runs[name].append(metrics)
            first.setdefault(name, model)
            print(f"seed {seed} {name}: pr_auc {metrics['pr_auc']:.4f} ({fit_seconds:.0f} s)")
    result["m1"] = mean_std(runs["m1"])
    result["m2"] = mean_std(runs["m2"])
    result["runs"] = runs

    # Wikimedia on the validation edits that carry a Wikimedia score
    curves_sub: list[tuple[str, np.ndarray, np.ndarray]] = []
    if Path(args.scores).exists():
        wm = pd.read_parquet(args.scores)[["wiki", "rev_id", "wikimedia_score"]]
        sub = valid.merge(wm, on=["wiki", "rev_id"], how="inner")
        y_sub = sub[LABEL_COLUMN].astype(int).to_numpy()
        scored = {
            "M0 luật": rules_scores(sub),
            "M1 LogReg": score_fn(first["m1"])(sub),
            "M2 LightGBM": score_fn(first["m2"])(sub),
            "Wikimedia": sub["wikimedia_score"].to_numpy(),
        }
        result["subset"] = {
            "rows": len(sub),
            "positives": int(y_sub.sum()),
            "coverage": {
                w: float(len(sub[sub.wiki == w]) / max(1, len(valid[valid.wiki == w])))
                for w in sorted(valid.wiki.unique())
            },
            "slices": slice_counts(sub),
            "metrics": {k: metrics_for(sub, v) for k, v in scored.items()},
            "spearman_m2_wikimedia": float(
                pd.Series(scored["M2 LightGBM"]).corr(pd.Series(scored["Wikimedia"]), "spearman")
            ),
        }
        curves_sub = [(k, y_sub, v) for k, v in scored.items()]
        sub[["wiki", "rev_id", "user_kind", LABEL_COLUMN, "wikimedia_score"]].assign(
            m0=scored["M0 luật"], m1=scored["M1 LogReg"], m2=scored["M2 LightGBM"]
        ).to_parquet(RESULTS / "subset_scores.parquet")

    y_valid = valid[LABEL_COLUMN].astype(int).to_numpy()
    panels = [
        (
            "Toàn bộ tập kiểm định",
            [
                ("M0 luật", y_valid, m0),
                ("M1 LogReg", y_valid, score_fn(first["m1"])(valid)),
                ("M2 LightGBM", y_valid, score_fn(first["m2"])(valid)),
            ],
        )
    ]
    if curves_sub:
        panels.append(("Bản sửa có điểm Wikimedia", curves_sub))
    figure = plot(panels, args.figure)

    Path(args.out).write_text(json.dumps(result, indent=2, default=str), encoding="utf-8")
    try:
        import mlflow

        mlflow.set_experiment("wikipulse-experiments")
        with mlflow.start_run(run_name=f"exp1-offline-{dataset_id}"):
            mlflow.set_tags({"experiment": "1", "dataset_hash": dataset_id})
            flat = {f"m1_{k}": v["mean"] for k, v in result["m1"].items()}
            flat.update({f"m2_{k}": v["mean"] for k, v in result["m2"].items()})
            flat.update({f"m0_{k}": v for k, v in result["m0"].items()})
            for name, values in result.get("subset", {}).get("metrics", {}).items():
                key = name.split()[0].lower()
                flat.update({f"subset_{key}_{k}": v for k, v in values.items()})
            mlflow.log_metrics({k: v for k, v in flat.items() if np.isfinite(v)})
            mlflow.log_artifact(args.out)
            mlflow.log_artifact(str(figure))
    except Exception as exc:  # logging is best effort; the JSON is the source of the tables
        print(f"MLflow logging skipped: {exc}")
    print(f"-> {args.out}, {figure}")


if __name__ == "__main__":
    main()
