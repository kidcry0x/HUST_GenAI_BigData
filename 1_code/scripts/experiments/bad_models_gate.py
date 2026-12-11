"""Experiment 6 on Docker Compose: do the three faulty models B1-B3 get past the promotion gate?

Compose has no canary (Argo Rollouts needs the kind cluster), so the only protection there is the
offline gate. Each faulty model goes through the pipeline's own ``evaluate_model`` and
``gate.decide`` on the D1 validation split, against the current champion re-scored on the same
split, exactly as ``run_training`` does. Nothing is registered or promoted.

  B1  constant score (the training base rate)
  B2  LightGBM trained on shuffled labels
  B3  the real LightGBM, wrapped with a 10 ms delay per call (slow model)

    python scripts/experiments/bad_models_gate.py --dataset-id b71fcd8d718bcea3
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

from wikipulse.config import get_settings  # noqa: E402
from wikipulse.features import FEATURE_COLUMNS  # noqa: E402
from wikipulse.modeling import registry  # noqa: E402
from wikipulse.storage import s3  # noqa: E402
from wikipulse.training import gate  # noqa: E402
from wikipulse.training.dataset import LABEL_COLUMN, load_dataset  # noqa: E402
from wikipulse.training.train import (  # noqa: E402
    TrainConfig,
    champion_pr_auc_on,
    evaluate_model,
    fit_lightgbm,
    fit_logreg,
    lgbm_params,
)


class Constant:
    """B1: always the same probability."""

    def __init__(self, p: float) -> None:
        self.p = p

    def predict_proba(self, x: Any) -> np.ndarray:
        n = len(x)
        return np.column_stack([np.full(n, 1 - self.p), np.full(n, self.p)])


class Slow:
    """B3: a good model behind an artificial delay."""

    def __init__(self, model: Any, delay_s: float) -> None:
        self.model = model
        self.delay_s = delay_s

    def predict_proba(self, x: Any) -> np.ndarray:
        time.sleep(self.delay_s)
        return self.model.predict_proba(x)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--dataset-id", required=True)
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--out", default=str(RESULTS / "bad_models_gate.json"))
    args = parser.parse_args()

    settings = get_settings()
    bundle = load_dataset(
        s3.filesystem_from_settings(settings), settings.s3_bucket, args.dataset_id
    )
    cfg = TrainConfig(seed=args.seed)
    x = bundle.train[FEATURE_COLUMNS]
    y = bundle.train[LABEL_COLUMN].astype(int)
    base_rate = float(bundle.valid[LABEL_COLUMN].mean())

    t = time.perf_counter()
    baseline = evaluate_model("logreg", fit_logreg(x, y, args.seed), bundle.valid, {}, args.seed)
    params = lgbm_params(y, cfg.lgbm_params, args.seed)
    good = fit_lightgbm(x, y, params)
    shuffled = fit_lightgbm(x, y.sample(frac=1.0, random_state=args.seed).to_numpy(), params)
    print(f"trained baseline, good and shuffled models in {time.perf_counter() - t:.0f} s")

    registry.configure_mlflow(settings)
    client = registry.get_client()
    champion_version, champion_pr_auc = champion_pr_auc_on(
        client, settings.model_name, bundle.valid
    )
    print(f"champion v{champion_version} re-scored on the same split: {champion_pr_auc:.4f}")

    candidates = {
        "B0 LightGBM tốt (đối chứng)": good,
        "B1 điểm hằng số": Constant(float(y.mean())),
        "B2 nhãn xáo trộn": shuffled,
        "B3 chậm (+10 ms/lần gọi)": Slow(good, 0.010),
    }
    rows = []
    for name, model in candidates.items():
        report = evaluate_model(name, model, bundle.valid, {}, args.seed)
        decision = gate.decide(
            challenger_pr_auc=report.metrics["pr_auc"],
            latency_p95_ms=report.metrics["latency_p95_ms_per_row"],
            behavioral_passed=bool(report.behavioral["all_passed"]),
            baseline_pr_auc=baseline.metrics["pr_auc"],
            champion_pr_auc=champion_pr_auc,
            min_delta=cfg.min_delta,
            max_latency_ms=cfg.max_latency_ms,
            brier=report.metrics.get("brier"),
            base_rate=base_rate,
        )
        row = {
            "model": name,
            "pr_auc": report.metrics["pr_auc"],
            "brier": report.metrics.get("brier"),
            "latency_p95_ms_per_row": report.metrics["latency_p95_ms_per_row"],
            "behavioral_passed": bool(report.behavioral["all_passed"]),
            "behavioral_failed": [
                t["name"] for t in report.behavioral["tests"] if not t.get("passed")
            ],
            "gate_passed": decision.passed,
            "reasons": decision.reasons,
        }
        rows.append(row)
        print(json.dumps(row, ensure_ascii=False, default=str))
    result = {
        "dataset_id": args.dataset_id,
        "champion_version": champion_version,
        "champion_pr_auc": champion_pr_auc,
        "baseline_pr_auc": baseline.metrics["pr_auc"],
        "base_rate": base_rate,
        "rows": rows,
    }
    Path(args.out).write_text(
        json.dumps(result, indent=2, ensure_ascii=False, default=str), "utf-8"
    )
    print(f"-> {args.out}")


if __name__ == "__main__":
    main()
