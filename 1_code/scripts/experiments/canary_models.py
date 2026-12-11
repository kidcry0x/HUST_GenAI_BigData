"""Experiment 6 on Kubernetes: register faulty model versions for the canary test.

Each faulty model is registered as a new version of the registered model in the CLUSTER's MLflow
(default http://localhost:30500) WITHOUT moving the ``champion`` alias: the offline gate is
skipped on purpose, so that only the canary (Argo Rollouts + AnalysisTemplate) stands between the
faulty version and the traffic. ``scripts/chaos/deploy-bad-model.sh`` then pins the version.

  B1  constant score (the training base rate)               - same as bad_models_gate.py
  B2  LightGBM trained on shuffled labels                   - same as bad_models_gate.py
  B3  the champion wrapped with +10 ms per call             - same as bad_models_gate.py
  B4  the champion wrapped with +300 ms per call            - above the canary p95 limit (250 ms)
  B5  raises on every call (HTTP 500)                       - checks the 5xx ratio analysis
  B6  constant 0.95 (absurd scores)                         - checks the mean-score analysis

The classes are defined in ``__main__``, so cloudpickle stores them by value: the model-server
image can unpickle them without this file. Writes ``2_results/experiments/canary_models.json``
({fault: version}).

    python scripts/experiments/canary_models.py --dataset-id b71fcd8d718bcea3
"""

from __future__ import annotations

import argparse
import json
import os
import sys
import time
from pathlib import Path
from typing import Any

sys.path.insert(0, str(Path(__file__).resolve().parent))
from hostenv import RESULTS, load_host_env  # noqa: E402

load_host_env()

import numpy as np  # noqa: E402

from wikipulse.config import get_settings  # noqa: E402
from wikipulse.features import FEATURE_COLUMNS, FEATURE_SET_VERSION  # noqa: E402
from wikipulse.storage import s3  # noqa: E402
from wikipulse.training.dataset import LABEL_COLUMN, load_dataset  # noqa: E402
from wikipulse.training.train import TrainConfig, fit_lightgbm, lgbm_params  # noqa: E402


class Constant:
    """Always the same probability."""

    def __init__(self, p: float) -> None:
        self.p = p

    def predict_proba(self, x: Any) -> np.ndarray:
        n = len(x)
        return np.column_stack([np.full(n, 1 - self.p), np.full(n, self.p)])


class Slow:
    """A good model behind an artificial delay."""

    def __init__(self, model: Any, delay_s: float) -> None:
        self.model = model
        self.delay_s = delay_s

    def predict_proba(self, x: Any) -> np.ndarray:
        time.sleep(self.delay_s)
        return self.model.predict_proba(x)


class Failing:
    """Loads fine, raises on every prediction."""

    def predict_proba(self, x: Any) -> np.ndarray:
        raise RuntimeError("faulty model B5: prediction always fails")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--dataset-id", required=True, help="dataset in the Compose S3 (for B2)")
    parser.add_argument("--tracking-uri", default="http://localhost:30500")
    parser.add_argument("--only", default="", help="comma list, e.g. B1,B4 (default: all)")
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--out", default=str(RESULTS / "canary_models.json"))
    args = parser.parse_args()

    settings = get_settings()
    bundle = load_dataset(
        s3.filesystem_from_settings(settings), settings.s3_bucket, args.dataset_id
    )
    x = bundle.train[FEATURE_COLUMNS]
    y = bundle.train[LABEL_COLUMN].astype(int)

    os.environ["MLFLOW_TRACKING_URI"] = args.tracking_uri
    import mlflow
    import mlflow.sklearn
    from mlflow import MlflowClient
    from mlflow.models import infer_signature

    mlflow.set_tracking_uri(args.tracking_uri)
    client = MlflowClient(tracking_uri=args.tracking_uri)
    name = settings.model_name
    champ = client.get_model_version_by_alias(name, "champion")
    good = mlflow.sklearn.load_model(f"models:/{name}/{champ.version}")
    threshold = (champ.tags or {}).get("threshold", "0.5")
    print(f"cluster champion: v{champ.version} (threshold {threshold})")

    def shuffled() -> Any:
        params = lgbm_params(y, TrainConfig(seed=args.seed).lgbm_params, args.seed)
        return fit_lightgbm(x, y.sample(frac=1.0, random_state=args.seed).to_numpy(), params)

    faults: dict[str, tuple[str, Any]] = {
        "B1": ("điểm hằng số", lambda: Constant(float(y.mean()))),
        "B2": ("nhãn xáo trộn", shuffled),
        "B3": ("chậm +10 ms", lambda: Slow(good, 0.010)),
        "B4": ("chậm +300 ms", lambda: Slow(good, 0.300)),
        "B5": ("lỗi mọi lần gọi", Failing),
        "B6": ("điểm hằng số 0,95", lambda: Constant(0.95)),
    }
    wanted = [f.strip() for f in args.only.split(",") if f.strip()] or list(faults)
    out_path = Path(args.out)
    result: dict[str, Any] = json.loads(out_path.read_text("utf-8")) if out_path.exists() else {}
    result.update({"champion_version": str(champ.version), "tracking_uri": args.tracking_uri})
    example = bundle.valid[FEATURE_COLUMNS].head(5).astype("float64")
    mlflow.set_experiment("canary-faulty-models")
    for key in wanted:
        label, build = faults[key]
        model = build()
        try:
            signature = infer_signature(example, model.predict_proba(example)[:, 1])
        except RuntimeError:
            signature = infer_signature(example, np.zeros(len(example)))
        with mlflow.start_run(run_name=f"{key}-{label}"):
            mlflow.set_tags({"fault": key, "fault_label": label, "experiment": "canary"})
            info = mlflow.sklearn.log_model(
                sk_model=model,
                name="model",
                signature=signature,
                registered_model_name=name,
                serialization_format="cloudpickle",
                metadata={
                    "threshold": float(threshold),
                    "model_name": name,
                    "feature_set_version": FEATURE_SET_VERSION,
                },
            )
        version = str(info.registered_model_version)
        for tag, value in {
            "threshold": threshold,
            "feature_set_version": FEATURE_SET_VERSION,
            "fault": key,
            "gate_passed": "skipped",
        }.items():
            client.set_model_version_tag(name, version, tag, str(value))
        result.setdefault("faults", {})[key] = {"label": label, "version": version}
        print(f"{key} ({label}) -> version {version}")
    after = client.get_model_version_by_alias(name, "champion").version
    print(f"champion alias still v{after}")
    out_path.write_text(json.dumps(result, indent=2, ensure_ascii=False), "utf-8")
    print(f"-> {out_path}")


if __name__ == "__main__":
    main()
