"""Train LogReg (baseline) + LightGBM (challenger), log to MLflow, register, gate, promote.

Per run: params, metrics (``pr_auc``, ``roc_auc``, ``precision_at_100``, ``precision_at_1pct``,
``recall_at_fpr_1pct``, ``brier``, ``latency_p95_ms_per_row``, ``model_size_kb``, slices) and
artifacts (``pr_curve.png``, ``feature_importance.csv``, ``behavioral.json``,
``reference_features.parquet``). LightGBM is registered as a new version of
``wikipulse-revert-risk`` with alias ``challenger``; :mod:`wikipulse.training.gate`
decides whether it also becomes ``champion``.
"""

from __future__ import annotations

import inspect
import json
import math
import os
import subprocess
import tempfile
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import numpy as np
import pandas as pd
from sklearn.linear_model import LogisticRegression
from sklearn.pipeline import Pipeline
from sklearn.preprocessing import StandardScaler

from wikipulse.features import FEATURE_COLUMNS, FEATURE_SET_VERSION
from wikipulse.logging import get_logger
from wikipulse.modeling import registry
from wikipulse.training import evaluate
from wikipulse.training.behavioral import run_behavioral_tests
from wikipulse.training.dataset import LABEL_COLUMN, DatasetBundle
from wikipulse.training.gate import GateDecision, decide

log = get_logger(__name__)

EXPERIMENT_NAME = "wikipulse-revert-risk"
REFERENCE_ROWS = 20_000

DEFAULT_LGBM_PARAMS: dict[str, Any] = {
    "n_estimators": 300,
    "learning_rate": 0.05,
    "num_leaves": 31,
    "min_child_samples": 40,
    "subsample": 0.8,
    "subsample_freq": 1,
    "colsample_bytree": 0.8,
    "reg_lambda": 1.0,
}


@dataclass
class TrainConfig:
    """Training hyper-parameters and gate settings."""

    seed: int = 42
    lgbm_params: dict[str, Any] = field(default_factory=lambda: dict(DEFAULT_LGBM_PARAMS))
    logreg_c: float = 1.0
    min_delta: float = 0.0
    max_latency_ms: float = 5.0
    reference_rows: int = REFERENCE_ROWS


@dataclass
class ModelReport:
    """Evaluation of one trained model on the validation split."""

    name: str
    model: Any
    metrics: dict[str, float]
    threshold: float
    behavioral: dict[str, Any]
    params: dict[str, Any]
    run_id: str | None = None
    version: str | None = None


@dataclass
class TrainResult:
    """Outcome of :func:`run_training`."""

    dataset_id: str
    baseline: ModelReport
    challenger: ModelReport
    gate: GateDecision
    champion_version: str | None
    promoted: bool

    def summary(self) -> dict[str, Any]:
        """Compact JSON-able summary (flow return value)."""
        return {
            "dataset_id": self.dataset_id,
            "baseline_pr_auc": self.baseline.metrics.get("pr_auc"),
            "challenger_pr_auc": self.challenger.metrics.get("pr_auc"),
            "challenger_version": self.challenger.version,
            "previous_champion_version": self.champion_version,
            "gate": self.gate.to_dict(),
            "promoted": self.promoted,
        }


# --------------------------------------------------------------------------- models


def fit_logreg(x: pd.DataFrame, y: pd.Series, seed: int = 42, c: float = 1.0) -> Pipeline:
    """StandardScaler + LogisticRegression(class_weight="balanced").

    ``c`` is the inverse regularization strength; scikit-learn >= 1.10 spells it ``alpha = 1 / C``.
    """
    strength: dict[str, float] = (
        {"alpha": 1.0 / c}
        if "alpha" in inspect.signature(LogisticRegression).parameters
        else {"C": c}
    )
    clf = LogisticRegression(class_weight="balanced", max_iter=2000, random_state=seed, **strength)
    model = Pipeline([("scaler", StandardScaler()), ("clf", clf)])
    return model.fit(x[FEATURE_COLUMNS], y)


def lgbm_params(y: pd.Series, base: dict[str, Any], seed: int) -> dict[str, Any]:
    """LightGBM params for the training labels ``y``.

    No ``scale_pos_weight``: re-weighting the ~5 % positives by ~18x inflated every score
    (mean 0.26 for a 5.6 % base rate, Brier worse than a constant predictor), which breaks
    the probability semantics that thresholds, the canary score check and the comparison
    with Wikimedia's model rely on. PR-AUC (ranking) was unchanged without it.
    """
    del y  # kept in the signature: the data-dependent params belong here
    return {
        **base,
        "random_state": seed,
        "n_jobs": 1,
        "verbose": -1,
        "deterministic": True,
    }


def fit_lightgbm(x: pd.DataFrame, y: pd.Series, params: dict[str, Any]) -> Any:
    """Fit an ``LGBMClassifier``."""
    from lightgbm import LGBMClassifier

    return LGBMClassifier(**params).fit(x[FEATURE_COLUMNS], y)


def score_fn(model: Any) -> Any:
    """Return ``frame -> P(y=1)`` for a fitted sklearn-compatible model."""

    def score(frame: pd.DataFrame) -> np.ndarray:
        return np.asarray(model.predict_proba(frame[FEATURE_COLUMNS]))[:, 1]

    return score


def feature_importance(model: Any) -> pd.DataFrame:
    """Feature importance table (gain/split for LightGBM, |coef| for LogReg)."""
    if hasattr(model, "booster_"):
        booster = model.booster_
        return pd.DataFrame(
            {
                "feature": FEATURE_COLUMNS,
                "gain": booster.feature_importance(importance_type="gain"),
                "split": booster.feature_importance(importance_type="split"),
            }
        ).sort_values("gain", ascending=False)
    coef = np.asarray(model.named_steps["clf"].coef_).ravel()
    return pd.DataFrame(
        {"feature": FEATURE_COLUMNS, "coef": coef, "abs_coef": np.abs(coef)}
    ).sort_values("abs_coef", ascending=False)


def evaluate_model(
    name: str, model: Any, valid: pd.DataFrame, params: dict[str, Any], seed: int
) -> ModelReport:
    """Compute metrics, F1-optimal threshold and behavioral tests on the validation split."""
    score = score_fn(model)
    scores = score(valid)
    y = valid[LABEL_COLUMN].astype(int)
    metrics = evaluate.classification_metrics(y, scores)
    frame = valid.assign(score=scores)
    metrics.update(evaluate.slice_metrics(frame, y_col=LABEL_COLUMN))
    metrics["latency_p95_ms_per_row"] = evaluate.latency_p95_ms_per_row(score, valid)
    metrics["model_size_kb"] = evaluate.model_size_kb(model)
    threshold = evaluate.best_f1_threshold(y, scores)
    behavioral = run_behavioral_tests(score, valid, threshold, seed)
    return ModelReport(name, model, metrics, threshold, behavioral, params)


# --------------------------------------------------------------------------- MLflow


def git_sha() -> str:
    """Commit of the code being trained (``GIT_SHA`` env, else ``git rev-parse``)."""
    for var in ("GIT_SHA", "WIKIPULSE_GIT_SHA", "GITHUB_SHA"):
        if os.environ.get(var):
            return os.environ[var]
    try:
        out = subprocess.run(
            ["git", "rev-parse", "HEAD"], capture_output=True, text=True, timeout=5, check=False
        )
        return out.stdout.strip() or "unknown"
    except (OSError, subprocess.SubprocessError):
        return "unknown"


def _finite(metrics: dict[str, float]) -> dict[str, float]:
    return {k: float(v) for k, v in metrics.items() if v is not None and not math.isnan(float(v))}


def _pip_requirements() -> list[str]:
    import importlib.metadata as md

    reqs = []
    for pkg in ("scikit-learn", "lightgbm", "numpy", "pandas", "cloudpickle"):
        try:
            reqs.append(f"{pkg}=={md.version(pkg)}")
        except md.PackageNotFoundError:
            continue
    return reqs


def _write_artifacts(
    report: ModelReport, bundle: DatasetBundle, workdir: Path, reference_rows: int, seed: int
) -> Path:
    out = workdir / report.name
    out.mkdir(parents=True, exist_ok=True)
    score = score_fn(report.model)
    evaluate.plot_pr_curve(
        bundle.valid[LABEL_COLUMN],
        score(bundle.valid),
        out / "pr_curve.png",
        title=f"{report.name} — validation",
    )
    feature_importance(report.model).to_csv(out / "feature_importance.csv", index=False)
    (out / "behavioral.json").write_text(json.dumps(report.behavioral, indent=2), encoding="utf-8")
    train = bundle.train
    sample = (
        train.sample(n=min(reference_rows, len(train)), random_state=seed) if len(train) else train
    )
    reference = sample[FEATURE_COLUMNS + ["wiki", "event_time"]].copy()
    reference["score"] = score(sample) if len(sample) else []
    reference.to_parquet(out / "reference_features.parquet", index=False)
    return out


def log_run(
    report: ModelReport,
    bundle: DatasetBundle,
    sha: str,
    config: TrainConfig,
    workdir: Path,
    registered_name: str | None = None,
) -> tuple[str, str | None]:
    """Log one model run; returns ``(run_id, registered_version)``."""
    import mlflow
    import mlflow.sklearn
    from mlflow.models import infer_signature

    with mlflow.start_run(run_name=f"{report.name}-{bundle.dataset_id}") as run:
        mlflow.set_tags(
            {
                "model_type": report.name,
                "dataset_hash": bundle.dataset_id,
                "dataset_source": bundle.manifest.get("source", ""),
                "feature_set_version": FEATURE_SET_VERSION,
                "git_sha": sha,
            }
        )
        mlflow.log_params(
            {
                **{k: v for k, v in report.params.items() if k != "verbose"},
                "seed": config.seed,
                "rows_train": len(bundle.train),
                "rows_valid": len(bundle.valid),
                "dataset_id": bundle.dataset_id,
            }
        )
        mlflow.log_metrics(_finite(report.metrics))
        mlflow.log_metric("threshold", report.threshold)
        mlflow.log_dict(bundle.manifest, "dataset_manifest.json")
        mlflow.log_artifacts(
            str(_write_artifacts(report, bundle, workdir, config.reference_rows, config.seed))
        )
        # Explicit signature: float features in, P(revert) out (not sklearn's integer ``predict``).
        example = bundle.valid[FEATURE_COLUMNS].head(5).astype("float64")
        signature = (
            infer_signature(example, report.model.predict_proba(example)[:, 1])
            if len(example)
            else None
        )
        info = mlflow.sklearn.log_model(
            sk_model=report.model,
            name="model",
            signature=signature,
            input_example=example.head(3) if len(example) else None,
            registered_model_name=registered_name,
            serialization_format="cloudpickle",
            pip_requirements=_pip_requirements(),
            metadata={
                "threshold": report.threshold,
                "feature_set_version": FEATURE_SET_VERSION,
                "model_name": registered_name or report.name,
            },
        )
        version = getattr(info, "registered_model_version", None)
        return run.info.run_id, (str(version) if version is not None else None)


def champion_pr_auc_on(
    client: Any, name: str, valid: pd.DataFrame
) -> tuple[str | None, float | None]:
    """Score the current champion on the same validation split (if compatible)."""
    import mlflow.sklearn

    mv = registry.get_version_by_alias(client, name, registry.CHAMPION)
    if mv is None:
        return None, None
    if (mv.tags or {}).get("feature_set_version", FEATURE_SET_VERSION) != FEATURE_SET_VERSION:
        log.warning("champion uses another feature set; comparing with baseline only")
        return str(mv.version), None
    model = mlflow.sklearn.load_model(registry.model_uri(name, version=str(mv.version)))
    return str(mv.version), evaluate.pr_auc(valid[LABEL_COLUMN], score_fn(model)(valid))


def push_train_metrics(gateway: str, result: TrainResult) -> None:
    """Push ``wikipulse_train_*`` and ``wikipulse_gate_passed`` to the Pushgateway (job ``train``)."""
    from prometheus_client import CollectorRegistry, Gauge, push_to_gateway

    reg = CollectorRegistry()
    Gauge("wikipulse_train_last_success_unixtime", "Last successful training", registry=reg).set(
        time.time()
    )
    pr = Gauge("wikipulse_train_pr_auc", "Validation PR-AUC", ["model"], registry=reg)
    for report in (result.baseline, result.challenger):
        pr.labels(report.name).set(report.metrics.get("pr_auc", float("nan")))
    Gauge("wikipulse_gate_passed", "1 if the last gate passed", registry=reg).set(
        int(result.gate.passed)
    )
    push_to_gateway(gateway, job="train", registry=reg)


# --------------------------------------------------------------------------- orchestration


def train_models(bundle: DatasetBundle, config: TrainConfig) -> tuple[ModelReport, ModelReport]:
    """Fit and evaluate both models (no MLflow)."""
    x, y = bundle.train[FEATURE_COLUMNS], bundle.train[LABEL_COLUMN].astype(int)
    if y.nunique() < 2:
        raise ValueError("training split needs both classes")
    logreg = fit_logreg(x, y, config.seed, config.logreg_c)
    baseline = evaluate_model(
        "logreg",
        logreg,
        bundle.valid,
        {"model": "logreg", "C": config.logreg_c, "class_weight": "balanced"},
        config.seed,
    )
    params = lgbm_params(y, config.lgbm_params, config.seed)
    lgbm = fit_lightgbm(x, y, params)
    challenger = evaluate_model(
        "lightgbm", lgbm, bundle.valid, {"model": "lightgbm", **params}, config.seed
    )
    return baseline, challenger


def run_training(
    bundle: DatasetBundle,
    settings: Any,
    config: TrainConfig | None = None,
    auto_promote: bool = False,
    client: Any = None,
    push_metrics: bool = True,
) -> TrainResult:
    """Full training pipeline with MLflow logging, registration, gate and optional promotion."""
    import mlflow

    cfg = config or TrainConfig()
    if client is None:
        registry.configure_mlflow(settings)
        client = registry.get_client()
    mlflow.set_experiment(EXPERIMENT_NAME)
    name = settings.model_name
    baseline, challenger = train_models(bundle, cfg)
    sha = git_sha()
    with tempfile.TemporaryDirectory() as tmp:
        baseline.run_id, _ = log_run(baseline, bundle, sha, cfg, Path(tmp))
        challenger.run_id, challenger.version = log_run(
            challenger, bundle, sha, cfg, Path(tmp), registered_name=name
        )
    if challenger.version is None:
        raise RuntimeError("challenger was not registered")
    registry.set_version_tags(
        client,
        name,
        challenger.version,
        {
            "threshold": challenger.threshold,
            "feature_set_version": FEATURE_SET_VERSION,
            "dataset_hash": bundle.dataset_id,
            "git_sha": sha,
            "pr_auc": challenger.metrics["pr_auc"],
        },
    )
    champion_version, champion_pr_auc = champion_pr_auc_on(client, name, bundle.valid)
    registry.set_alias(client, name, registry.CHALLENGER, challenger.version)
    gate = decide(
        challenger_pr_auc=challenger.metrics["pr_auc"],
        latency_p95_ms=challenger.metrics["latency_p95_ms_per_row"],
        behavioral_passed=bool(challenger.behavioral["all_passed"]),
        baseline_pr_auc=baseline.metrics["pr_auc"],
        champion_pr_auc=champion_pr_auc,
        min_delta=cfg.min_delta,
        max_latency_ms=cfg.max_latency_ms,
        brier=challenger.metrics.get("brier"),
        base_rate=float(bundle.valid[LABEL_COLUMN].mean()) if len(bundle.valid) else None,
    )
    promoted = bool(gate.passed and auto_promote)
    if promoted:
        registry.set_alias(client, name, registry.CHAMPION, challenger.version)
    registry.set_version_tags(client, name, challenger.version, {"gate_passed": gate.passed})
    with mlflow.start_run(run_id=challenger.run_id):
        mlflow.log_dict(gate.to_dict(), "gate.json")
        mlflow.set_tag("gate_passed", str(gate.passed))
        mlflow.set_tag("promoted", str(promoted))
    result = TrainResult(bundle.dataset_id, baseline, challenger, gate, champion_version, promoted)
    log.info("training done", extra=result.summary())
    if push_metrics:
        try:
            push_train_metrics(settings.pushgateway_url, result)
        except OSError as exc:
            log.warning("pushgateway unavailable", extra={"error": str(exc)})
    return result
