"""Feature drift (Evidently 0.7+) and prediction drift (two-sample KS on scores).

Reference features: ``reference_features.parquet`` logged with the champion's MLflow run.
Reference scores: predictions of the same hours one week earlier (daily/weekly cycles do not
raise false alarms); falls back to the champion's scores on the reference sample.
Results are pushed to the Pushgateway (job ``drift_check``) and the HTML report is saved to
``reports/drift/{YYYY-MM-DD}/{HHMMSS}.html``.
"""

from __future__ import annotations

import math
import time
from dataclasses import asdict, dataclass, field
from datetime import datetime, timedelta
from typing import Any

import numpy as np
import pandas as pd
from scipy.stats import ks_2samp

from wikipulse.features import FEATURE_COLUMNS
from wikipulse.logging import get_logger
from wikipulse.schemas import utcnow

log = get_logger(__name__)

DRIFT_SHARE_THRESHOLD = 0.3
DEFAULT_METHOD = "psi"
MIN_ROWS = 30
MIN_WEEKLY_SCORES = 50


@dataclass
class DriftResult:
    """Summary of a drift check."""

    drift_share: float
    drift_detected: bool
    drifted_columns: int
    prediction_pvalue: float
    n_reference: int
    n_current: int
    feature_scores: dict[str, float] = field(default_factory=dict)
    feature_methods: dict[str, str] = field(default_factory=dict)
    reference_scores_source: str = ""
    report_path: str | None = None

    def to_dict(self) -> dict[str, Any]:
        """JSON-able representation (NaN -> None)."""
        data = asdict(self)
        for key, value in list(data.items()):
            if isinstance(value, float) and math.isnan(value):
                data[key] = None
        return data


def build_report(
    reference: pd.DataFrame,
    current: pd.DataFrame,
    columns: list[str] | None = None,
    method: str = DEFAULT_METHOD,
    drift_share: float = DRIFT_SHARE_THRESHOLD,
) -> Any:
    """Run an Evidently ``DataDriftPreset`` report; returns the snapshot."""
    from evidently import DataDefinition, Dataset, Report
    from evidently.presets import DataDriftPreset

    cols = columns or FEATURE_COLUMNS
    definition = DataDefinition(numerical_columns=cols)
    ref = Dataset.from_pandas(reference[cols].astype(float), data_definition=definition)
    cur = Dataset.from_pandas(current[cols].astype(float), data_definition=definition)
    report = Report([DataDriftPreset(columns=cols, num_method=method, drift_share=drift_share)])
    return report.run(current_data=cur, reference_data=ref)


def parse_snapshot(snapshot: dict[str, Any]) -> tuple[float, int, dict[str, float], dict[str, str]]:
    """Extract ``(drift_share, drifted_count, per-feature score, per-feature method)``."""
    share, count = float("nan"), 0
    scores: dict[str, float] = {}
    methods: dict[str, str] = {}
    for metric in snapshot.get("metrics", []):
        config = metric.get("config", {})
        kind = str(config.get("type", ""))
        value = metric.get("value")
        if kind.endswith("DriftedColumnsCount") and isinstance(value, dict):
            share = float(value.get("share", float("nan")))
            count = int(value.get("count", 0))
        elif kind.endswith("ValueDrift") and "column" in config:
            scores[str(config["column"])] = float(value) if value is not None else float("nan")
            methods[str(config["column"])] = str(config.get("method", ""))
    return share, count, scores, methods


def ks_pvalue(reference_scores: Any, current_scores: Any) -> float:
    """Two-sample Kolmogorov-Smirnov p-value (NaN when either sample is empty)."""
    ref = np.asarray(reference_scores, dtype=float)
    cur = np.asarray(current_scores, dtype=float)
    ref, cur = ref[~np.isnan(ref)], cur[~np.isnan(cur)]
    if ref.size == 0 or cur.size == 0:
        return float("nan")
    return float(ks_2samp(ref, cur).pvalue)


def compute_drift(
    reference: pd.DataFrame,
    current: pd.DataFrame,
    reference_scores: Any,
    current_scores: Any,
    method: str = DEFAULT_METHOD,
    threshold: float = DRIFT_SHARE_THRESHOLD,
) -> tuple[DriftResult, Any]:
    """Compute feature + prediction drift; returns ``(result, evidently_snapshot)``."""
    snapshot = build_report(reference, current, method=method, drift_share=threshold)
    share, count, scores, methods = parse_snapshot(snapshot.dict())
    result = DriftResult(
        drift_share=share,
        drift_detected=bool(not math.isnan(share) and share > threshold),
        drifted_columns=count,
        prediction_pvalue=ks_pvalue(reference_scores, current_scores),
        n_reference=len(reference),
        n_current=len(current),
        feature_scores=scores,
        feature_methods=methods,
    )
    return result, snapshot


def push_drift_metrics(gateway: str, result: DriftResult) -> None:
    """Push ``wikipulse_drift_*`` gauges (job ``drift_check``)."""
    from prometheus_client import CollectorRegistry, Gauge, push_to_gateway

    reg = CollectorRegistry()
    Gauge("wikipulse_drift_share", "Share of drifted features", registry=reg).set(
        result.drift_share
    )
    Gauge("wikipulse_drift_detected", "1 if drift share exceeds threshold", registry=reg).set(
        int(result.drift_detected)
    )
    per_feature = Gauge(
        "wikipulse_feature_drift_score", "Per-feature drift score", ["feature"], registry=reg
    )
    for feature, score in result.feature_scores.items():
        per_feature.labels(feature).set(score)
    Gauge("wikipulse_prediction_drift_pvalue", "KS p-value of scores", registry=reg).set(
        result.prediction_pvalue
    )
    Gauge("wikipulse_drift_check_last_run_unixtime", "Last drift check", registry=reg).set(
        time.time()
    )
    push_to_gateway(gateway, job="drift_check", registry=reg)


def save_report_html(snapshot: Any, fs: Any, bucket: str, when: datetime) -> str:
    """Save the Evidently HTML report to S3 and return its path."""
    from wikipulse.storage import s3

    path = s3.drift_report_path(bucket, when)
    s3.write_bytes(fs, path, snapshot.get_html_str(as_iframe=False).encode("utf-8"))
    return path


def predictions_to_features(frame: pd.DataFrame) -> pd.DataFrame:
    """Expand the ``features`` JSON column of ``predictions`` rows into feature columns."""
    if frame.empty:
        return pd.DataFrame(columns=FEATURE_COLUMNS)
    expanded = pd.DataFrame(list(frame["features"]))
    for column in FEATURE_COLUMNS:
        if column not in expanded.columns:
            expanded[column] = np.nan
    return expanded[FEATURE_COLUMNS].astype(float)


def load_reference_features(client: Any, model_name: str) -> pd.DataFrame:
    """Download ``reference_features.parquet`` from the champion's training run."""
    import mlflow.artifacts

    from wikipulse.modeling import registry

    mv = client.get_model_version_by_alias(model_name, registry.CHAMPION)
    path = mlflow.artifacts.download_artifacts(
        run_id=mv.run_id, artifact_path="reference_features.parquet"
    )
    return pd.read_parquet(path)


def run_drift_check(
    settings: Any,
    conn: Any,
    fs: Any,
    reference: pd.DataFrame,
    hours: float = 6.0,
    now: datetime | None = None,
    push: bool = True,
    save_html: bool = True,
) -> DriftResult:
    """Drift of the last ``hours`` of predictions against the champion's reference sample."""
    from wikipulse.storage import postgres

    current_time = now or utcnow()
    window = timedelta(hours=hours)
    recent = postgres.fetch_predictions(conn, current_time - window, current_time)
    if len(recent) < MIN_ROWS:
        raise ValueError(f"only {len(recent)} predictions in the last {hours} h")
    week_ago = current_time - timedelta(days=7)
    weekly = postgres.fetch_predictions(conn, week_ago - window, week_ago)
    if len(weekly) >= MIN_WEEKLY_SCORES:
        reference_scores, source = weekly["score"], "same_hours_last_week"
    else:
        reference_scores, source = (
            reference.get("score", pd.Series(dtype=float)),
            "training_reference",
        )
    result, snapshot = compute_drift(
        reference, predictions_to_features(recent), reference_scores, recent["score"]
    )
    result.reference_scores_source = source
    if save_html:
        result.report_path = save_report_html(snapshot, fs, settings.s3_bucket, current_time)
    if push:
        push_drift_metrics(settings.pushgateway_url, result)
    log.info("drift check", extra=result.to_dict())
    return result
