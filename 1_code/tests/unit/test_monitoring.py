from __future__ import annotations

import math
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import numpy as np
import pandas as pd
import pyarrow.fs as pafs
import pytest

from wikipulse.features import FEATURE_COLUMNS
from wikipulse.monitoring import drift
from wikipulse.monitoring.online import compute_online_metrics, metrics_for, reference_pr_auc
from wikipulse.storage import s3


def matured_frame() -> pd.DataFrame:
    return pd.DataFrame(
        {
            "wiki": ["enwiki"] * 4 + ["viwiki"] * 2,
            "score": [0.9, 0.7, 0.4, 0.1, 0.8, 0.2],
            "predicted_label": [True, True, False, False, True, False],
            "y": [True, False, True, False, False, False],
            "benchmark_probability": [0.6, 0.5, None, 0.1, 0.3, 0.2],
        }
    )


def test_online_metrics_per_wiki_and_all() -> None:
    results = {
        m.wiki: m
        for m in compute_online_metrics(
            matured_frame(), champion_pr_auc=0.5, wikis=["enwiki", "viwiki"]
        )
    }
    en = results["enwiki"]
    assert en.window_size == 4 and en.positives == 2
    assert en.revert_rate == 0.5 and en.predicted_positive_rate == 0.5
    assert en.pr_auc == pytest.approx(0.8333, abs=1e-3)
    assert en.pr_auc_ratio == pytest.approx(en.pr_auc / 0.5)
    assert en.benchmark_window_size == 3
    assert en.precision_at_k[10] == 0.5
    assert math.isnan(results["viwiki"].pr_auc)  # single class -> NaN, not a false alert
    assert results["all"].window_size == 6


def test_online_metrics_without_champion() -> None:
    m = metrics_for(matured_frame(), "enwiki", None)
    assert math.isnan(m.pr_auc_ratio)


OFFLINE = {("3", "enwiki"): 0.4, ("4", "enwiki"): 0.5, ("4", "viwiki"): 0.2}


def versioned_frame() -> pd.DataFrame:
    frame = matured_frame()
    frame["model_version"] = ["3", "3", "3", "4", "4", "4"]
    return frame


def test_ratio_divides_by_the_versions_that_scored_the_window() -> None:
    # The window was scored mostly by v3 while v4 is champion (0.9): the ratio must
    # compare each row with its own version's offline PR-AUC on its wiki.
    results = {
        m.wiki: m
        for m in compute_online_metrics(
            versioned_frame(),
            champion_pr_auc=0.9,
            wikis=["enwiki", "viwiki"],
            offline=lambda v, w: OFFLINE.get((v, w)),
        )
    }
    en = results["enwiki"]
    assert en.reference_pr_auc == pytest.approx((3 * 0.4 + 0.5) / 4)
    assert en.pr_auc_ratio == pytest.approx(en.pr_auc / en.reference_pr_auc)
    assert results["all"].reference_pr_auc == pytest.approx((3 * 0.4 + 0.5 + 2 * 0.2) / 6)


def test_reference_falls_back_to_champion() -> None:
    frame = versioned_frame()
    # v4 on viwiki unknown -> champion value for those rows
    partial = reference_pr_auc(frame, lambda v, w: 0.4 if v == "3" else None, 0.9)
    assert partial == pytest.approx((3 * 0.4 + 3 * 0.9) / 6)
    assert reference_pr_auc(frame, None, 0.9) == 0.9
    assert reference_pr_auc(matured_frame(), lambda v, w: 0.4, 0.9) == 0.9  # no version column
    assert reference_pr_auc(frame, lambda v, w: None, None) is None


def _features(rng: np.random.Generator, n: int, shift: float) -> pd.DataFrame:
    data = {col: rng.normal(shift, 1.0, n) for col in FEATURE_COLUMNS}
    data["is_anonymous"] = (rng.random(n) < 0.2 + 0.4 * (shift > 0)).astype(float)
    return pd.DataFrame(data)


def test_drift_detects_shift_and_parses_snapshot() -> None:
    rng = np.random.default_rng(0)
    reference = _features(rng, 800, 0.0)
    same, _ = drift.compute_drift(
        reference, _features(rng, 400, 0.0), rng.uniform(size=500), rng.uniform(size=300)
    )
    shifted, snapshot = drift.compute_drift(
        reference, _features(rng, 400, 1.5), rng.uniform(size=500), rng.beta(5, 1, size=300)
    )
    assert same.drift_share < 0.3 and not same.drift_detected
    assert shifted.drift_share > 0.9 and shifted.drift_detected
    assert set(shifted.feature_scores) == set(FEATURE_COLUMNS)
    assert shifted.prediction_pvalue < 0.01 < same.prediction_pvalue
    assert shifted.drifted_columns >= 20
    assert "<html" in snapshot.get_html_str(as_iframe=False).lower()
    assert shifted.to_dict()["drift_detected"] is True


def test_parse_snapshot_handles_unknown_metrics() -> None:
    share, count, scores, methods = drift.parse_snapshot(
        {"metrics": [{"config": {"type": "x"}, "value": 1}]}
    )
    assert math.isnan(share) and count == 0 and scores == {} and methods == {}


def test_ks_pvalue_edge_cases() -> None:
    assert math.isnan(drift.ks_pvalue([], [0.1]))
    assert drift.ks_pvalue([0.1, 0.2, 0.3], [0.1, 0.2, 0.3]) == pytest.approx(1.0)


def test_predictions_to_features() -> None:
    frame = pd.DataFrame({"features": [dict.fromkeys(FEATURE_COLUMNS, 1.0), {"bytes_delta": 2.0}]})
    out = drift.predictions_to_features(frame)
    assert list(out.columns) == FEATURE_COLUMNS and out.loc[1, "bytes_delta"] == 2.0
    assert math.isnan(out.loc[1, "len_new"])
    assert drift.predictions_to_features(pd.DataFrame()).empty


def test_push_and_save(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    pushed: dict[str, Any] = {}

    def fake_push(gateway: str, job: str, registry: Any) -> None:
        pushed.update(gateway=gateway, job=job, names={m.name for m in registry.collect()})

    monkeypatch.setattr("prometheus_client.push_to_gateway", fake_push)
    result = drift.DriftResult(0.4, True, 9, 0.01, 100, 50, {"bytes_delta": 0.2})
    drift.push_drift_metrics("http://pushgateway:9091", result)
    assert pushed["job"] == "drift_check"
    assert {
        "wikipulse_drift_share",
        "wikipulse_drift_detected",
        "wikipulse_feature_drift_score",
        "wikipulse_prediction_drift_pvalue",
    } <= pushed["names"]

    class Snap:
        def get_html_str(self, as_iframe: bool) -> str:
            return "<html>report</html>"

    fs = pafs.SubTreeFileSystem(str(tmp_path), pafs.LocalFileSystem())
    when = datetime(2026, 12, 13, 7, 5, 9, tzinfo=UTC)
    path = drift.save_report_html(Snap(), fs, "bucket", when)
    assert path == "bucket/reports/drift/2026-12-13/070509.html"
    assert s3.read_bytes(fs, path) == b"<html>report</html>"


def test_run_drift_check_uses_weekly_reference(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, settings: Any
) -> None:
    rng = np.random.default_rng(1)
    reference = _features(rng, 300, 0.0).assign(score=rng.uniform(size=300))
    recent = pd.DataFrame(
        {"features": _features(rng, 120, 0.0).to_dict("records"), "score": rng.uniform(size=120)}
    )
    weekly = pd.DataFrame({"features": [{}] * 60, "score": rng.uniform(size=60)})
    calls: list[Any] = []

    def fake_fetch(conn: Any, start: datetime, end: datetime) -> pd.DataFrame:
        calls.append((start, end))
        return recent if len(calls) == 1 else weekly

    monkeypatch.setattr("wikipulse.storage.postgres.fetch_predictions", fake_fetch)
    fs = pafs.SubTreeFileSystem(str(tmp_path), pafs.LocalFileSystem())
    now = datetime(2026, 12, 13, 12, tzinfo=UTC)
    result = drift.run_drift_check(settings, None, fs, reference, hours=6, now=now, push=False)
    assert result.reference_scores_source == "same_hours_last_week"
    assert result.report_path is not None and s3.exists(fs, result.report_path)
    assert (calls[1][1] - calls[1][0]).total_seconds() == 6 * 3600


def test_run_drift_check_requires_data(monkeypatch: pytest.MonkeyPatch, settings: Any) -> None:
    monkeypatch.setattr(
        "wikipulse.storage.postgres.fetch_predictions", lambda *a: pd.DataFrame({"score": []})
    )
    with pytest.raises(ValueError):
        drift.run_drift_check(settings, None, None, pd.DataFrame(), push=False, save_html=False)
