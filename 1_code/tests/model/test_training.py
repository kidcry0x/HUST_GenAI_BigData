"""Model tests on a small synthetic dataset with a learnable revert signal."""

from __future__ import annotations

import numpy as np
import pandas as pd
import pytest

from fakes import synthetic_stream
from wikipulse.features import FEATURE_COLUMNS
from wikipulse.training import behavioral
from wikipulse.training.dataset import DatasetBundle, build_dataset
from wikipulse.training.gate import decide
from wikipulse.training.train import (
    ModelReport,
    TrainConfig,
    feature_importance,
    lgbm_params,
    train_models,
)


@pytest.fixture(scope="module")
def bundle() -> DatasetBundle:
    edits, labels = synthetic_stream(n=4000, seed=7, hours=96)
    return build_dataset(edits, labels, source="synthetic", warmup_hours=1.0)


@pytest.fixture(scope="module")
def reports(bundle: DatasetBundle) -> tuple[ModelReport, ModelReport]:
    return train_models(bundle, TrainConfig(seed=42))


def test_metrics_are_complete_and_sane(reports: tuple[ModelReport, ModelReport]) -> None:
    for report in reports:
        m = report.metrics
        for key in (
            "pr_auc",
            "roc_auc",
            "precision_at_100",
            "precision_at_1pct",
            "recall_at_fpr_1pct",
            "brier",
            "latency_p95_ms_per_row",
            "model_size_kb",
            "pr_auc__wiki_enwiki",
            "pr_auc__wiki_viwiki",
            "pr_auc__user_kind_registered",
        ):
            assert key in m, key
        assert 0.0 <= m["pr_auc"] <= 1.0
        assert 0.0 < report.threshold < 1.0


def test_models_beat_the_base_rate(
    bundle: DatasetBundle, reports: tuple[ModelReport, ModelReport]
) -> None:
    base_rate = bundle.valid["y"].mean()
    baseline, challenger = reports
    assert baseline.metrics["pr_auc"] > 1.5 * base_rate
    assert challenger.metrics["pr_auc"] > 1.5 * base_rate
    assert challenger.metrics["roc_auc"] > 0.7


def test_lightgbm_not_worse_than_logreg_baseline(reports: tuple[ModelReport, ModelReport]) -> None:
    baseline, challenger = reports
    assert challenger.metrics["pr_auc"] >= baseline.metrics["pr_auc"] - 0.03


def test_challenger_passes_behavioral_tests(reports: tuple[ModelReport, ModelReport]) -> None:
    _, challenger = reports
    results = {t["name"]: t for t in challenger.behavioral["tests"]}
    assert set(results) == {
        "mft_unregistered_page_blanking",
        "dir_more_removed_bytes_not_lower",
        "dir_unregistered_ge_registered",
        "range_and_determinism",
    }
    assert challenger.behavioral["all_passed"], results


def test_latency_budget(reports: tuple[ModelReport, ModelReport]) -> None:
    for report in reports:
        assert report.metrics["latency_p95_ms_per_row"] < 5.0


def test_training_is_reproducible(
    bundle: DatasetBundle, reports: tuple[ModelReport, ModelReport]
) -> None:
    _, again = train_models(bundle, TrainConfig(seed=42))
    assert again.metrics["pr_auc"] == pytest.approx(reports[1].metrics["pr_auc"], abs=1e-12)
    scores_a = reports[1].model.predict_proba(bundle.valid[FEATURE_COLUMNS])[:, 1]
    scores_b = again.model.predict_proba(bundle.valid[FEATURE_COLUMNS])[:, 1]
    np.testing.assert_allclose(scores_a, scores_b)


def test_gate_on_real_reports(reports: tuple[ModelReport, ModelReport]) -> None:
    baseline, challenger = reports
    decision = decide(
        challenger.metrics["pr_auc"],
        challenger.metrics["latency_p95_ms_per_row"],
        challenger.behavioral["all_passed"],
        baseline.metrics["pr_auc"],
        champion_pr_auc=challenger.metrics["pr_auc"],
    )
    assert decision.passed  # equal to champion with min_delta=0 passes


def test_lightgbm_scores_are_calibrated(
    bundle: DatasetBundle, reports: tuple[ModelReport, ModelReport]
) -> None:
    """No class re-weighting: scores stay probabilities (regression: scale_pos_weight)."""
    assert "scale_pos_weight" not in lgbm_params(bundle.train["y"], {}, seed=1)
    _, challenger = reports
    rate = float(bundle.valid["y"].mean())
    assert challenger.metrics["brier"] < rate * (1 - rate)


def test_feature_importance_tables(reports: tuple[ModelReport, ModelReport]) -> None:
    logreg_fi = feature_importance(reports[0].model)
    lgbm_fi = feature_importance(reports[1].model)
    assert set(logreg_fi["feature"]) == set(FEATURE_COLUMNS) == set(lgbm_fi["feature"])
    assert "gain" in lgbm_fi.columns and "abs_coef" in logreg_fi.columns


def test_training_requires_both_classes(bundle: DatasetBundle) -> None:
    single = DatasetBundle(train=bundle.train.assign(y=0), valid=bundle.valid, dataset_id="x")
    with pytest.raises(ValueError):
        train_models(single, TrainConfig())


# --------------------------------------------------------------------------- behavioral harness


def _rule_score(frame: pd.DataFrame) -> np.ndarray:
    removal = (-frame["bytes_delta"]).clip(lower=0) / 50_000
    return np.clip(
        0.1
        + 0.5 * (frame["is_anonymous"] + frame["is_temp_account"])
        + removal
        + 0.2 * frame["comment_is_empty"],
        0,
        1,
    ).to_numpy()


def _inverted_score(frame: pd.DataFrame) -> np.ndarray:
    return 1.0 - _rule_score(frame)


def test_behavioral_harness_detects_bad_models(bundle: DatasetBundle) -> None:
    good = behavioral.run_behavioral_tests(_rule_score, bundle.valid, threshold=0.5)
    assert good["all_passed"], good
    bad = behavioral.run_behavioral_tests(_inverted_score, bundle.valid, threshold=0.5)
    failed = {t["name"] for t in bad["tests"] if not t["passed"]}
    assert {
        "mft_unregistered_page_blanking",
        "dir_more_removed_bytes_not_lower",
        "dir_unregistered_ge_registered",
    } <= failed


def test_determinism_check_catches_random_scores(bundle: DatasetBundle) -> None:
    rng = np.random.default_rng(0)
    result = behavioral.range_and_determinism(lambda f: rng.uniform(size=len(f)), bundle.valid)
    assert not result.passed


def test_unregistered_probe_is_a_fresh_temporary_account(bundle: DatasetBundle) -> None:
    """Behavioral probes must be realistic edits (regression: borrowed editor history)."""
    busy = bundle.valid.head(5).copy()
    busy["user_edits_24h"] = 950.0
    probe = behavioral._as_unregistered(busy[FEATURE_COLUMNS].astype(float))
    assert (probe["is_temp_account"] == 1).all() and (probe["is_anonymous"] == 0).all()
    assert (probe["user_edits_1h"] == 0).all() and (probe["user_edits_24h"] == 0).all()
    assert (probe["secs_since_user_last_edit"] == behavioral.MAX_GAP_SECONDS).all()
