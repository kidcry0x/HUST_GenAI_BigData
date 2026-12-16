"""Full training pipeline against a local MLflow store (SQLite + local artifacts, no server)."""

from __future__ import annotations

from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest
from fastapi.testclient import TestClient

from fakes import synthetic_stream
from wikipulse.config import Settings
from wikipulse.features import FEATURE_COLUMNS
from wikipulse.modeling import registry
from wikipulse.monitoring.drift import load_reference_features
from wikipulse.services.model_server import MlflowModelSource, create_app
from wikipulse.training.dataset import build_dataset
from wikipulse.training.train import EXPERIMENT_NAME, TrainConfig, run_training

NAME = "wikipulse-revert-risk"


@pytest.fixture(scope="module")
def mlflow_env(mlflow_tracking_uri: str) -> Iterator[dict[str, Any]]:
    import mlflow

    uri = mlflow_tracking_uri
    artifacts = Path(uri.removeprefix("sqlite:///")).parent / "artifacts"
    mlflow.set_tracking_uri(uri)
    mlflow.create_experiment(EXPERIMENT_NAME, artifact_location=artifacts.as_uri())
    settings = Settings(
        mlflow_tracking_uri=uri,
        model_name=NAME,
        model_alias="champion",
        model_version="",
        model_path="",
        model_poll_seconds=0,
        tracing_enabled=False,
    )
    edits, labels = synthetic_stream(n=2500, seed=21, hours=72)
    bundle = build_dataset(edits, labels, source="synthetic")
    pushed: list[str] = []
    mp = pytest.MonkeyPatch()
    mp.setattr("prometheus_client.push_to_gateway", lambda gw, job, registry: pushed.append(job))
    first = run_training(bundle, settings, TrainConfig(seed=1), auto_promote=True)
    second = run_training(bundle, settings, TrainConfig(seed=2, min_delta=0.5), auto_promote=True)
    mp.undo()
    yield {
        "settings": settings,
        "bundle": bundle,
        "first": first,
        "second": second,
        "pushed": pushed,
        "client": registry.get_client(uri),
    }
    mlflow.set_tracking_uri(None)


def test_first_run_registers_and_promotes(mlflow_env: dict[str, Any]) -> None:
    first = mlflow_env["first"]
    assert first.challenger.version == "1"
    assert first.gate.reference == "baseline" and first.gate.passed and first.promoted
    assert mlflow_env["pushed"] == ["train", "train"]


def test_second_run_is_gated_against_champion(mlflow_env: dict[str, Any]) -> None:
    second, client = mlflow_env["second"], mlflow_env["client"]
    assert second.challenger.version == "2"
    assert (
        second.gate.reference == "champion" and not second.gate.passed
    )  # min_delta=0.5 is unreachable
    assert second.champion_version == "1"
    assert str(client.get_model_version_by_alias(NAME, "challenger").version) == "2"
    assert str(client.get_model_version_by_alias(NAME, "champion").version) == "1"


def test_version_tags_and_artifacts(mlflow_env: dict[str, Any]) -> None:
    client, first = mlflow_env["client"], mlflow_env["first"]
    mv = client.get_model_version(NAME, "1")
    for tag in (
        "threshold",
        "feature_set_version",
        "dataset_hash",
        "git_sha",
        "pr_auc",
        "gate_passed",
    ):
        assert tag in mv.tags, tag
    assert mv.tags["feature_set_version"] == "v1"
    assert mv.tags["dataset_hash"] == mlflow_env["bundle"].dataset_id
    assert registry.offline_pr_auc(client, NAME) == pytest.approx(
        first.challenger.metrics["pr_auc"]
    )
    run = client.get_run(first.challenger.run_id)
    assert run.data.metrics["pr_auc"] == pytest.approx(first.challenger.metrics["pr_auc"])
    assert (
        "pr_auc__wiki_enwiki" in run.data.metrics and "latency_p95_ms_per_row" in run.data.metrics
    )
    by_wiki = registry.offline_pr_auc_by_wiki(client, NAME, "1")
    assert by_wiki[""] == pytest.approx(first.challenger.metrics["pr_auc"])
    assert by_wiki["enwiki"] == pytest.approx(run.data.metrics["pr_auc__wiki_enwiki"])
    artifacts = {a.path for a in client.list_artifacts(first.challenger.run_id)}
    assert {
        "pr_curve.png",
        "feature_importance.csv",
        "behavioral.json",
        "reference_features.parquet",
        "gate.json",
    } <= artifacts
    baseline_run = client.get_run(first.baseline.run_id)
    assert baseline_run.data.tags["model_type"] == "logreg"


def test_registry_loading(mlflow_env: dict[str, Any]) -> None:
    client, bundle = mlflow_env["client"], mlflow_env["bundle"]
    champion = registry.load_alias(client, NAME, "champion")
    assert champion.version == "1" and champion.threshold == pytest.approx(
        mlflow_env["first"].challenger.threshold
    )
    scores = champion.predict_proba(bundle.valid)
    assert len(scores) == len(bundle.valid) and ((scores >= 0) & (scores <= 1)).all()
    pinned = registry.load_version(client, NAME, "2")
    assert pinned.version == "2"
    assert registry.get_version_by_alias(client, NAME, "nope") is None
    assert registry.model_uri(NAME, alias="champion") == f"models:/{NAME}@champion"
    with pytest.raises(ValueError):
        registry.model_uri(NAME)


def test_local_model_path(mlflow_env: dict[str, Any], tmp_path: Path) -> None:
    import mlflow.artifacts

    run_id = mlflow_env["first"].challenger.run_id
    local = mlflow.artifacts.download_artifacts(
        artifact_uri=f"runs:/{run_id}/model", dst_path=str(tmp_path)
    )
    loaded = registry.load_local(local)
    assert loaded.threshold == pytest.approx(mlflow_env["first"].challenger.threshold)
    assert loaded.feature_set_version == "v1"


def test_reference_features_for_drift(mlflow_env: dict[str, Any]) -> None:
    reference = load_reference_features(mlflow_env["client"], NAME)
    assert set(FEATURE_COLUMNS) <= set(reference.columns) and "score" in reference.columns
    assert len(reference) == min(20_000, len(mlflow_env["bundle"].train))


def test_model_server_serves_champion_from_registry(mlflow_env: dict[str, Any]) -> None:
    settings: Settings = mlflow_env["settings"]
    app = create_app(settings, MlflowModelSource(settings), background=False)
    row = mlflow_env["bundle"].valid.iloc[0]
    with TestClient(app) as client:
        assert client.get("/ready").status_code == 200
        body = client.post(
            "/score",
            json={
                "wiki": row["wiki"],
                "rev_id": int(row["rev_id"]),
                "features": {c: float(row[c]) for c in FEATURE_COLUMNS},
            },
        ).json()
        assert body["model_version"] == "1" and body["model_name"] == NAME
        manager = client.app.state.manager
        registry.set_alias(mlflow_env["client"], NAME, "champion", "2")
        assert manager.poll_once() and manager.model.version == "2"
        registry.set_alias(mlflow_env["client"], NAME, "champion", "1")
