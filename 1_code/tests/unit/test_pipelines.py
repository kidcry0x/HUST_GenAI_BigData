"""Prefect wiring: deployment names / schedules and task glue (no Prefect server needed)."""

from __future__ import annotations

import inspect
from typing import Any

import pytest
from pipelines import deploy_k8s, serve
from pipelines.flows import build_dataset, drift_check, retrain, train


def _by_name(deps: list[Any]) -> dict[str, Any]:
    return {f"{d.flow_name}/{d.name}": d for d in deps}


def test_deployment_names_match_the_spec() -> None:
    deps = _by_name(serve.deployments())
    assert set(deps) == {
        "build-dataset/manual",
        "train/manual",
        "retrain/auto",
        "drift-check/hourly",
        "pulse-digest/hourly",
    }
    assert [s.schedule.cron for s in deps["retrain/auto"].schedules] == ["0 2 * * *"]
    assert [s.schedule.cron for s in deps["drift-check/hourly"].schedules] == ["0 * * * *"]
    assert [s.schedule.cron for s in deps["pulse-digest/hourly"].schedules] == ["10 * * * *"]
    assert not deps["train/manual"].schedules and not deps["build-dataset/manual"].schedules


def test_flow_parameters_defaults() -> None:
    def defaults(flow: Any) -> dict[str, Any]:
        return {k: v.default for k, v in inspect.signature(flow.fn).parameters.items()}

    assert defaults(retrain.retrain_flow) == {"days": 14.0, "auto_promote": True, "min_delta": 0.0}
    assert defaults(build_dataset.build_dataset_flow)["source"] == "rc_api"
    assert defaults(drift_check.drift_check_flow) == {"hours": 6.0}
    assert defaults(train.train_flow)["dataset_id"] is None


def test_k8s_deploy_uses_module_entrypoints(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("WIKIPULSE_IMAGE", "ghcr.io/kidcry0x/wikipulse:abc123")
    monkeypatch.setenv("WIKIPULSE_S3_BUCKET", "wikipulse")
    monkeypatch.delenv("WIKIPULSE_REDIS_URL", raising=False)
    captured: dict[str, Any] = {}

    def fake_deploy(*deps: Any, **kwargs: Any) -> None:
        captured["deps"], captured["kwargs"] = deps, kwargs

    monkeypatch.setattr(deploy_k8s, "deploy", fake_deploy)
    deploy_k8s.main()
    kwargs = captured["kwargs"]
    assert kwargs["work_pool_name"] == "k8s-pool"
    assert kwargs["image"] == "ghcr.io/kidcry0x/wikipulse:abc123"
    assert kwargs["build"] is False and kwargs["push"] is False
    entrypoints = {d.entrypoint for d in captured["deps"]}
    assert "pipelines.flows.retrain.retrain_flow" in entrypoints
    env = captured["deps"][0].job_variables["env"]
    assert env["WIKIPULSE_S3_BUCKET"] == "wikipulse" and env["PYTHONPATH"] == "/app"
    assert "WIKIPULSE_REDIS_URL" not in env


def test_train_task_glue(monkeypatch: pytest.MonkeyPatch) -> None:
    calls: dict[str, Any] = {}

    class Result:
        def summary(self) -> dict[str, Any]:
            return {"promoted": True}

    def fake_run_training(bundle: Any, settings: Any, config: Any, auto_promote: bool) -> Result:
        calls.update(
            bundle=bundle, seed=config.seed, min_delta=config.min_delta, auto_promote=auto_promote
        )
        return Result()

    monkeypatch.setattr(train, "run_training", fake_run_training)
    assert train.train_task.fn("bundle", True, 0.01, 7) == {"promoted": True}
    assert calls == {"bundle": "bundle", "seed": 7, "min_delta": 0.01, "auto_promote": True}


def test_build_dataset_task_glue(monkeypatch: pytest.MonkeyPatch) -> None:
    seen: dict[str, Any] = {}

    def fake_build(wikis: list[str], **kwargs: Any) -> str:
        seen.update(wikis=wikis, **kwargs)
        return "bundle"

    monkeypatch.setattr(build_dataset, "build_from_rc_api", fake_build)
    assert build_dataset.rc_api_task.fn(["viwiki"], 3.0, 100) == "bundle"
    assert seen["wikis"] == ["viwiki"] and seen["days"] == 3.0 and seen["max_rows_per_wiki"] == 100
    assert "MLOps course project" in seen["user_agent"]


def test_drift_task_closes_connection(monkeypatch: pytest.MonkeyPatch) -> None:
    class Conn:
        closed = False

        def close(self) -> None:
            self.closed = True

    conn = Conn()

    class Result:
        def to_dict(self) -> dict[str, Any]:
            return {"drift_share": 0.1}

    monkeypatch.setattr(drift_check.postgres, "connect", lambda dsn: conn)
    monkeypatch.setattr(drift_check.s3, "filesystem_from_settings", lambda settings: object())
    monkeypatch.setattr(drift_check, "run_drift_check", lambda *a, **k: Result())
    assert drift_check.drift_task.fn("reference", 6.0) == {"drift_share": 0.1}
    assert conn.closed
