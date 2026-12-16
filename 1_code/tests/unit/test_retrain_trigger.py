from __future__ import annotations

import json
from datetime import UTC, datetime
from typing import Any

import httpx
import pytest
from fastapi.testclient import TestClient

from wikipulse.config import Settings
from wikipulse.services.retrain_trigger import (
    AlertmanagerPayload,
    PrefectClient,
    RetrainTrigger,
    create_app,
    idempotency_key,
    retrain_alerts,
    run_age_seconds,
)

DEPLOYMENT_ID = "3fa85f64-5717-4562-b3fc-2c963f66afa6"


def payload(
    status: str = "firing",
    action: str = "retrain",
    alertname: str = "WikiPulseFeatureDrift",
    starts: str = "2026-12-13T10:00:00Z",
) -> dict[str, Any]:
    return {
        "version": "4",
        "groupKey": f'{{}}:{{alertname="{alertname}"}}',
        "status": status,
        "receiver": "retrain",
        "groupLabels": {"alertname": alertname},
        "commonLabels": {"alertname": alertname, "action": action},
        "alerts": [
            {
                "status": status,
                "labels": {"alertname": alertname, "action": action, "severity": "warning"},
                "annotations": {"summary": "drift"},
                "startsAt": starts,
                "endsAt": "0001-01-01T00:00:00Z",
                "fingerprint": "abc",
            },
        ],
    }


class PrefectStub:
    """Prefect API stand-in: like Prefect, a repeated idempotency key returns the same run."""

    def __init__(self, fail: bool = False) -> None:
        self.requests: list[httpx.Request] = []
        self.fail = fail
        self.clock: Clock | None = None
        self.runs: dict[str, dict[str, Any]] = {}

    def __call__(self, request: httpx.Request) -> httpx.Response:
        self.requests.append(request)
        if self.fail:
            return httpx.Response(500)
        if request.method == "GET":
            assert request.url.path == "/api/deployments/name/retrain/auto"
            return httpx.Response(200, json={"id": DEPLOYMENT_ID, "name": "auto"})
        assert request.url.path == f"/api/deployments/{DEPLOYMENT_ID}/create_flow_run"
        key = json.loads(request.content)["idempotency_key"]
        if key in self.runs:
            return httpx.Response(200, json=self.runs[key])
        run: dict[str, Any] = {"id": f"run-{len(self.runs) + 1}", "idempotency_key": key}
        if self.clock is not None:
            run["created"] = datetime.fromtimestamp(self.clock(), UTC).isoformat()
        self.runs[key] = run
        return httpx.Response(201, json=run)


class Clock:
    def __init__(self) -> None:
        self.now = 1_000_000.0

    def __call__(self) -> float:
        return self.now


def make(stub: PrefectStub, clock: Clock) -> RetrainTrigger:
    stub.clock = clock
    client = PrefectClient(
        "http://prefect:4200/api", httpx.Client(transport=httpx.MockTransport(stub))
    )
    return RetrainTrigger(client, clock=clock)


def test_filters_only_firing_retrain_alerts() -> None:
    assert retrain_alerts(AlertmanagerPayload(**payload())) != []
    assert retrain_alerts(AlertmanagerPayload(**payload(status="resolved"))) == []
    assert retrain_alerts(AlertmanagerPayload(**payload(action="notify"))) == []


def test_idempotency_key_is_stable_per_episode() -> None:
    a = AlertmanagerPayload(**payload())
    b = AlertmanagerPayload(**payload())
    c = AlertmanagerPayload(**payload(starts="2026-12-14T10:00:00Z"))
    assert idempotency_key(a, a.alerts) == idempotency_key(b, b.alerts)
    assert idempotency_key(a, a.alerts) != idempotency_key(c, c.alerts)


def test_trigger_then_cooldown() -> None:
    stub, clock = PrefectStub(), Clock()
    trigger = make(stub, clock)
    first = trigger.handle(AlertmanagerPayload(**payload()))
    assert first["result"] == "triggered" and first["flow_run_id"] == "run-1"
    body = json.loads(stub.requests[1].content)
    assert body["idempotency_key"].startswith("retrain-") and "auto-retrain" in body["tags"]
    clock.now += 3600
    assert trigger.handle(AlertmanagerPayload(**payload()))["result"] == "cooldown"
    clock.now += 6 * 3600
    # Alertmanager repeats the same firing episode: Prefect hands back the run it made
    again = trigger.handle(AlertmanagerPayload(**payload()))
    assert again["result"] == "duplicate" and again["flow_run_id"] == "run-1"
    # a duplicate starts no cooldown: a new episode right after it gets a new run
    new = trigger.handle(AlertmanagerPayload(**payload(starts="2026-12-14T10:00:00Z")))
    assert new["result"] == "triggered" and new["flow_run_id"] == "run-2"


def test_run_age() -> None:
    created = {"created": "2026-12-15T17:07:51.950566Z"}
    assert run_age_seconds(created, 1_797_354_571.95) == pytest.approx(100.0, abs=0.01)
    assert run_age_seconds({}, 0.0) is None
    assert run_age_seconds({"created": "not a time"}, 0.0) is None


def test_prefect_error_does_not_start_cooldown() -> None:
    stub, clock = PrefectStub(fail=True), Clock()
    trigger = make(stub, clock)
    assert trigger.handle(AlertmanagerPayload(**payload()))["result"] == "error"
    stub.fail = False
    assert trigger.handle(AlertmanagerPayload(**payload()))["result"] == "triggered"


def test_http_endpoint(settings: Settings) -> None:
    stub, clock = PrefectStub(), Clock()
    app = create_app(settings, make(stub, clock))
    with TestClient(app) as client:
        assert client.post("/alerts", json=payload(action="notify")).json()["result"] == "ignored"
        assert client.post("/alerts", json=payload()).json()["result"] == "triggered"
        assert client.get("/health").json() == {"status": "ok"}
        assert "wikipulse_retrain_triggers_total" in client.get("/metrics").text
    failing = create_app(settings, make(PrefectStub(fail=True), Clock()))
    with TestClient(failing) as client:
        assert client.post("/alerts", json=payload()).status_code == 502
