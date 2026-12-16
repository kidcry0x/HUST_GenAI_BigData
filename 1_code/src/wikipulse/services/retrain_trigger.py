"""retrain-trigger: Alertmanager webhook (v4) -> Prefect flow run of ``retrain/auto``.

Run with ``uvicorn wikipulse.services.retrain_trigger:app --port 8090``.
Only firing alerts labelled ``action=retrain`` trigger a run; a 6 h cooldown and an
idempotency key per alert group prevent retrain storms. Alertmanager repeats a firing
alert every few hours; for the same firing episode Prefect returns the run it already
made, which is counted as ``duplicate`` and does not start a new cooldown.
"""

from __future__ import annotations

import hashlib
import threading
import time
from collections.abc import Callable
from datetime import datetime
from typing import Any

import httpx
from fastapi import FastAPI, Request, Response
from prometheus_client import CONTENT_TYPE_LATEST, Counter, generate_latest
from pydantic import BaseModel, Field

from wikipulse.config import Settings, get_settings
from wikipulse.logging import get_logger, setup_logging

SERVICE = "retrain-trigger"
DEPLOYMENT_FLOW = "retrain"
DEPLOYMENT_NAME = "auto"
COOLDOWN_SECONDS = 6 * 3600
# A run Prefect returns that was created longer ago than this already existed.
DUPLICATE_AFTER_SECONDS = 300

log = get_logger(__name__)

TRIGGERS = Counter(
    "wikipulse_retrain_triggers_total", "Retrain webhook decisions", ["alertname", "result"]
)


class Alert(BaseModel):
    """One alert in an Alertmanager webhook payload."""

    status: str = "firing"
    labels: dict[str, str] = Field(default_factory=dict)
    annotations: dict[str, str] = Field(default_factory=dict)
    startsAt: str = ""  # noqa: N815 - Alertmanager field name
    endsAt: str = ""  # noqa: N815
    fingerprint: str = ""


class AlertmanagerPayload(BaseModel):
    """Alertmanager webhook payload, version 4."""

    version: str = "4"
    groupKey: str = ""  # noqa: N815
    status: str = "firing"
    receiver: str = ""
    groupLabels: dict[str, str] = Field(default_factory=dict)  # noqa: N815
    commonLabels: dict[str, str] = Field(default_factory=dict)  # noqa: N815
    alerts: list[Alert] = Field(default_factory=list)


def retrain_alerts(payload: AlertmanagerPayload) -> list[Alert]:
    """Firing alerts that request a retrain (``action=retrain``)."""
    return [
        a for a in payload.alerts if a.status == "firing" and a.labels.get("action") == "retrain"
    ]


def idempotency_key(payload: AlertmanagerPayload, alerts: list[Alert]) -> str:
    """Stable key per alert group and firing episode (earliest ``startsAt``)."""
    starts = min((a.startsAt for a in alerts), default="")
    digest = hashlib.sha256(f"{payload.groupKey}|{starts}".encode()).hexdigest()[:32]
    return f"retrain-{digest}"


def run_age_seconds(run: dict[str, Any], now: float) -> float | None:
    """Seconds since Prefect created ``run`` (``None`` when ``created`` is missing)."""
    created = run.get("created")
    if not created:
        return None
    try:
        return now - datetime.fromisoformat(str(created).replace("Z", "+00:00")).timestamp()
    except ValueError:
        return None


class PrefectClient:
    """Minimal Prefect REST client (no Prefect import needed in the webhook image path)."""

    def __init__(self, api_url: str, client: httpx.Client | None = None) -> None:
        self.api_url = api_url.rstrip("/")
        self.client = client or httpx.Client(timeout=10.0)

    def deployment_id(self, flow_name: str, deployment_name: str) -> str:
        """Look up a deployment id by ``flow/deployment`` name."""
        response = self.client.get(f"{self.api_url}/deployments/name/{flow_name}/{deployment_name}")
        response.raise_for_status()
        return str(response.json()["id"])

    def create_flow_run(
        self, deployment_id: str, idempotency: str, tags: list[str], parameters: dict[str, Any]
    ) -> dict[str, Any]:
        """Create a flow run from a deployment (existing run returned for a repeated key)."""
        response = self.client.post(
            f"{self.api_url}/deployments/{deployment_id}/create_flow_run",
            json={"parameters": parameters, "idempotency_key": idempotency, "tags": tags},
        )
        response.raise_for_status()
        result: dict[str, Any] = response.json()
        return result


class RetrainTrigger:
    """Applies filtering and cooldown, then calls Prefect."""

    def __init__(
        self,
        prefect: PrefectClient,
        cooldown_seconds: float = COOLDOWN_SECONDS,
        clock: Callable[[], float] = time.time,
    ) -> None:
        self.prefect = prefect
        self.cooldown = cooldown_seconds
        self.clock = clock
        self.last_trigger: float | None = None
        self._lock = threading.Lock()

    def handle(self, payload: AlertmanagerPayload) -> dict[str, Any]:
        """Decide and (maybe) start a retrain; returns a JSON-able result."""
        alerts = retrain_alerts(payload)
        names = sorted({a.labels.get("alertname", "unknown") for a in alerts})
        alertname = ",".join(names) or payload.groupLabels.get("alertname", "unknown")
        if not alerts:
            TRIGGERS.labels(alertname, "ignored").inc()
            return {"result": "ignored", "reason": "no firing alerts with action=retrain"}
        with self._lock:
            now = self.clock()
            if self.last_trigger is not None and now - self.last_trigger < self.cooldown:
                TRIGGERS.labels(alertname, "cooldown").inc()
                remaining = int(self.cooldown - (now - self.last_trigger))
                return {"result": "cooldown", "retry_after_seconds": remaining}
            key = idempotency_key(payload, alerts)
            try:
                deployment = self.prefect.deployment_id(DEPLOYMENT_FLOW, DEPLOYMENT_NAME)
                run = self.prefect.create_flow_run(
                    deployment, key, tags=["auto-retrain", *names], parameters={}
                )
            except httpx.HTTPError as exc:
                TRIGGERS.labels(alertname, "error").inc()
                log.error("prefect call failed", extra={"error": str(exc)})
                return {"result": "error", "error": str(exc)}
            age = run_age_seconds(run, now)
            if age is not None and age > DUPLICATE_AFTER_SECONDS:
                TRIGGERS.labels(alertname, "duplicate").inc()
                log.info(
                    "retrain already started for this alert episode",
                    extra={"flow_run_id": run.get("id"), "alerts": names, "age_s": int(age)},
                )
                return {"result": "duplicate", "flow_run_id": run.get("id"), "idempotency_key": key}
            self.last_trigger = now
        TRIGGERS.labels(alertname, "triggered").inc()
        log.info("retrain triggered", extra={"flow_run_id": run.get("id"), "alerts": names})
        return {"result": "triggered", "flow_run_id": run.get("id"), "idempotency_key": key}


def create_app(settings: Settings | None = None, trigger: RetrainTrigger | None = None) -> FastAPI:
    """Build the webhook application (``trigger`` is a test hook)."""
    cfg = settings or get_settings()
    app = FastAPI(title="WikiPulse retrain-trigger", version="0.1.0")
    app.state.trigger = trigger or RetrainTrigger(PrefectClient(cfg.prefect_api_url))

    @app.post("/alerts")
    def alerts(
        payload: AlertmanagerPayload, request: Request, response: Response
    ) -> dict[str, Any]:
        result: dict[str, Any] = request.app.state.trigger.handle(payload)
        if result["result"] == "error":
            response.status_code = 502
        return result

    @app.get("/health")
    def health() -> dict[str, str]:
        return {"status": "ok"}

    @app.get("/metrics")
    def metrics() -> Response:
        return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)

    return app


def main() -> None:
    """Run with uvicorn on port 8090."""
    import uvicorn

    uvicorn.run("wikipulse.services.retrain_trigger:app", host="0.0.0.0", port=8090)


setup_logging(get_settings().service(SERVICE), get_settings().log_level)
app = create_app()

if __name__ == "__main__":
    main()
