"""Serve all flows from one process (Docker Compose phase): ``python -m pipelines.serve``.

Deployments: ``build-dataset/manual``, ``train/manual``, ``retrain/auto`` (daily 02:00 UTC +
webhook), ``drift-check/hourly`` and ``pulse-digest/hourly`` (optional LLM, at :10).
"""

from __future__ import annotations

from typing import Any

from prefect import serve

from pipelines.flows.build_dataset import build_dataset_flow
from pipelines.flows.digest import pulse_digest_flow
from pipelines.flows.drift_check import drift_check_flow
from pipelines.flows.retrain import retrain_flow
from pipelines.flows.train import train_flow

RETRAIN_CRON = "0 2 * * *"
DRIFT_CRON = "0 * * * *"
# 10 minutes past the hour: the archiver has flushed the previous hour (it flushes every 60 s).
DIGEST_CRON = "10 * * * *"


def deployments(**kwargs: Any) -> list[Any]:
    """Runner deployments for all flows (``kwargs`` are passed to every ``to_deployment``)."""
    return [
        build_dataset_flow.to_deployment(name="manual", tags=["dataset"], **kwargs),
        train_flow.to_deployment(name="manual", tags=["training"], **kwargs),
        retrain_flow.to_deployment(
            name="auto", cron=RETRAIN_CRON, tags=["training", "auto"], **kwargs
        ),
        drift_check_flow.to_deployment(
            name="hourly", cron=DRIFT_CRON, tags=["monitoring"], **kwargs
        ),
        pulse_digest_flow.to_deployment(
            name="hourly", cron=DIGEST_CRON, tags=["llm", "digest"], **kwargs
        ),
    ]


def main() -> None:
    """Register the deployments and run them in this process."""
    serve(*deployments())


if __name__ == "__main__":
    main()
