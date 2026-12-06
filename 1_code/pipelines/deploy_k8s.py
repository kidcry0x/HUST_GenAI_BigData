"""Register the flows on the Kubernetes work pool ``k8s-pool`` (Kubernetes phase).

Usage (e.g. from CI after the image was pushed)::

    PREFECT_API_URL=http://prefect:4200/api WIKIPULSE_IMAGE=ghcr.io/kidcry0x/wikipulse:<sha> \
        python -m pipelines.deploy_k8s

Each flow run becomes a Kubernetes Job started by a Prefect worker of ``k8s-pool``; the
image already contains the code, so the entrypoint is a module path and nothing is built here.
Secrets (S3 / database credentials) are expected in the work pool's base job template.
"""

from __future__ import annotations

import os
from typing import Any

from prefect import deploy
from prefect.types.entrypoint import EntrypointType

from pipelines.serve import deployments

WORK_POOL = "k8s-pool"
DEFAULT_IMAGE = "ghcr.io/kidcry0x/wikipulse:latest"
# Non-secret settings forwarded to flow-run pods when set in the deploying environment.
FORWARDED_ENV = (
    "WIKIPULSE_KAFKA_BOOTSTRAP",
    "WIKIPULSE_REDIS_URL",
    "WIKIPULSE_S3_ENDPOINT",
    "WIKIPULSE_S3_BUCKET",
    "WIKIPULSE_WIKIS",
    "WIKIPULSE_USER_AGENT",
    "WIKIPULSE_API_REQUESTS_PER_MINUTE",
    "WIKIPULSE_PUSHGATEWAY_URL",
    "WIKIPULSE_OTLP_ENDPOINT",
    "WIKIPULSE_MODEL_NAME",
    "MLFLOW_TRACKING_URI",
    "MLFLOW_S3_ENDPOINT_URL",
    "WIKIPULSE_OLLAMA_URL",
    "WIKIPULSE_LLM_MODEL",
    "WIKIPULSE_LLM_JUDGE_MODEL",
)


def job_variables() -> dict[str, Any]:
    """Kubernetes job variables (environment of flow-run pods)."""
    env = {name: os.environ[name] for name in FORWARDED_ENV if os.environ.get(name)}
    env.setdefault("PYTHONPATH", "/app")
    return {"env": env}


def main() -> None:
    """Create / update the deployments on ``k8s-pool``."""
    image = os.environ.get("WIKIPULSE_IMAGE", DEFAULT_IMAGE)
    deploy(
        *deployments(entrypoint_type=EntrypointType.MODULE_PATH, job_variables=job_variables()),
        work_pool_name=WORK_POOL,
        image=image,
        build=False,
        push=False,
    )


if __name__ == "__main__":
    main()
