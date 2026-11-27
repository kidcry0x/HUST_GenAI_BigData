"""Flow ``drift-check``: Evidently drift of the last 6 h of predictions vs the champion reference."""

from __future__ import annotations

from typing import Any

import pandas as pd
from prefect import flow, get_run_logger, task
from prefect.cache_policies import NO_CACHE

from wikipulse.config import get_settings
from wikipulse.modeling import registry
from wikipulse.monitoring.drift import load_reference_features, run_drift_check
from wikipulse.storage import postgres, s3


@task(name="load-reference", retries=2, retry_delay_seconds=30, cache_policy=NO_CACHE)
def reference_task() -> pd.DataFrame:
    """Download the champion's ``reference_features.parquet``."""
    settings = get_settings()
    registry.configure_mlflow(settings)
    return load_reference_features(registry.get_client(), settings.model_name)


@task(name="drift-report", cache_policy=NO_CACHE)
def drift_task(reference: pd.DataFrame, hours: float) -> dict[str, Any]:
    """Run the drift check, save the HTML report and push metrics."""
    settings = get_settings()
    conn = postgres.connect(settings.postgres_dsn)
    try:
        result = run_drift_check(
            settings, conn, s3.filesystem_from_settings(settings), reference, hours
        )
    finally:
        conn.close()
    return result.to_dict()


@flow(name="drift-check", log_prints=True)
def drift_check_flow(hours: float = 6.0) -> dict[str, Any]:
    """Hourly drift check."""
    logger = get_run_logger()
    result = drift_task(reference_task(), hours)
    logger.info(
        "drift share=%s detected=%s report=%s",
        result["drift_share"],
        result["drift_detected"],
        result["report_path"],
    )
    return result


if __name__ == "__main__":
    drift_check_flow()
