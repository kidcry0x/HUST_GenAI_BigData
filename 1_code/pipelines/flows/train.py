"""Flow ``train``: LogReg + LightGBM, MLflow logging, register ``challenger``, gate, promote."""

from __future__ import annotations

from typing import Any

from prefect import flow, get_run_logger, task
from prefect.cache_policies import NO_CACHE

from wikipulse.config import get_settings
from wikipulse.storage import s3
from wikipulse.training.dataset import DatasetBundle, load_dataset
from wikipulse.training.train import TrainConfig, run_training


@task(name="load-dataset", retries=2, retry_delay_seconds=30, cache_policy=NO_CACHE)
def load_task(dataset_id: str | None) -> DatasetBundle:
    """Load a dataset (latest when ``dataset_id`` is empty)."""
    settings = get_settings()
    return load_dataset(s3.filesystem_from_settings(settings), settings.s3_bucket, dataset_id)


@task(name="train-and-gate", cache_policy=NO_CACHE)
def train_task(
    bundle: DatasetBundle, auto_promote: bool, min_delta: float, seed: int
) -> dict[str, Any]:
    """Train, log, register and gate."""
    result = run_training(
        bundle,
        get_settings(),
        TrainConfig(seed=seed, min_delta=min_delta),
        auto_promote=auto_promote,
    )
    return result.summary()


@flow(name="train", log_prints=True)
def train_flow(
    dataset_id: str | None = None,
    auto_promote: bool = True,
    min_delta: float = 0.0,
    seed: int = 42,
) -> dict[str, Any]:
    """Train on a saved dataset and (if the gate passes and ``auto_promote``) promote."""
    logger = get_run_logger()
    bundle = load_task(dataset_id)
    summary = train_task(bundle, auto_promote, min_delta, seed)
    logger.info("training summary: %s", summary)
    return summary


if __name__ == "__main__":
    train_flow()
