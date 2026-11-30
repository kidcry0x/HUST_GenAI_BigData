"""Flow ``retrain``: ``build-dataset(source=archive, days=14)`` -> ``train(auto_promote=True)``.

Scheduled daily at 02:00 UTC and triggered by retrain-trigger (Alertmanager webhook).
"""

from __future__ import annotations

from typing import Any

from prefect import flow

from pipelines.flows.build_dataset import build_dataset_flow
from pipelines.flows.train import train_flow


@flow(name="retrain", log_prints=True)
def retrain_flow(
    days: float = 14.0, auto_promote: bool = True, min_delta: float = 0.0
) -> dict[str, Any]:
    """Rebuild the dataset from the archive and retrain (subflows)."""
    dataset_id = build_dataset_flow(source="archive", days=days)
    return train_flow(dataset_id=dataset_id, auto_promote=auto_promote, min_delta=min_delta)


if __name__ == "__main__":
    retrain_flow()
