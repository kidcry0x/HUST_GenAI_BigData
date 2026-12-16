"""MLflow helpers: configure tracking, load champion / pinned / local models, aliases, tags.

Registered model ``wikipulse-revert-risk``; aliases ``champion`` and ``challenger``;
version tags ``threshold``, ``feature_set_version``, ``dataset_hash``, ``git_sha``, ``pr_auc``.
"""

from __future__ import annotations

import os
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any

import numpy as np
import pandas as pd

from wikipulse.features import FEATURE_COLUMNS, FEATURE_SET_VERSION
from wikipulse.schemas import utcnow

CHAMPION = "champion"
CHALLENGER = "challenger"
DEFAULT_THRESHOLD = 0.5


@dataclass
class LoadedModel:
    """A scoring model plus the metadata the API reports."""

    model: Any
    name: str
    version: str
    threshold: float = DEFAULT_THRESHOLD
    feature_set_version: str = FEATURE_SET_VERSION
    uri: str = ""
    run_id: str | None = None
    tags: dict[str, str] = field(default_factory=dict)
    loaded_at: datetime = field(default_factory=utcnow)

    def predict_proba(self, frame: pd.DataFrame) -> np.ndarray:
        """Return P(reverted) for each row of ``frame`` (columns ``FEATURE_COLUMNS``)."""
        proba = self.model.predict_proba(frame[FEATURE_COLUMNS])
        return np.asarray(proba)[:, 1]

    def metadata(self) -> dict[str, Any]:
        """Metadata for ``GET /model``."""
        return {
            "model_name": self.name,
            "model_version": self.version,
            "threshold": self.threshold,
            "feature_set_version": self.feature_set_version,
            "uri": self.uri,
            "run_id": self.run_id,
            "loaded_at": self.loaded_at.isoformat(),
            "tags": self.tags,
        }


def configure_mlflow(settings: Any) -> None:
    """Point MLflow at the tracking server and the S3 artifact store."""
    import mlflow

    os.environ.setdefault("MLFLOW_S3_ENDPOINT_URL", settings.mlflow_s3_endpoint_url)
    os.environ.setdefault("AWS_ACCESS_KEY_ID", settings.aws_access_key_id)
    os.environ.setdefault("AWS_SECRET_ACCESS_KEY", settings.aws_secret_access_key)
    mlflow.set_tracking_uri(settings.mlflow_tracking_uri)


def get_client(tracking_uri: str | None = None) -> Any:
    """Return an ``MlflowClient``."""
    from mlflow import MlflowClient

    return MlflowClient(tracking_uri=tracking_uri)


def model_uri(name: str, version: str | None = None, alias: str | None = None) -> str:
    """Return ``models:/<name>/<version>`` or ``models:/<name>@<alias>``."""
    if version:
        return f"models:/{name}/{version}"
    if alias:
        return f"models:/{name}@{alias}"
    raise ValueError("version or alias required")


def get_version_by_alias(client: Any, name: str, alias: str) -> Any | None:
    """Return the ``ModelVersion`` behind ``alias`` or ``None`` if it does not exist."""
    from mlflow.exceptions import MlflowException

    try:
        return client.get_model_version_by_alias(name, alias)
    except MlflowException:
        return None


def _threshold(tags: dict[str, str]) -> float:
    try:
        return float(tags.get("threshold", DEFAULT_THRESHOLD))
    except ValueError:
        return DEFAULT_THRESHOLD


def _from_version(model: Any, name: str, mv: Any, uri: str) -> LoadedModel:
    tags = dict(mv.tags or {})
    return LoadedModel(
        model=model,
        name=name,
        version=str(mv.version),
        threshold=_threshold(tags),
        feature_set_version=tags.get("feature_set_version", FEATURE_SET_VERSION),
        uri=uri,
        run_id=getattr(mv, "run_id", None),
        tags=tags,
    )


def load_version(client: Any, name: str, version: str) -> LoadedModel:
    """Load a pinned registered model version."""
    import mlflow.sklearn

    uri = model_uri(name, version=version)
    mv = client.get_model_version(name, version)
    return _from_version(mlflow.sklearn.load_model(uri), name, mv, uri)


def load_alias(client: Any, name: str, alias: str) -> LoadedModel:
    """Load the registered model version behind ``alias``."""
    import mlflow.sklearn

    mv = client.get_model_version_by_alias(name, alias)
    uri = model_uri(name, version=str(mv.version))
    return _from_version(mlflow.sklearn.load_model(uri), name, mv, f"models:/{name}@{alias}")


def load_local(path: str, name: str = "local") -> LoadedModel:
    """Load an MLflow model directory saved with ``metadata`` (offline / dev fallback)."""
    import mlflow.sklearn
    from mlflow.models import Model

    meta = Model.load(path).metadata or {}
    tags = {k: str(v) for k, v in meta.items()}
    return LoadedModel(
        model=mlflow.sklearn.load_model(path),
        name=str(meta.get("model_name", name)),
        version=str(meta.get("model_version", "local")),
        threshold=_threshold(tags),
        feature_set_version=str(meta.get("feature_set_version", FEATURE_SET_VERSION)),
        uri=path,
        tags=tags,
    )


def set_alias(client: Any, name: str, alias: str, version: str) -> None:
    """Point ``alias`` at ``version``."""
    client.set_registered_model_alias(name, alias, str(version))


def set_version_tags(client: Any, name: str, version: str, tags: dict[str, Any]) -> None:
    """Set several version tags (values are stringified)."""
    for key, value in tags.items():
        client.set_model_version_tag(name, str(version), key, str(value))


def _as_float(value: Any) -> float | None:
    try:
        return float(value) if value is not None else None
    except (TypeError, ValueError):
        return None


def offline_pr_auc_by_wiki(client: Any, name: str, version: str) -> dict[str, float]:
    """Offline PR-AUC of one version: overall under ``""``, per wiki under its name.

    The overall value is the ``pr_auc`` version tag; the per-wiki values are the
    ``pr_auc__wiki_<wiki>`` metrics of the training run. Missing values are left out.
    """
    mv = client.get_model_version(name, str(version))
    result: dict[str, float] = {}
    overall = _as_float((mv.tags or {}).get("pr_auc"))
    if overall is not None:
        result[""] = overall
    if mv.run_id:
        prefix = "pr_auc__wiki_"
        for key, value in client.get_run(mv.run_id).data.metrics.items():
            if key.startswith(prefix) and value == value:  # skip NaN
                result[key[len(prefix) :]] = float(value)
    return result


def offline_pr_auc(client: Any, name: str, alias: str = CHAMPION) -> float | None:
    """Return the ``pr_auc`` version tag of the model behind ``alias`` (or ``None``)."""
    mv = get_version_by_alias(client, name, alias)
    if mv is None:
        return None
    value = (mv.tags or {}).get("pr_auc")
    try:
        return float(value) if value is not None else None
    except (TypeError, ValueError):
        return None
