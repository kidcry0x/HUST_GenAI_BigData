from __future__ import annotations

from typing import Any

import numpy as np
import pandas as pd
import pytest
from fastapi.testclient import TestClient

from wikipulse.config import Settings
from wikipulse.features import FEATURE_COLUMNS
from wikipulse.modeling.registry import LoadedModel
from wikipulse.services.model_server import ModelManager, create_app


class ConstantModel:
    """sklearn-like model whose score is a function of bytes_delta."""

    def __init__(self, offset: float = 0.0) -> None:
        self.offset = offset

    def predict_proba(self, frame: pd.DataFrame) -> np.ndarray:
        assert list(frame.columns) == FEATURE_COLUMNS
        p = np.clip(0.5 - frame["bytes_delta"].to_numpy() / 10_000 + self.offset, 0, 1)
        return np.column_stack([1 - p, p])


class FakeSource:
    def __init__(self) -> None:
        self.alias_to = "1"
        self.fail = False
        self.loads: list[str] = []

    def _model(self, version: str, uri: str) -> LoadedModel:
        if self.fail:
            raise RuntimeError("registry down")
        self.loads.append(uri)
        return LoadedModel(
            model=ConstantModel(),
            name="wikipulse-revert-risk",
            version=version,
            threshold=0.6,
            uri=uri,
        )

    def load_version(self, version: str) -> LoadedModel:
        return self._model(version, f"models:/x/{version}")

    def load_alias(self, alias: str) -> LoadedModel:
        return self._model(self.alias_to, f"models:/x@{alias}")

    def alias_version(self, alias: str) -> str | None:
        if self.fail:
            raise RuntimeError("registry down")
        return self.alias_to

    def load_local(self, path: str) -> LoadedModel:
        return self._model("local", path)


def features(**overrides: float) -> dict[str, float]:
    base = dict.fromkeys(FEATURE_COLUMNS, 0.0)
    base.update(overrides)
    return base


@pytest.fixture
def source() -> FakeSource:
    return FakeSource()


@pytest.fixture
def client(settings: Settings, source: FakeSource) -> Any:
    with TestClient(create_app(settings, source, background=False)) as c:
        yield c


def test_health_ready_model(client: TestClient) -> None:
    assert client.get("/health").json() == {"status": "ok"}
    ready = client.get("/ready")
    assert ready.status_code == 200 and ready.json()["model_version"] == "1"
    meta = client.get("/model").json()
    assert meta["model_name"] == "wikipulse-revert-risk" and meta["threshold"] == 0.6


def test_score_contract(client: TestClient) -> None:
    resp = client.post(
        "/score", json={"wiki": "enwiki", "rev_id": 1, "features": features(bytes_delta=-3000)}
    )
    assert resp.status_code == 200
    body = resp.json()
    assert body["score"] == pytest.approx(0.8)
    assert body["label"] is True and body["threshold"] == 0.6
    assert body["model_version"] == "1" and body["feature_set_version"] == "v1"


def test_missing_feature_is_422(client: TestClient) -> None:
    feats = features()
    feats.pop("hour_utc")
    resp = client.post("/score", json={"wiki": "enwiki", "rev_id": 1, "features": feats})
    assert resp.status_code == 422
    assert resp.json()["detail"]["missing"] == ["hour_utc"]
    bad_type = client.post(
        "/score", json={"wiki": "enwiki", "rev_id": 1, "features": {"bytes_delta": "x"}}
    )
    assert bad_type.status_code == 422


def test_batch(client: TestClient) -> None:
    items = [
        {"wiki": "enwiki", "rev_id": i, "features": features(bytes_delta=-1000 * i)}
        for i in range(3)
    ]
    resp = client.post("/score/batch", json={"items": items})
    assert resp.status_code == 200
    scores = [r["score"] for r in resp.json()["results"]]
    assert scores == sorted(scores)
    assert client.post("/score/batch", json={"items": []}).json() == {"results": []}


def test_metrics_endpoint(client: TestClient) -> None:
    client.post("/score", json={"wiki": "enwiki", "rev_id": 1, "features": features()})
    text = client.get("/metrics").text
    assert "wikipulse_model_requests_total" in text
    assert 'endpoint="/score"' in text
    assert "wikipulse_model_inference_seconds" in text
    assert "wikipulse_model_score_count" in text
    assert (
        'wikipulse_model_info{feature_set_version="v1",model_name="wikipulse-revert-risk",model_version="1"} 1.0'
        in text
    )
    assert "wikipulse_model_loaded 1.0" in text


def test_not_ready_without_model(settings: Settings, source: FakeSource) -> None:
    source.fail = True
    with TestClient(create_app(settings, source, background=False)) as c:
        assert c.get("/ready").status_code == 503
        assert (
            c.post(
                "/score", json={"wiki": "enwiki", "rev_id": 1, "features": features()}
            ).status_code
            == 503
        )
        assert c.get("/health").status_code == 200


def test_source_priority(source: FakeSource) -> None:
    pinned = ModelManager(Settings(model_version="5", model_path="/m"), source)
    assert pinned.load() and pinned.model is not None and pinned.model.version == "5"
    alias = ModelManager(
        Settings(model_version="", model_alias="champion", model_path="/m"), source
    )
    assert alias.load() and alias.model is not None and alias.model.uri == "models:/x@champion"
    source.fail = True
    fallback = ModelManager(
        Settings(model_version="", model_alias="champion", model_path="/m"), source
    )
    assert not fallback.load()
    source.fail = False
    local = ModelManager(Settings(model_version="", model_alias="", model_path="/m"), source)
    assert local.load() and local.model is not None and local.model.version == "local"


def test_alias_hot_reload(source: FakeSource) -> None:
    manager = ModelManager(
        Settings(model_version="", model_alias="champion", model_poll_seconds=60), source
    )
    assert manager.load()
    assert not manager.poll_once()  # unchanged
    source.alias_to = "2"
    assert manager.poll_once()
    assert manager.model is not None and manager.model.version == "2"
    source.fail = True
    source.alias_to = "3"
    assert not manager.poll_once()  # keeps serving version 2
    assert manager.model.version == "2"


def test_pinned_version_is_not_polled(source: FakeSource) -> None:
    manager = ModelManager(Settings(model_version="4", model_alias="champion"), source)
    manager.load()
    source.alias_to = "9"
    assert not manager.poll_once()


def test_background_thread_starts_and_stops(settings: Settings, source: FakeSource) -> None:
    manager = ModelManager(settings, source)
    manager.start()
    manager.stop()
    assert manager._thread is not None


def test_startup_does_not_block_on_a_slow_registry(settings: Any) -> None:
    """/health answers immediately even when the first model load hangs."""
    import threading

    release = threading.Event()

    class SlowSource:
        def load_alias(self, alias: str) -> Any:
            release.wait(10)
            raise RuntimeError("registry unavailable")

        def load_version(self, version: str) -> Any:
            raise AssertionError("not used")

        def alias_version(self, alias: str) -> str | None:
            return None

        def load_local(self, path: str) -> Any:
            raise AssertionError("not used")

    app = create_app(settings, SlowSource(), background=True)
    try:
        with TestClient(app) as c:
            assert c.get("/health").status_code == 200
            assert c.get("/ready").status_code == 503
    finally:
        release.set()
        app.state.manager.stop()  # joins the poll thread (graceful shutdown)
