"""model-server: FastAPI scoring API (spec section 10).

Run with ``uvicorn wikipulse.services.model_server:app --port 8000``.
Model source priority: ``MODEL_VERSION`` -> ``MODEL_ALIAS`` (polled every
``MODEL_POLL_SECONDS`` for hot reload) -> ``MODEL_PATH``.
"""

from __future__ import annotations

import threading
import time
from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import asynccontextmanager
from typing import Any, Protocol

import pandas as pd
from fastapi import FastAPI, HTTPException, Request, Response
from opentelemetry import propagate
from prometheus_client import CONTENT_TYPE_LATEST, Counter, Gauge, Histogram, generate_latest

from wikipulse.config import Settings, get_settings
from wikipulse.features import missing_features
from wikipulse.logging import get_logger, setup_logging
from wikipulse.modeling import registry
from wikipulse.modeling.registry import LoadedModel
from wikipulse.schemas import (
    BatchScoreRequest,
    BatchScoreResponse,
    ScoreRequest,
    ScoreResponse,
)
from wikipulse.telemetry import get_tracer, setup_tracing

SERVICE = "model-server"
log = get_logger(__name__)

REQUESTS = Counter(
    "wikipulse_model_requests_total", "Model-server HTTP requests", ["endpoint", "status"]
)
INFERENCE = Histogram(
    "wikipulse_model_inference_seconds",
    "Model inference time per request",
    buckets=(0.0005, 0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0),
)
# Scores returned by THIS pod. The canary analysis compares the canary pods' mean score with the
# normal range: the stream-level score histogram of stream-scorer mixes stable and canary traffic,
# so a canary returning absurd scores barely moves it at 20 % weight (canary experiment, B6).
SCORES = Histogram(
    "wikipulse_model_score",
    "Scores returned by this model-server pod",
    buckets=(0.01, 0.02, 0.05, 0.1, 0.2, 0.3, 0.4, 0.5, 0.6, 0.7, 0.8, 0.9, 1.0),
)
MODEL_INFO = Gauge(
    "wikipulse_model_info", "Loaded model", ["model_name", "model_version", "feature_set_version"]
)
MODEL_LOADED = Gauge("wikipulse_model_loaded", "1 when a model is loaded")
KNOWN_ENDPOINTS = {"/score", "/score/batch", "/health", "/ready", "/model", "/metrics"}


class ModelSource(Protocol):
    """Where models come from (MLflow in production, fakes in tests)."""

    def load_version(self, version: str) -> LoadedModel: ...  # noqa: D102
    def load_alias(self, alias: str) -> LoadedModel: ...  # noqa: D102
    def alias_version(self, alias: str) -> str | None: ...  # noqa: D102
    def load_local(self, path: str) -> LoadedModel: ...  # noqa: D102


class MlflowModelSource:
    """Loads models from the MLflow registry."""

    def __init__(self, settings: Settings) -> None:
        registry.configure_mlflow(settings)
        self.name = settings.model_name
        self.client = registry.get_client(settings.mlflow_tracking_uri)

    def load_version(self, version: str) -> LoadedModel:
        """Load ``models:/<name>/<version>``."""
        return registry.load_version(self.client, self.name, version)

    def load_alias(self, alias: str) -> LoadedModel:
        """Load ``models:/<name>@<alias>``."""
        return registry.load_alias(self.client, self.name, alias)

    def alias_version(self, alias: str) -> str | None:
        """Return the version currently behind ``alias``."""
        mv = registry.get_version_by_alias(self.client, self.name, alias)
        return str(mv.version) if mv is not None else None

    def load_local(self, path: str) -> LoadedModel:
        """Load a local MLflow model directory."""
        return registry.load_local(path, name=self.name)


class ModelManager:
    """Holds the active model and hot-reloads it when the alias moves."""

    def __init__(self, settings: Settings, source: ModelSource) -> None:
        self.settings = settings
        self.source = source
        self.model: LoadedModel | None = None
        self.last_error: str | None = None
        self._stop = threading.Event()
        self._thread: threading.Thread | None = None

    def _set(self, model: LoadedModel) -> None:
        self.model = model
        MODEL_INFO.clear()
        MODEL_INFO.labels(model.name, model.version, model.feature_set_version).set(1)
        MODEL_LOADED.set(1)
        self.last_error = None
        log.info("model loaded", extra={"model_version": model.version, "uri": model.uri})

    def load(self) -> bool:
        """Load according to the source priority; returns ``True`` on success."""
        s = self.settings
        attempts: list[tuple[str, Callable[[], LoadedModel]]] = []
        if s.model_version:
            attempts.append(("version", lambda: self.source.load_version(s.model_version)))
        elif s.model_alias:
            attempts.append(("alias", lambda: self.source.load_alias(s.model_alias)))
        if s.model_path:
            attempts.append(("path", lambda: self.source.load_local(s.model_path)))
        for kind, attempt in attempts:
            try:
                self._set(attempt())
                return True
            except Exception as exc:  # noqa: BLE001 - registry may be down; keep serving
                self.last_error = f"{kind}: {exc}"
                log.warning("model load failed", extra={"source": kind, "error": str(exc)})
        if self.model is None:
            MODEL_LOADED.set(0)
        return False

    def poll_once(self) -> bool:
        """Reload when the alias points to a new version (or nothing is loaded yet)."""
        if self.model is None:
            return self.load()
        s = self.settings
        if s.model_version or not s.model_alias:
            return False
        try:
            version = self.source.alias_version(s.model_alias)
        except Exception as exc:  # noqa: BLE001
            log.warning("alias poll failed", extra={"error": str(exc)})
            return False
        if version is None or version == self.model.version:
            return False
        try:
            self._set(self.source.load_alias(s.model_alias))
            return True
        except Exception as exc:  # noqa: BLE001 - keep the previous model
            log.warning("hot reload failed", extra={"error": str(exc)})
            return False

    def _loop(self) -> None:
        if self.model is None:
            self.load()  # first attempt right away, but off the request-serving thread
        while not self._stop.is_set():
            interval = self.settings.model_poll_seconds if self.model is not None else 10
            if self._stop.wait(max(interval, 1)):
                return
            if self.model is None or self.settings.model_poll_seconds > 0:
                self.poll_once()

    def start(self) -> None:
        """Start the background polling thread."""
        if self._thread is None:
            self._thread = threading.Thread(target=self._loop, name="model-poll", daemon=True)
            self._thread.start()

    def stop(self, timeout: float = 5.0) -> None:
        """Stop the polling thread and wait (bounded) for an in-flight load to finish."""
        self._stop.set()
        if self._thread is not None and self._thread is not threading.current_thread():
            self._thread.join(timeout)


def _score(model: LoadedModel, items: list[ScoreRequest]) -> list[ScoreResponse]:
    for item in items:
        missing = missing_features(item.features)
        if missing:
            raise HTTPException(
                status_code=422, detail={"error": "missing features", "missing": missing}
            )
    frame = pd.DataFrame([item.features for item in items])
    with get_tracer(SERVICE).start_as_current_span("model.predict") as span:
        span.set_attribute("batch_size", len(items))
        start = time.perf_counter()
        scores = model.predict_proba(frame)
        INFERENCE.observe(time.perf_counter() - start)
    for score in scores:
        SCORES.observe(float(score))
    return [
        ScoreResponse(
            score=float(score),
            label=bool(score >= model.threshold),
            threshold=model.threshold,
            model_name=model.name,
            model_version=model.version,
            feature_set_version=model.feature_set_version,
        )
        for score in scores
    ]


def create_app(
    settings: Settings | None = None,
    source: ModelSource | None = None,
    background: bool = True,
) -> FastAPI:
    """Build the FastAPI application (``source`` and ``background`` are test hooks)."""
    cfg = settings or get_settings()

    @asynccontextmanager
    async def lifespan(app: FastAPI) -> AsyncIterator[None]:
        manager: ModelManager = app.state.manager
        if background:
            # Never block start-up on the registry: /health and /metrics must answer even
            # while MLflow is down or no champion exists yet (/ready stays 503 until loaded).
            manager.start()
        else:
            manager.load()
        yield
        manager.stop()

    app = FastAPI(title="WikiPulse model-server", version="0.1.0", lifespan=lifespan)
    app.state.settings = cfg
    app.state.source = source
    app.state.manager = ModelManager(cfg, source or _LazySource(cfg))

    @app.middleware("http")
    async def count_requests(
        request: Request, call_next: Callable[[Request], Awaitable[Response]]
    ) -> Response:
        endpoint = request.url.path if request.url.path in KNOWN_ENDPOINTS else "other"
        try:
            response = await call_next(request)
        except Exception:
            REQUESTS.labels(endpoint, "500").inc()
            raise
        REQUESTS.labels(endpoint, str(response.status_code)).inc()
        return response

    def active_model(request: Request) -> LoadedModel:
        model = request.app.state.manager.model
        if model is None:
            raise HTTPException(status_code=503, detail="model not loaded")
        return model

    @app.post("/score", response_model=ScoreResponse)
    def score(body: ScoreRequest, request: Request) -> ScoreResponse:
        ctx = propagate.extract(dict(request.headers))
        with get_tracer(SERVICE).start_as_current_span("score", context=ctx):
            return _score(active_model(request), [body])[0]

    @app.post("/score/batch", response_model=BatchScoreResponse)
    def score_batch(body: BatchScoreRequest, request: Request) -> BatchScoreResponse:
        ctx = propagate.extract(dict(request.headers))
        with get_tracer(SERVICE).start_as_current_span("score.batch", context=ctx):
            if not body.items:
                return BatchScoreResponse(results=[])
            return BatchScoreResponse(results=_score(active_model(request), body.items))

    @app.get("/health")
    def health() -> dict[str, str]:
        return {"status": "ok"}

    @app.get("/ready")
    def ready(request: Request, response: Response) -> dict[str, Any]:
        manager: ModelManager = request.app.state.manager
        if manager.model is None:
            response.status_code = 503
            return {"status": "not ready", "error": manager.last_error}
        return {"status": "ready", "model_version": manager.model.version}

    @app.get("/model")
    def model_info(request: Request) -> dict[str, Any]:
        return active_model(request).metadata()

    @app.get("/metrics")
    def metrics() -> Response:
        return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)

    return app


class _LazySource:
    """Creates the MLflow source on first use so importing this module needs no MLflow server."""

    def __init__(self, settings: Settings) -> None:
        self.settings = settings
        self._source: MlflowModelSource | None = None

    def _get(self) -> MlflowModelSource:
        if self._source is None:
            self._source = MlflowModelSource(self.settings)
        return self._source

    def load_version(self, version: str) -> LoadedModel:
        """Delegate to :class:`MlflowModelSource`."""
        return self._get().load_version(version)

    def load_alias(self, alias: str) -> LoadedModel:
        """Delegate to :class:`MlflowModelSource`."""
        return self._get().load_alias(alias)

    def alias_version(self, alias: str) -> str | None:
        """Delegate to :class:`MlflowModelSource`."""
        return self._get().alias_version(alias)

    def load_local(self, path: str) -> LoadedModel:
        """Delegate to :class:`MlflowModelSource`."""
        return self._get().load_local(path)


def _init_observability() -> None:
    settings = get_settings()
    name = settings.service(SERVICE)
    setup_logging(name, settings.log_level)
    setup_tracing(name, settings.otlp_endpoint, settings.tracing_enabled)


def main() -> None:
    """Run with uvicorn (equivalent to the documented ``uvicorn ... --port 8000``)."""
    import uvicorn

    uvicorn.run("wikipulse.services.model_server:app", host="0.0.0.0", port=8000)


_init_observability()
app = create_app()

if __name__ == "__main__":
    main()
