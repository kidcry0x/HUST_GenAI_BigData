"""stream-scorer: ``wiki.edits.clean`` -> features (Redis) -> model-server -> ``predictions``.

Fallback chain (spec section 10): model-server (timeout 0.5 s; circuit breaker opens
after 5 consecutive failures for 30 s) -> Lift Wing (timeout 2 s) -> M0 rules.
"""

from __future__ import annotations

import time
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from datetime import datetime
from typing import Any

import httpx
from opentelemetry import propagate
from opentelemetry.trace import Tracer
from prometheus_client import Counter, Gauge, Histogram

from wikipulse.config import wiki_to_lang
from wikipulse.features import FEATURE_SET_VERSION, WindowStore, compute_features
from wikipulse.kafka import TOPIC_EDITS_CLEAN, MessageLike, create_consumer
from wikipulse.logging import get_logger
from wikipulse.rules import RULES_MODEL_NAME, RULES_MODEL_VERSION, RULES_THRESHOLD, score_rules
from wikipulse.schemas import CleanEdit, Prediction, PredictionSource, utcnow
from wikipulse.services._runtime import bootstrap, consume_loop
from wikipulse.storage import postgres
from wikipulse.telemetry import current_trace_id, extract_context

SERVICE = "stream-scorer"
METRICS_PORT = 9105
GROUP_ID = "stream-scorer"
LIFTWING_THRESHOLD = 0.5

log = get_logger(__name__)

SCORED = Counter("wikipulse_scored_total", "Scored edits", ["wiki", "source"])
PREDICTED_POSITIVE = Counter("wikipulse_predicted_positive_total", "Positive predictions", ["wiki"])
SCORE_HIST = Histogram(
    "wikipulse_prediction_score",
    "Prediction score distribution",
    ["wiki"],
    buckets=tuple(round(0.05 * i, 2) for i in range(1, 21)),
)
SCORING_DURATION = Histogram(
    "wikipulse_scoring_duration_seconds",
    "Feature computation + model call",
    buckets=(0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0),
)
EVENT_TO_SCORE = Histogram(
    "wikipulse_event_to_score_seconds",
    "scored_at - event_time (data freshness, includes Wikimedia's delivery delay)",
    buckets=(0.5, 1, 2, 3, 5, 10, 30, 60, 300, 900, 3600),
)
INGEST_TO_SCORE = Histogram(
    "wikipulse_ingest_to_score_seconds",
    "scored_at - received_at: WikiPulse's own pipeline latency (the latency SLO)",
    buckets=(0.1, 0.25, 0.5, 1, 2, 3, 5, 10, 30, 60, 300),
)
FALLBACK = Counter("wikipulse_fallback_total", "Fallbacks away from the model-server", ["reason"])
BREAKER_OPEN = Gauge("wikipulse_circuit_breaker_open", "1 while the model-server breaker is open")


class ScoringUnavailableError(Exception):
    """A scorer in the chain could not produce a score."""

    def __init__(self, reason: str, message: str = "") -> None:
        super().__init__(message or reason)
        self.reason = reason


@dataclass
class ScoreOutcome:
    """A score from one of the scorers."""

    score: float
    label: bool
    threshold: float | None
    source: PredictionSource
    model_name: str | None
    model_version: str | None


class CircuitBreaker:
    """Opens after ``failure_threshold`` consecutive failures; half-opens after ``reset_timeout``."""

    def __init__(
        self,
        failure_threshold: int = 5,
        reset_timeout: float = 30.0,
        clock: Callable[[], float] = time.monotonic,
        gauge: Gauge | None = None,
    ) -> None:
        self.failure_threshold = failure_threshold
        self.reset_timeout = reset_timeout
        self.clock = clock
        self.gauge = gauge
        self.failures = 0
        self.opened_at: float | None = None

    @property
    def is_open(self) -> bool:
        """``True`` while calls are rejected."""
        return self.opened_at is not None and self.clock() - self.opened_at < self.reset_timeout

    def allow(self) -> bool:
        """Return ``True`` if a call may be attempted (closed or half-open)."""
        return not self.is_open

    def record_success(self) -> None:
        """Close the breaker."""
        self.failures = 0
        self.opened_at = None
        if self.gauge is not None:
            self.gauge.set(0)

    def record_failure(self) -> None:
        """Count a failure; (re-)open when the threshold is reached."""
        self.failures += 1
        if self.failures >= self.failure_threshold:
            self.opened_at = self.clock()
            if self.gauge is not None:
                self.gauge.set(1)


class ModelServerScorer:
    """Calls ``POST {model_server_url}/score``."""

    def __init__(
        self,
        base_url: str,
        client: httpx.Client,
        breaker: CircuitBreaker,
        timeout: float = 0.5,
    ) -> None:
        self.url = base_url.rstrip("/") + "/score"
        self.client = client
        self.breaker = breaker
        self.timeout = timeout

    def score(self, edit: CleanEdit, features: dict[str, float]) -> ScoreOutcome:
        """Return the model score or raise :class:`ScoringUnavailableError`."""
        if not self.breaker.allow():
            raise ScoringUnavailableError("circuit_open")
        headers: dict[str, str] = {}
        propagate.inject(headers)
        body = {"wiki": edit.wiki, "rev_id": edit.rev_id, "features": features}
        try:
            response = self.client.post(self.url, json=body, headers=headers, timeout=self.timeout)
        except httpx.TimeoutException as exc:
            self.breaker.record_failure()
            raise ScoringUnavailableError("model_timeout", str(exc)) from exc
        except httpx.HTTPError as exc:
            self.breaker.record_failure()
            raise ScoringUnavailableError("model_error", str(exc)) from exc
        if response.status_code != 200:
            self.breaker.record_failure()
            raise ScoringUnavailableError("model_error", f"HTTP {response.status_code}")
        self.breaker.record_success()
        data = response.json()
        return ScoreOutcome(
            score=float(data["score"]),
            label=bool(data["label"]),
            threshold=float(data["threshold"]),
            source="model",
            model_name=data.get("model_name"),
            model_version=str(data.get("model_version")),
        )


class LiftWingScorer:
    """Calls Wikimedia Lift Wing ``revertrisk-language-agnostic``."""

    def __init__(
        self,
        url: str,
        user_agent: str,
        client: httpx.Client,
        timeout: float = 2.0,
        breaker: CircuitBreaker | None = None,
    ) -> None:
        self.url = url
        self.user_agent = user_agent
        self.client = client
        self.timeout = timeout
        self.breaker = breaker or CircuitBreaker(failure_threshold=5, reset_timeout=60.0)

    def score(self, edit: CleanEdit, features: dict[str, float]) -> ScoreOutcome:
        """Return the Lift Wing probability or raise :class:`ScoringUnavailableError`."""
        if not self.breaker.allow():
            raise ScoringUnavailableError("liftwing_circuit_open")
        body = {"rev_id": edit.rev_id, "lang": wiki_to_lang(edit.wiki)}
        try:
            response = self.client.post(
                self.url, json=body, headers={"User-Agent": self.user_agent}, timeout=self.timeout
            )
            response.raise_for_status()
            data = response.json()
            probability = float(data["output"]["probabilities"]["true"])
        except (httpx.HTTPError, KeyError, TypeError, ValueError) as exc:
            self.breaker.record_failure()
            raise ScoringUnavailableError("liftwing_error", str(exc)) from exc
        self.breaker.record_success()
        prediction = data["output"].get("prediction")
        label = (
            bool(prediction) if isinstance(prediction, bool) else probability >= LIFTWING_THRESHOLD
        )
        return ScoreOutcome(
            score=probability,
            label=label,
            threshold=LIFTWING_THRESHOLD,
            source="liftwing",
            model_name=data.get("model_name", "revertrisk-language-agnostic"),
            model_version=str(data.get("model_version")) if data.get("model_version") else None,
        )


def rules_outcome(features: dict[str, float]) -> ScoreOutcome:
    """M0 rules — never fails."""
    score = score_rules(features)
    return ScoreOutcome(
        score=score,
        label=score >= RULES_THRESHOLD,
        threshold=RULES_THRESHOLD,
        source="rules",
        model_name=RULES_MODEL_NAME,
        model_version=RULES_MODEL_VERSION,
    )


class FallbackChain:
    """model-server -> Lift Wing -> rules."""

    def __init__(self, model: ModelServerScorer | None, liftwing: LiftWingScorer | None) -> None:
        self.model = model
        self.liftwing = liftwing

    def score(self, edit: CleanEdit, features: dict[str, float]) -> ScoreOutcome:
        """Return the first available score, counting each fallback by reason."""
        for scorer in (self.model, self.liftwing):
            if scorer is None:
                continue
            try:
                return scorer.score(edit, features)
            except ScoringUnavailableError as exc:
                FALLBACK.labels(exc.reason).inc()
        return rules_outcome(features)


class StreamScorer:
    """Scores clean edits and writes predictions."""

    def __init__(
        self,
        store: WindowStore,
        chain: FallbackChain,
        tracer: Tracer,
        conn: Any = None,
        writer: Callable[[Any, Sequence[Prediction]], int] = postgres.insert_predictions,
        clock: Callable[[], datetime] = utcnow,
    ) -> None:
        self.store = store
        self.chain = chain
        self.tracer = tracer
        self.conn = conn
        self.writer = writer
        self.clock = clock

    def score_edit(self, edit: CleanEdit) -> Prediction:
        """Compute features, score with the fallback chain and build the prediction."""
        start = time.perf_counter()
        features = compute_features(edit, self.store)
        outcome = self.chain.score(edit, features)
        elapsed = time.perf_counter() - start
        scored_at = self.clock()
        prediction = Prediction(
            wiki=edit.wiki,
            rev_id=edit.rev_id,
            event_id=edit.event_id,
            page_title=edit.page_title,
            event_time=edit.event_time,
            scored_at=scored_at,
            score=outcome.score,
            predicted_label=outcome.label,
            threshold=outcome.threshold,
            source=outcome.source,
            model_name=outcome.model_name,
            model_version=outcome.model_version,
            feature_set_version=FEATURE_SET_VERSION,
            features=features,
            latency_ms=elapsed * 1000.0,
            trace_id=current_trace_id(),
        )
        self._observe(prediction, elapsed)
        INGEST_TO_SCORE.observe(max((scored_at - edit.received_at).total_seconds(), 0))
        return prediction

    @staticmethod
    def _observe(prediction: Prediction, elapsed: float) -> None:
        SCORED.labels(prediction.wiki, prediction.source).inc()
        SCORE_HIST.labels(prediction.wiki).observe(prediction.score)
        SCORING_DURATION.observe(elapsed)
        EVENT_TO_SCORE.observe(
            max((prediction.scored_at - prediction.event_time).total_seconds(), 0)
        )
        if prediction.predicted_label:
            PREDICTED_POSITIVE.labels(prediction.wiki).inc()

    def handle(self, message: MessageLike) -> Prediction | None:
        """Score one ``wiki.edits.clean`` message inside a ``score`` span."""
        ctx = extract_context(message.headers())
        with self.tracer.start_as_current_span("score", context=ctx) as span:
            try:
                edit = CleanEdit.model_validate_json(message.value() or b"")
            except ValueError as exc:
                log.error("unparseable clean edit", extra={"error": str(exc)})
                return None
            span.set_attribute("wiki", edit.wiki)
            span.set_attribute("rev_id", edit.rev_id)
            prediction = self.score_edit(edit)
            span.set_attribute("score.source", prediction.source)
            return prediction

    def handle_batch(self, messages: Sequence[MessageLike]) -> list[Prediction]:
        """Score a batch and persist the predictions."""
        predictions = [p for p in (self.handle(m) for m in messages) if p is not None]
        self.writer(self.conn, predictions)
        return predictions


def model_server_client() -> httpx.Client:
    """HTTP client for model-server: one TCP connection per request, no keep-alive.

    A Kubernetes Service (kube-proxy) balances *connections*, not requests. With a pooled
    keep-alive connection every request goes to the pod that connection landed on, so a canary pod
    or a pod added by autoscaling receives no scoring traffic at all (measured in the canary
    experiment: the canary pod saw only probe requests). A new connection per request lets
    kube-proxy spread requests over the ready pods in proportion to their number; inside the
    cluster the extra TCP handshake costs well under a millisecond.
    """
    return httpx.Client(limits=httpx.Limits(max_keepalive_connections=0))


def build_chain(
    settings: Any, client: httpx.Client, model_client: httpx.Client | None = None
) -> FallbackChain:
    """Create the default fallback chain from settings.

    ``client`` is used for Lift Wing (HTTPS, keep-alive worth keeping); ``model_client`` for
    model-server (defaults to ``client``).
    """
    breaker = CircuitBreaker(failure_threshold=5, reset_timeout=30.0, gauge=BREAKER_OPEN)
    BREAKER_OPEN.set(0)
    model = ModelServerScorer(
        settings.model_server_url, model_client or client, breaker, timeout=0.5
    )
    liftwing = LiftWingScorer(settings.liftwing_url, settings.user_agent, client, timeout=2.0)
    return FallbackChain(model, liftwing)


def main() -> None:
    """Run the stream-scorer service."""
    import redis

    from wikipulse.features import RedisWindowStore

    rt = bootstrap(SERVICE, METRICS_PORT)
    settings = rt.settings
    conn = postgres.connect(settings.postgres_dsn)
    postgres.init_schema(conn)
    store = RedisWindowStore(redis.Redis.from_url(settings.redis_url))
    chain = build_chain(settings, httpx.Client(), model_server_client())
    scorer = StreamScorer(store, chain, rt.tracer, conn=conn)
    consumer = create_consumer(settings.kafka_bootstrap, GROUP_ID, [TOPIC_EDITS_CLEAN])
    consume_loop(consumer, scorer.handle_batch, rt.stop, rt.heartbeat, rt.log, batch_size=200)
    rt.log.info("service stopped")


if __name__ == "__main__":
    main()
