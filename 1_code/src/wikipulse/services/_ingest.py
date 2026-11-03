"""Common SSE ingestion loop for edit-, label- and benchmark-ingestor."""

from __future__ import annotations

import json
import time
from abc import ABC, abstractmethod
from collections.abc import Callable
from datetime import datetime
from typing import Any

from opentelemetry.trace import Tracer
from prometheus_client import Counter, Gauge

from wikipulse.config import Settings
from wikipulse.health import Heartbeat
from wikipulse.kafka import DeliveryPendingError
from wikipulse.logging import get_logger
from wikipulse.schemas import utcnow
from wikipulse.sse import CursorStore, SSEClient, SSEEvent

log = get_logger(__name__)

SSE_EVENTS = Counter("wikipulse_sse_events_total", "SSE events received", ["stream"])
SSE_RECONNECTS = Counter("wikipulse_sse_reconnects_total", "SSE reconnections", ["stream"])
SSE_CONNECTED = Gauge("wikipulse_sse_connected", "1 while the SSE stream is connected", ["stream"])
SSE_LAST_EVENT = Gauge(
    "wikipulse_sse_last_event_unixtime", "Event time of the last received event", ["stream"]
)
CHECKPOINT_DEFERRED = Counter(
    "wikipulse_ingest_checkpoints_deferred_total",
    "Checkpoints postponed because Kafka or the cursor store was unavailable",
    ["stream", "reason"],
)


def event_unixtime(data: Any) -> float | None:
    """Best-effort event time of an EventStreams payload (``timestamp`` or ``meta.dt``)."""
    if not isinstance(data, dict):
        return None
    ts = data.get("timestamp")
    if isinstance(ts, int | float):
        return float(ts)
    for candidate in (
        data.get("meta", {}).get("dt") if isinstance(data.get("meta"), dict) else None,
        data.get("dt"),
    ):
        if isinstance(candidate, str):
            try:
                return datetime.fromisoformat(candidate.replace("Z", "+00:00")).timestamp()
            except ValueError:
                continue
    return None


def make_sse_client(
    settings: Settings, stream: str, cursor_store: CursorStore, **kwargs: Any
) -> SSEClient:
    """Build an :class:`SSEClient` whose connection hooks update the SSE metrics."""
    label = stream.split("/")[-1]

    def on_connect() -> None:
        SSE_CONNECTED.labels(label).set(1)
        log.info("sse connected", extra={"stream": label})

    def on_disconnect(error: Exception | None) -> None:
        SSE_CONNECTED.labels(label).set(0)
        SSE_RECONNECTS.labels(label).inc()

    return SSEClient(
        stream=stream,
        user_agent=settings.user_agent,
        cursor_store=cursor_store,
        backfill_since=settings.backfill_since,
        on_connect=on_connect,
        on_disconnect=on_disconnect,
        **kwargs,
    )


class StreamIngestor(ABC):
    """Reads an SSE stream, hands each event to :meth:`process`, checkpoints periodically.

    The SSE cursor is persisted only after :meth:`flush` succeeded, so a restart resumes
    from the last durable event (at-least-once).
    """

    metric_stream: str = ""

    def __init__(
        self,
        sse: SSEClient,
        tracer: Tracer,
        clock: Callable[[], datetime] = utcnow,
        commit_every: int = 200,
        commit_interval: float = 5.0,
    ) -> None:
        self.sse = sse
        self.tracer = tracer
        self.clock = clock
        self.commit_every = commit_every
        self.commit_interval = commit_interval
        self._pending = 0
        self._last_commit = time.monotonic()
        self._retry_at = 0.0
        self._last_id: str | None = None

    @abstractmethod
    def process(self, data: Any, sse_id: str | None, received_at: datetime) -> None:
        """Handle one decoded event payload."""

    @abstractmethod
    def flush(self) -> None:
        """Make everything processed so far durable."""

    def handle_event(self, event: SSEEvent) -> None:
        """Decode and process one SSE event, then checkpoint if due."""
        if event.event not in ("message", ""):
            return
        SSE_EVENTS.labels(self.metric_stream).inc()
        try:
            data: Any = json.loads(event.data)
        except json.JSONDecodeError:
            data = event.data
        with self.tracer.start_as_current_span(
            "sse.receive", attributes={"stream": self.metric_stream}
        ):
            self.process(data, event.id, self.clock())
        ts = event_unixtime(data)
        if ts is not None:
            SSE_LAST_EVENT.labels(self.metric_stream).set(ts)
        self._last_id = event.id or self._last_id
        self._pending += 1
        self.maybe_checkpoint()

    def maybe_checkpoint(self, force: bool = False) -> None:
        """Flush and persist the SSE cursor every N events or T seconds.

        A short outage of Kafka or of the cursor store (Redis) postpones the checkpoint instead
        of killing the process. On Kubernetes every crash lengthens the CrashLoopBackOff delay
        (10 s, 20 s, 40 s, ...): repeated broker or Redis restarts kept the ingestor down for up
        to a minute (experiment 5). Safe for at-least-once: the cursor only moves after a
        successful flush, so a later crash still resumes from the last durable event. Messages
        still queued are retried by the producer; failed deliveries still raise.
        """
        now = time.monotonic()
        due = self._pending >= self.commit_every or (
            now - self._last_commit >= self.commit_interval
        )
        if not self._pending or not (due or force) or (not force and now < self._retry_at):
            return
        try:
            self.flush()
        except DeliveryPendingError as exc:
            if force:
                raise
            self._defer("kafka", exc)
            return
        try:
            self.sse.commit(self._last_id)
        except Exception as exc:  # noqa: BLE001 - cursor store down; the cursor stays behind
            self._defer("cursor", exc)
            return
        self._pending = 0
        self._last_commit = time.monotonic()

    def _defer(self, reason: str, error: Exception) -> None:
        CHECKPOINT_DEFERRED.labels(self.metric_stream, reason).inc()
        log.warning(
            "checkpoint deferred",
            extra={"stream": self.metric_stream, "reason": reason, "error": str(error)},
        )
        self._retry_at = time.monotonic() + self.commit_interval

    def run(self, should_stop: Callable[[], bool], heartbeat: Heartbeat) -> None:
        """Consume the stream until ``should_stop()``."""
        try:
            for event in self.sse.events(should_stop):
                self.handle_event(event)
                heartbeat.beat()
        finally:
            self.maybe_checkpoint(force=True)
