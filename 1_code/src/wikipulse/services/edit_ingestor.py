"""edit-ingestor: SSE ``recentchange`` -> Kafka ``wiki.edits.raw``."""

from __future__ import annotations

from collections.abc import Callable
from datetime import datetime
from typing import Any

from opentelemetry.trace import Tracer
from prometheus_client import Counter

from wikipulse.kafka import TOPIC_EDITS_RAW, JsonProducer, edit_key, encode_value
from wikipulse.logging import get_logger
from wikipulse.quality import DLQ_PREVIEW_CHARS, MAX_RAW_BYTES, OVERSIZED_MARKER
from wikipulse.schemas import RawEnvelope, utcnow
from wikipulse.services._ingest import StreamIngestor, make_sse_client
from wikipulse.services._runtime import bootstrap
from wikipulse.sse import RedisCursorStore, SSEClient

SERVICE = "edit-ingestor"
METRICS_PORT = 9101
STREAM = "recentchange"
log = get_logger(__name__)

PREFILTERED = Counter(
    "wikipulse_ingest_prefiltered_total",
    "Events dropped by the ingestor wiki prefilter",
    ["stream"],
)


class EditIngestor(StreamIngestor):
    """Wraps each recentchange event in a :class:`RawEnvelope` and produces it to Kafka."""

    metric_stream = STREAM

    def __init__(
        self,
        sse: SSEClient,
        producer: JsonProducer,
        tracer: Tracer,
        wikis: frozenset[str] | None = None,
        clock: Callable[[], datetime] = utcnow,
        **kwargs: Any,
    ) -> None:
        super().__init__(sse, tracer, clock=clock, **kwargs)
        self.producer = producer
        self.wikis = wikis

    def _keep(self, data: Any) -> bool:
        """Drop events of other wikis early; malformed events always reach the validator."""
        if self.wikis is None or not isinstance(data, dict):
            return True
        wiki = data.get("wiki")
        return not isinstance(wiki, str) or wiki in self.wikis

    def process(self, data: Any, sse_id: str | None, received_at: datetime) -> None:
        """Produce one raw envelope keyed by ``{wiki}|{title}``."""
        if not self._keep(data):
            PREFILTERED.labels(STREAM).inc()
            return
        envelope = RawEnvelope(stream=STREAM, sse_id=sse_id, received_at=received_at, data=data)
        key = None
        if isinstance(data, dict) and isinstance(data.get("wiki"), str):
            key = edit_key(data["wiki"], str(data.get("title", "")))
        payload = encode_value(envelope)
        if len(payload) > MAX_RAW_BYTES:
            # Kafka would refuse it (about 1 MB) and the same event would come back after every
            # reconnect: forward a small marker instead; the validator sends it to the DLQ.
            log.warning("oversized event replaced by a marker", extra={"bytes": len(payload)})
            marker = {
                OVERSIZED_MARKER: len(payload),
                "preview": payload[:DLQ_PREVIEW_CHARS].decode("utf-8", "replace"),
            }
            payload = encode_value(
                RawEnvelope(stream=STREAM, sse_id=sse_id, received_at=received_at, data=marker)
            )
        self.producer.send(TOPIC_EDITS_RAW, payload, key=key)

    def flush(self) -> None:
        """Wait until all produced messages are acknowledged."""
        self.producer.flush()


def main() -> None:
    """Run the edit-ingestor service."""
    import redis

    rt = bootstrap(SERVICE, METRICS_PORT)
    settings = rt.settings
    redis_client = redis.Redis.from_url(settings.redis_url)
    producer = JsonProducer.create(settings.kafka_bootstrap, SERVICE)
    sse = make_sse_client(settings, STREAM, RedisCursorStore(redis_client), sleep=rt.sleep)
    wikis = frozenset(settings.wikis) if settings.ingest_wiki_prefilter else None
    ingestor = EditIngestor(sse, producer, rt.tracer, wikis=wikis)
    ingestor.run(rt.stop, rt.heartbeat)
    rt.log.info("service stopped")


if __name__ == "__main__":
    main()
