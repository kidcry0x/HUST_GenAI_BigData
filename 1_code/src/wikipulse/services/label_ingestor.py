"""label-ingestor: SSE ``mediawiki.revision-tags-change`` -> Kafka ``wiki.labels``.

A label is emitted only when ``mw-reverted`` is newly added (present in ``tags``,
absent from ``prior_state.tags``) for a wiki in ``WIKIPULSE_WIKIS``.
"""

from __future__ import annotations

from collections.abc import Callable
from datetime import UTC, datetime
from typing import Any

from opentelemetry.trace import Tracer
from prometheus_client import Counter

from wikipulse.kafka import TOPIC_LABELS, JsonProducer, label_key
from wikipulse.schemas import Label, utcnow
from wikipulse.services._ingest import StreamIngestor, make_sse_client
from wikipulse.services._runtime import bootstrap
from wikipulse.sse import RedisCursorStore, SSEClient

SERVICE = "label-ingestor"
METRICS_PORT = 9102
STREAM = "mediawiki.revision-tags-change"
REVERT_TAG = "mw-reverted"

LABELS_EMITTED = Counter("wikipulse_labels_emitted_total", "Revert labels emitted", ["wiki"])


def _parse_dt(value: Any, fallback: datetime) -> datetime:
    if isinstance(value, str):
        try:
            parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
            return parsed if parsed.tzinfo else parsed.replace(tzinfo=UTC)
        except ValueError:
            pass
    return fallback


def label_from_event(data: Any, wikis: frozenset[str], received_at: datetime) -> Label | None:
    """Return a :class:`Label` if the event newly adds ``mw-reverted`` on a tracked wiki."""
    if not isinstance(data, dict):
        return None
    wiki = data.get("database")
    if wiki not in wikis or data.get("page_namespace", 0) != 0:
        return None
    tags = data.get("tags") or []
    prior = (data.get("prior_state") or {}).get("tags") or []
    if REVERT_TAG not in tags or REVERT_TAG in prior:
        return None
    rev_id = data.get("rev_id")
    if not isinstance(rev_id, int):
        return None
    meta = data.get("meta")
    if not isinstance(meta, dict):
        meta = {}
    return Label(
        wiki=str(wiki),
        rev_id=rev_id,
        tag=REVERT_TAG,
        reverted=True,
        event_time=_parse_dt(meta.get("dt"), received_at),
        received_at=received_at,
    )


class LabelIngestor(StreamIngestor):
    """Turns tag-change events into ``wiki.labels`` messages."""

    metric_stream = STREAM

    def __init__(
        self,
        sse: SSEClient,
        producer: JsonProducer,
        tracer: Tracer,
        wikis: frozenset[str],
        clock: Callable[[], datetime] = utcnow,
        **kwargs: Any,
    ) -> None:
        super().__init__(sse, tracer, clock=clock, **kwargs)
        self.producer = producer
        self.wikis = wikis

    def process(self, data: Any, sse_id: str | None, received_at: datetime) -> None:
        """Emit a label keyed by ``{wiki}|{rev_id}`` when applicable."""
        label = label_from_event(data, self.wikis, received_at)
        if label is None:
            return
        self.producer.send(TOPIC_LABELS, label, key=label_key(label.wiki, label.rev_id))
        LABELS_EMITTED.labels(label.wiki).inc()

    def flush(self) -> None:
        """Wait until all produced labels are acknowledged."""
        self.producer.flush()


def main() -> None:
    """Run the label-ingestor service."""
    import redis

    rt = bootstrap(SERVICE, METRICS_PORT)
    settings = rt.settings
    redis_client = redis.Redis.from_url(settings.redis_url)
    producer = JsonProducer.create(settings.kafka_bootstrap, SERVICE)
    sse = make_sse_client(settings, STREAM, RedisCursorStore(redis_client), sleep=rt.sleep)
    LabelIngestor(sse, producer, rt.tracer, frozenset(settings.wikis)).run(rt.stop, rt.heartbeat)
    rt.log.info("service stopped")


if __name__ == "__main__":
    main()
