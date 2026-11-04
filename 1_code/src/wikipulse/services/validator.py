"""validator: ``wiki.edits.raw`` -> ``wiki.edits.clean`` / ``wiki.edits.dlq`` (spec section 6)."""

from __future__ import annotations

from collections.abc import Callable, Sequence
from datetime import datetime

from opentelemetry import trace
from opentelemetry.trace import Tracer
from prometheus_client import Counter, Histogram

from wikipulse.kafka import (
    TOPIC_EDITS_CLEAN,
    TOPIC_EDITS_DLQ,
    TOPIC_EDITS_RAW,
    JsonProducer,
    MessageLike,
    create_consumer,
    edit_key,
)
from wikipulse.quality import (
    Deduplicator,
    RedisDeduplicator,
    ValidationResult,
    to_dlq,
    validate_raw,
)
from wikipulse.schemas import utcnow
from wikipulse.services._runtime import bootstrap, consume_loop
from wikipulse.telemetry import extract_context

SERVICE = "validator"
METRICS_PORT = 9104
GROUP_ID = "validator"

EVENTS = Counter("wikipulse_validator_events_total", "Validated events by outcome", ["outcome"])
FILTERED = Counter("wikipulse_validator_filtered_total", "Filtered events by reason", ["reason"])
INVALID = Counter(
    "wikipulse_validator_invalid_total", "Invalid events by error type", ["error_type"]
)
EVENT_LAG = Histogram(
    "wikipulse_event_lag_seconds",
    "received_at - event_time of valid events",
    buckets=(0.5, 1, 2, 5, 10, 30, 60, 300, 900, 3600, 21600, 86400),
)


class Validator:
    """Validates, deduplicates and routes raw edit messages."""

    def __init__(
        self,
        producer: JsonProducer,
        dedup: Deduplicator,
        tracer: Tracer,
        wikis: frozenset[str],
        salt: str,
        clock: Callable[[], datetime] = utcnow,
    ) -> None:
        self.producer = producer
        self.dedup = dedup
        self.tracer = tracer
        self.wikis = wikis
        self.salt = salt
        self.clock = clock

    def handle(self, message: MessageLike) -> ValidationResult:
        """Process one raw message and produce the clean / DLQ output."""
        ctx = extract_context(message.headers())
        with self.tracer.start_as_current_span("validate", context=ctx) as span:
            value = message.value() or b""
            result = validate_raw(value, self.wikis, self.salt, now=self.clock())
            if result.outcome == "valid" and result.edit is not None:
                if self.dedup.is_duplicate(result.edit.event_id):
                    result.outcome = "duplicate"
                else:
                    edit = result.edit
                    self.producer.send(
                        TOPIC_EDITS_CLEAN, edit, key=edit_key(edit.wiki, edit.page_title)
                    )
                    if result.lag_seconds is not None:
                        EVENT_LAG.observe(max(result.lag_seconds, 0.0))
            elif result.outcome == "invalid":
                self.producer.send(TOPIC_EDITS_DLQ, to_dlq(result, self.clock()))
                INVALID.labels(result.reason or "unknown").inc()
            elif result.outcome == "filtered":
                FILTERED.labels(result.reason or "unknown").inc()
            EVENTS.labels(result.outcome).inc()
            span.set_attribute("validation.outcome", result.outcome)
            if result.outcome == "invalid":
                span.set_status(trace.Status(trace.StatusCode.ERROR, result.reason or ""))
        return result

    def handle_batch(self, messages: Sequence[MessageLike]) -> None:
        """Process a batch and wait until all outputs are acknowledged."""
        for message in messages:
            self.handle(message)
        self.producer.flush()


def main() -> None:
    """Run the validator service."""
    import redis

    rt = bootstrap(SERVICE, METRICS_PORT)
    settings = rt.settings
    producer = JsonProducer.create(settings.kafka_bootstrap, SERVICE)
    dedup = RedisDeduplicator(redis.Redis.from_url(settings.redis_url))
    validator = Validator(
        producer, dedup, rt.tracer, frozenset(settings.wikis), settings.user_hash_salt
    )
    consumer = create_consumer(settings.kafka_bootstrap, GROUP_ID, [TOPIC_EDITS_RAW])
    consume_loop(consumer, validator.handle_batch, rt.stop, rt.heartbeat, rt.log)
    rt.log.info("service stopped")


if __name__ == "__main__":
    main()
