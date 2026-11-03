"""JSON producer / consumer helpers on top of confluent-kafka.

Consumers disable auto-commit; services commit offsets only after a batch was
fully processed (at-least-once). Duplicates are handled downstream (dedup keys,
idempotent upserts).
"""

from __future__ import annotations

import json
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from typing import Any, Protocol

from pydantic import BaseModel

from wikipulse.logging import get_logger
from wikipulse.telemetry import inject_headers

log = get_logger(__name__)

TOPIC_EDITS_RAW = "wiki.edits.raw"
TOPIC_EDITS_CLEAN = "wiki.edits.clean"
TOPIC_EDITS_DLQ = "wiki.edits.dlq"
TOPIC_LABELS = "wiki.labels"

RETENTION_MS = 7 * 24 * 3600 * 1000


@dataclass(frozen=True)
class TopicSpec:
    """Topic name and partition count (spec section 5)."""

    name: str
    partitions: int


TOPICS = (
    TopicSpec(TOPIC_EDITS_RAW, 6),
    TopicSpec(TOPIC_EDITS_CLEAN, 6),
    TopicSpec(TOPIC_EDITS_DLQ, 1),
    TopicSpec(TOPIC_LABELS, 3),
)


class MessageLike(Protocol):
    """The subset of ``confluent_kafka.Message`` used by services (eases testing)."""

    def value(self) -> bytes | None: ...  # noqa: D102
    def key(self) -> bytes | None: ...  # noqa: D102
    def headers(self) -> list[tuple[str, bytes]] | None: ...  # noqa: D102
    def error(self) -> Any: ...  # noqa: D102
    def topic(self) -> str | None: ...  # noqa: D102
    def partition(self) -> int | None: ...  # noqa: D102
    def offset(self) -> int | None: ...  # noqa: D102


def edit_key(wiki: str, title: str) -> str:
    """Key for ``wiki.edits.raw`` / ``wiki.edits.clean``: ``{wiki}|{title}``."""
    return f"{wiki}|{title}"


def label_key(wiki: str, rev_id: int) -> str:
    """Key for ``wiki.labels``: ``{wiki}|{rev_id}``."""
    return f"{wiki}|{rev_id}"


def encode_value(value: Any) -> bytes:
    """Serialize a dict / Pydantic model / string to UTF-8 JSON bytes."""
    if isinstance(value, BaseModel):
        return value.model_dump_json().encode("utf-8")
    if isinstance(value, bytes):
        return value
    return json.dumps(value, ensure_ascii=False, default=str).encode("utf-8")


def decode_value(message: MessageLike) -> Any:
    """Parse the JSON value of a Kafka message."""
    raw = message.value()
    if raw is None:
        return None
    return json.loads(raw.decode("utf-8"))


def producer_config(bootstrap: str, client_id: str, **overrides: Any) -> dict[str, Any]:
    """Return a reliable producer configuration (idempotent, acks=all)."""
    config: dict[str, Any] = {
        "bootstrap.servers": bootstrap,
        "client.id": client_id,
        "acks": "all",
        "enable.idempotence": True,
        "linger.ms": 20,
        "compression.type": "lz4",
    }
    config.update(overrides)
    return config


def consumer_config(bootstrap: str, group_id: str, **overrides: Any) -> dict[str, Any]:
    """Return a manual-commit consumer configuration."""
    config: dict[str, Any] = {
        "bootstrap.servers": bootstrap,
        "group.id": group_id,
        "enable.auto.commit": False,
        "auto.offset.reset": "earliest",
        "partition.assignment.strategy": "cooperative-sticky",
    }
    config.update(overrides)
    return config


class DeliveryPendingError(RuntimeError):
    """Messages still queued when the flush timed out (broker unreachable): not lost, retried."""


class JsonProducer:
    """Produces JSON values with ``traceparent`` headers; counts delivery failures."""

    def __init__(self, producer: Any) -> None:
        self.producer = producer
        self.delivery_errors = 0

    @classmethod
    def create(cls, bootstrap: str, client_id: str, **overrides: Any) -> JsonProducer:
        """Create a producer connected to ``bootstrap``."""
        from confluent_kafka import Producer

        return cls(Producer(producer_config(bootstrap, client_id, **overrides)))

    def _on_delivery(self, err: Any, msg: Any) -> None:
        if err is not None:
            self.delivery_errors += 1
            log.error("kafka delivery failed", extra={"error": str(err)})

    def send(
        self,
        topic: str,
        value: Any,
        key: str | None = None,
        headers: Mapping[str, str] | None = None,
    ) -> None:
        """Produce one message; retries locally when the producer queue is full."""
        payload = encode_value(value)
        kafka_headers = inject_headers(headers)
        for _ in range(3):
            try:
                self.producer.produce(
                    topic,
                    value=payload,
                    key=key.encode("utf-8") if key is not None else None,
                    headers=kafka_headers,
                    on_delivery=self._on_delivery,
                )
                break
            except BufferError:
                self.producer.poll(0.5)
        else:
            raise BufferError(f"producer queue full for topic {topic}")
        self.producer.poll(0)

    def flush(self, timeout: float = 10.0) -> int:
        """Wait for outstanding deliveries.

        Raises ``RuntimeError`` if any delivery failed (those messages are gone), and
        :class:`DeliveryPendingError` if messages are still queued after ``timeout`` (the producer keeps
        retrying them until ``message.timeout.ms``).
        """
        remaining = int(self.producer.flush(timeout))
        if self.delivery_errors:
            errors, self.delivery_errors = self.delivery_errors, 0
            raise RuntimeError(f"{errors} Kafka messages failed delivery")
        if remaining:
            raise DeliveryPendingError(
                f"{remaining} Kafka messages not delivered within {timeout}s"
            )
        return remaining


def create_consumer(
    bootstrap: str,
    group_id: str,
    topics: list[str],
    on_revoke: Callable[[Any, Any], None] | None = None,
    **overrides: Any,
) -> Any:
    """Create a manual-commit consumer subscribed to ``topics``."""
    from confluent_kafka import Consumer

    consumer = Consumer(consumer_config(bootstrap, group_id, **overrides))
    if on_revoke is not None:
        consumer.subscribe(topics, on_revoke=on_revoke)
    else:
        consumer.subscribe(topics)
    return consumer


def ensure_topics(bootstrap: str, specs: tuple[TopicSpec, ...] = TOPICS) -> list[str]:
    """Create missing topics (idempotent). Returns names of newly created topics."""
    from confluent_kafka.admin import AdminClient, NewTopic

    admin = AdminClient({"bootstrap.servers": bootstrap})
    existing = set(admin.list_topics(timeout=10).topics)
    new = [
        NewTopic(
            s.name,
            num_partitions=s.partitions,
            replication_factor=1,
            config={"retention.ms": str(RETENTION_MS)},
        )
        for s in specs
        if s.name not in existing
    ]
    if not new:
        return []
    created = []
    for name, future in admin.create_topics(new).items():
        try:
            future.result()
            created.append(name)
        except Exception as exc:  # noqa: BLE001 - topic may be created concurrently
            log.warning("topic creation failed", extra={"topic": name, "error": str(exc)})
    return created
