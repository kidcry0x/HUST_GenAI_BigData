"""Validator against a real Kafka broker: raw -> clean / DLQ, keys, trace headers, commits."""

from __future__ import annotations

import logging
import time
import uuid
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pytest

from wikipulse.health import Heartbeat
from wikipulse.kafka import (
    TOPIC_EDITS_CLEAN,
    TOPIC_EDITS_DLQ,
    TOPIC_EDITS_RAW,
    TOPICS,
    JsonProducer,
    create_consumer,
    decode_value,
    edit_key,
    ensure_topics,
)
from wikipulse.quality import InMemoryDeduplicator
from wikipulse.schemas import CleanEdit, DLQRecord, RawEnvelope
from wikipulse.services._runtime import consume_loop
from wikipulse.services.validator import Validator
from wikipulse.telemetry import get_tracer, headers_to_dict, trace_id_from_traceparent

pytestmark = pytest.mark.integration

NOW = datetime(2026, 12, 13, 10, 30, tzinfo=UTC)
WIKIS = frozenset({"enwiki", "viwiki"})
TRACEPARENT = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"


def _drain(bootstrap: str, topic: str, expected: int, timeout: float = 60.0) -> list[Any]:
    consumer = create_consumer(bootstrap, f"reader-{uuid.uuid4().hex[:8]}", [topic])
    out: list[Any] = []
    deadline = time.monotonic() + timeout
    try:
        while len(out) < expected and time.monotonic() < deadline:
            out.extend(
                m for m in consumer.consume(num_messages=100, timeout=1.0) if m.error() is None
            )
        # Give late duplicates a chance to show up.
        out.extend(m for m in consumer.consume(num_messages=100, timeout=2.0) if m.error() is None)
    finally:
        consumer.close()
    return out


def test_topics_are_created_idempotently(kafka_bootstrap: str) -> None:
    ensure_topics(kafka_bootstrap)
    assert ensure_topics(kafka_bootstrap) == []
    from confluent_kafka.admin import AdminClient

    topics = AdminClient({"bootstrap.servers": kafka_bootstrap}).list_topics(timeout=10).topics
    for spec in TOPICS:
        assert len(topics[spec.name].partitions) == spec.partitions


def test_validator_routes_messages(
    kafka_bootstrap: str,
    recentchange_events: list[dict[str, Any]],
    broken_events: list[dict[str, Any]],
    tmp_path: Path,
) -> None:
    from confluent_kafka import Producer

    ensure_topics(kafka_bootstrap)
    raw = Producer({"bootstrap.servers": kafka_bootstrap})
    valid_events = [
        e
        for e in recentchange_events
        if e["wiki"] in WIKIS
        and e["type"] in ("edit", "new")
        and e["namespace"] == 0
        and not e["bot"]
    ]
    for event in recentchange_events:
        envelope = RawEnvelope(stream="recentchange", sse_id="x", received_at=NOW, data=event)
        raw.produce(
            TOPIC_EDITS_RAW,
            envelope.model_dump_json().encode(),
            key=event["wiki"].encode(),
            headers=[("traceparent", TRACEPARENT.encode())],
        )
    # Re-deliver the first valid event: the deduplicator must drop it. Same key as the
    # ingestor uses, so it lands on the same partition *after* the original; an unkeyed
    # copy could be consumed first from another partition and make the test flaky.
    dup = RawEnvelope(stream="recentchange", sse_id="x", received_at=NOW, data=valid_events[0])
    raw.produce(
        TOPIC_EDITS_RAW,
        dup.model_dump_json().encode(),
        key=valid_events[0]["wiki"].encode(),
        headers=[("traceparent", TRACEPARENT.encode())],
    )
    for case in broken_events:
        raw.produce(TOPIC_EDITS_RAW, case["value"].encode("utf-8"))
    assert raw.flush(30) == 0
    total = len(recentchange_events) + 1 + len(broken_events)

    producer = JsonProducer.create(kafka_bootstrap, "validator-test")
    validator = Validator(
        producer, InMemoryDeduplicator(), get_tracer("test"), WIKIS, "salt", clock=lambda: NOW
    )
    seen = {"n": 0}

    def handle(batch: Any) -> None:
        validator.handle_batch(batch)
        seen["n"] += len(batch)

    consumer = create_consumer(kafka_bootstrap, "validator-it", [TOPIC_EDITS_RAW])
    deadline = time.monotonic() + 90
    consume_loop(
        consumer,
        handle,
        lambda: seen["n"] >= total or time.monotonic() > deadline,
        Heartbeat(str(tmp_path / "hb")),
        logging.getLogger("test"),
    )
    assert seen["n"] == total

    clean = _drain(kafka_bootstrap, TOPIC_EDITS_CLEAN, len(valid_events))
    assert len(clean) == len(valid_events)
    edits = [CleanEdit.model_validate(decode_value(m)) for m in clean]
    assert {e.event_id for e in edits} == {e["meta"]["id"] for e in valid_events}
    for msg, edit in zip(clean, edits, strict=True):
        assert msg.key().decode() == edit_key(edit.wiki, edit.page_title)
        tp = headers_to_dict(msg.headers()).get("traceparent")
        assert trace_id_from_traceparent(tp) == TRACEPARENT.split("-")[1]

    dlq = _drain(kafka_bootstrap, TOPIC_EDITS_DLQ, len(broken_events))
    records = [DLQRecord.model_validate(decode_value(m)) for m in dlq]
    assert sorted(r.error_type for r in records) == sorted(
        c["expected_error_type"] for c in broken_events
    )

    # Offsets were committed: the same group sees nothing new.
    again = create_consumer(kafka_bootstrap, "validator-it", [TOPIC_EDITS_RAW])
    try:
        leftovers = [m for m in again.consume(num_messages=100, timeout=10.0) if m.error() is None]
    finally:
        again.close()
    assert leftovers == []
