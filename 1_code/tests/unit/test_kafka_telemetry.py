from __future__ import annotations

import json
import logging

import pytest
from opentelemetry import trace
from opentelemetry.sdk.trace import TracerProvider

from fakes import FakeKafkaProducer, FakeMessage, message
from wikipulse.kafka import (
    TOPICS,
    JsonProducer,
    consumer_config,
    decode_value,
    edit_key,
    encode_value,
    label_key,
    producer_config,
)
from wikipulse.logging import JsonFormatter, setup_logging
from wikipulse.schemas import Label
from wikipulse.telemetry import (
    current_trace_id,
    extract_context,
    headers_to_dict,
    inject_headers,
    setup_tracing,
    trace_id_from_traceparent,
)

TRACER = TracerProvider().get_tracer("test")


def test_topic_specs_match_spec() -> None:
    assert {(t.name, t.partitions) for t in TOPICS} == {
        ("wiki.edits.raw", 6),
        ("wiki.edits.clean", 6),
        ("wiki.edits.dlq", 1),
        ("wiki.labels", 3),
    }
    assert edit_key("enwiki", "A b") == "enwiki|A b"
    assert label_key("viwiki", 12) == "viwiki|12"


def test_configs_are_reliable() -> None:
    assert producer_config("b:1", "x")["acks"] == "all"
    cfg = consumer_config("b:1", "validator")
    assert cfg["enable.auto.commit"] is False and cfg["group.id"] == "validator"


def test_encode_decode_roundtrip() -> None:
    label = Label(
        wiki="enwiki",
        rev_id=1,
        event_time="2026-12-13T10:00:00Z",
        received_at="2026-12-13T10:00:01Z",
    )
    assert json.loads(encode_value(label))["rev_id"] == 1
    assert encode_value(b"raw") == b"raw"
    assert decode_value(message({"a": "ü"})) == {"a": "ü"}
    assert decode_value(FakeMessage(None)) is None


def test_producer_injects_traceparent(kafka_producer: FakeKafkaProducer) -> None:
    producer = JsonProducer(kafka_producer)
    with TRACER.start_as_current_span("parent"):
        trace_id = current_trace_id()
        producer.send("wiki.labels", {"x": 1}, key="enwiki|1", headers={"source": "test"})
    sent = kafka_producer.messages[0]
    headers = dict(sent["headers"])
    assert sent["key"] == b"enwiki|1"
    assert headers["source"] == b"test"
    assert trace_id_from_traceparent(headers["traceparent"].decode()) == trace_id
    producer.flush()


def test_flush_raises_on_delivery_error() -> None:
    producer = JsonProducer(FakeKafkaProducer(fail_delivery=True))
    producer.send("t", {"a": 1})
    with pytest.raises(RuntimeError):
        producer.flush()


def test_context_crosses_kafka_headers() -> None:
    with TRACER.start_as_current_span("producer"):
        headers = inject_headers()
        trace_id = current_trace_id()
    ctx = extract_context(headers)
    with TRACER.start_as_current_span("consumer", context=ctx):
        assert current_trace_id() == trace_id
    assert headers_to_dict([("a", b"1"), ("b", None), ("c", "x")]) == {"a": "1", "c": "x"}


def test_trace_helpers_without_span() -> None:
    assert current_trace_id() is None
    assert trace_id_from_traceparent(None) is None
    assert trace_id_from_traceparent("garbage") is None
    assert setup_tracing("svc", "http://localhost:4318", enabled=False) is not None


def test_json_formatter_includes_trace_and_extra(capsys: pytest.CaptureFixture[str]) -> None:
    log = setup_logging("unit-test", "INFO")
    with TRACER.start_as_current_span("span"):
        log.info("hello", extra={"wiki": "enwiki"})
    line = capsys.readouterr().out.strip().splitlines()[-1]
    record = json.loads(line)
    assert record["message"] == "hello" and record["service"] == "unit-test"
    assert record["wiki"] == "enwiki" and record["level"] == "INFO"
    assert len(record["trace_id"]) == 32 and len(record["span_id"]) == 16
    assert {"ts", "level", "service", "message", "trace_id", "span_id"} <= record.keys()


def test_json_formatter_exception() -> None:
    fmt = JsonFormatter("svc")
    try:
        raise ValueError("boom")
    except ValueError:
        import sys

        rec = logging.LogRecord("x", logging.ERROR, "f", 1, "failed", None, sys.exc_info())
    out = json.loads(fmt.format(rec))
    assert "ValueError" in out["exc_info"] and out["trace_id"] is None


def test_no_global_provider_needed() -> None:
    assert trace.get_tracer("x") is not None
