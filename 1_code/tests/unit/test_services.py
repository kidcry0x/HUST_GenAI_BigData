from __future__ import annotations

import json
import logging
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import httpx
import pandas as pd
import pyarrow.fs as pafs
import pytest
from opentelemetry.sdk.trace import TracerProvider

from fakes import (
    EditFactory,
    FakeConn,
    FakeConsumer,
    FakeKafkaProducer,
    FakeMessage,
    FakeRedis,
    message,
)
from wikipulse.health import Heartbeat
from wikipulse.kafka import (
    TOPIC_EDITS_CLEAN,
    TOPIC_EDITS_DLQ,
    TOPIC_EDITS_RAW,
    TOPIC_LABELS,
    DeliveryPendingError,
    JsonProducer,
)
from wikipulse.quality import MAX_RAW_BYTES, InMemoryDeduplicator, RedisDeduplicator
from wikipulse.schemas import Label, RawEnvelope
from wikipulse.services import _ingest, _runtime
from wikipulse.services.archiver import Archiver
from wikipulse.services.benchmark_ingestor import BenchmarkIngestor, score_from_event
from wikipulse.services.edit_ingestor import EditIngestor
from wikipulse.services.label_ingestor import LabelIngestor, label_from_event
from wikipulse.services.label_joiner import ChampionPrAuc, LabelJoiner, VersionPrAuc
from wikipulse.services.validator import Validator
from wikipulse.sse import MemoryCursorStore, SSEClient, SSEEvent
from wikipulse.storage import s3

TRACER = TracerProvider().get_tracer("test")
NOW = datetime(2026, 12, 13, 10, 30, tzinfo=UTC)
WIKIS = frozenset({"enwiki", "viwiki"})


def envelope(data: Any) -> bytes:
    return (
        RawEnvelope(stream="recentchange", sse_id="id", received_at=NOW, data=data)
        .model_dump_json()
        .encode()
    )


def sse_client(events: list[SSEEvent] | None = None) -> SSEClient:
    return SSEClient(
        "recentchange",
        "UA",
        MemoryCursorStore(),
        client=httpx.Client(transport=httpx.MockTransport(lambda r: httpx.Response(204))),
    )


# --------------------------------------------------------------------------- validator


def test_validator_routes_valid_filtered_invalid_and_duplicates(
    recentchange_events: list[dict[str, Any]],
    json_producer: JsonProducer,
    kafka_producer: FakeKafkaProducer,
) -> None:
    validator = Validator(
        json_producer, InMemoryDeduplicator(), TRACER, WIKIS, "salt", clock=lambda: NOW
    )
    msgs = [message(envelope(e)) for e in recentchange_events]
    msgs.append(message(envelope(recentchange_events[0])))  # duplicate
    msgs.append(message(b"{broken"))
    validator.handle_batch(msgs)
    clean = kafka_producer.values(TOPIC_EDITS_CLEAN)
    dlq = kafka_producer.values(TOPIC_EDITS_DLQ)
    assert clean, "fixture contains valid enwiki/viwiki edits"
    assert all(c["wiki"] in WIKIS and c["namespace"] == 0 and not c["is_bot"] for c in clean)
    assert len({c["event_id"] for c in clean}) == len(clean)
    assert (
        len(dlq) == 1
        and dlq[0]["error_type"] == "JSONDecodeError"
        and dlq[0]["stage"] == "validator"
    )
    keys = [m["key"].decode() for m in kafka_producer.messages if m["topic"] == TOPIC_EDITS_CLEAN]
    assert all(k.startswith(("enwiki|", "viwiki|")) for k in keys)


def test_redis_deduplicator(fake_redis: FakeRedis) -> None:
    dedup = RedisDeduplicator(fake_redis)
    assert not dedup.is_duplicate("e1")
    assert dedup.is_duplicate("e1")
    assert fake_redis.ttls["dedup:e1"] == 86400


# --------------------------------------------------------------------------- ingestors


def test_edit_ingestor_wraps_and_prefilters(
    recentchange_events: list[dict[str, Any]],
    json_producer: JsonProducer,
    kafka_producer: FakeKafkaProducer,
) -> None:
    sse = sse_client()
    ingestor = EditIngestor(
        sse, json_producer, TRACER, wikis=WIKIS, clock=lambda: NOW, commit_every=5
    )
    for i, event in enumerate(recentchange_events):
        ingestor.handle_event(SSEEvent(data=json.dumps(event), id=f"cursor-{i}"))
    ingestor.handle_event(SSEEvent(data="not json", id="cursor-x"))
    raw = kafka_producer.values(TOPIC_EDITS_RAW)
    kept = [e for e in recentchange_events if e.get("wiki") in WIKIS]
    assert len(raw) == len(kept) + 1
    assert raw[0]["stream"] == "recentchange" and raw[0]["sse_id"] == "cursor-0"
    assert raw[-1]["data"] == "not json"
    assert sse.cursor_store.get("recentchange") is not None
    ingestor.maybe_checkpoint(force=True)
    assert sse.cursor_store.get("recentchange") == "cursor-x"


def test_oversized_sse_event_reaches_the_dlq_as_a_small_marker(
    recentchange_events: list[dict[str, Any]],
    json_producer: JsonProducer,
    kafka_producer: FakeKafkaProducer,
) -> None:
    event = dict(next(e for e in recentchange_events if e.get("wiki") in WIKIS))
    event["comment"] = "x" * (MAX_RAW_BYTES + 1)
    ingestor = EditIngestor(sse_client(), json_producer, TRACER, wikis=WIKIS, clock=lambda: NOW)
    ingestor.handle_event(SSEEvent(data=json.dumps(event), id="cursor-big"))
    sent = [m for m in kafka_producer.messages if m["topic"] == TOPIC_EDITS_RAW]
    assert len(sent) == 1 and len(sent[0]["value"]) < 10_000
    assert sent[0]["key"].decode().startswith(event["wiki"] + "|")
    validator = Validator(
        json_producer, InMemoryDeduplicator(), TRACER, WIKIS, "salt", clock=lambda: NOW
    )
    validator.handle_batch([message(sent[0]["value"])])
    dlq = kafka_producer.values(TOPIC_EDITS_DLQ)
    assert len(dlq) == 1 and dlq[0]["error_type"] == "too_large"
    assert not kafka_producer.values(TOPIC_EDITS_CLEAN)


class _FlakyCursorStore(MemoryCursorStore):
    """Cursor store whose writes fail while ``down`` (Redis restarting)."""

    def __init__(self) -> None:
        super().__init__()
        self.down = False

    def set(self, stream: str, cursor: str) -> None:
        if self.down:
            raise ConnectionError("redis down")
        super().set(stream, cursor)


def _event(i: int) -> SSEEvent:
    return SSEEvent(data=json.dumps({"wiki": "enwiki", "type": "edit"}), id=f"c{i}")


def test_checkpoint_survives_cursor_store_outage(json_producer: JsonProducer) -> None:
    store = _FlakyCursorStore()
    sse = SSEClient("recentchange", "UA", store)
    ingestor = EditIngestor(sse, json_producer, TRACER, wikis=WIKIS, commit_every=1,
                            commit_interval=0)  # fmt: skip
    ingestor.handle_event(_event(0))
    assert store.get("recentchange") == "c0"
    store.down = True
    ingestor.handle_event(_event(1))  # no exception: checkpoint deferred, cursor stays behind
    assert store.get("recentchange") == "c0"
    store.down = False
    ingestor.handle_event(_event(2))
    assert store.get("recentchange") == "c2"


def test_checkpoint_waits_for_unreachable_broker(
    json_producer: JsonProducer, kafka_producer: FakeKafkaProducer
) -> None:
    sse = sse_client()
    ingestor = EditIngestor(sse, json_producer, TRACER, wikis=WIKIS, commit_every=1,
                            commit_interval=0)  # fmt: skip
    ingestor.handle_event(_event(0))
    kafka_producer.unreachable = True
    ingestor.handle_event(_event(1))  # flush times out with messages queued: deferred, no crash
    assert sse.cursor_store.get("recentchange") == "c0"
    with pytest.raises(DeliveryPendingError):  # at shutdown the queued messages would be lost
        ingestor.maybe_checkpoint(force=True)
    kafka_producer.unreachable = False
    ingestor.handle_event(_event(2))
    assert sse.cursor_store.get("recentchange") == "c2"


def test_checkpoint_still_raises_on_failed_delivery() -> None:
    producer = JsonProducer(FakeKafkaProducer(fail_delivery=True))
    sse = sse_client()
    ingestor = EditIngestor(sse, producer, TRACER, wikis=WIKIS, commit_every=1)
    with pytest.raises(RuntimeError, match="failed delivery"):
        ingestor.handle_event(_event(0))
    assert sse.cursor_store.get("recentchange") is None


def test_event_unixtime() -> None:
    assert _ingest.event_unixtime({"timestamp": 10}) == 10.0
    assert (
        _ingest.event_unixtime({"meta": {"dt": "2026-12-13T10:00:00Z"}})
        == datetime(2026, 12, 13, 10, tzinfo=UTC).timestamp()
    )
    assert _ingest.event_unixtime({"dt": "bad"}) is None
    assert _ingest.event_unixtime("x") is None


def test_label_from_event_only_newly_added(tags_events: list[dict[str, Any]]) -> None:
    labels = [label_from_event(e, WIKIS, NOW) for e in tags_events]
    emitted = [lb for lb in labels if lb is not None]
    assert emitted, "fixture has newly added mw-reverted tags on enwiki/viwiki"
    for event, label in zip(tags_events, labels, strict=True):
        newly = "mw-reverted" in event.get("tags", []) and "mw-reverted" not in event.get(
            "prior_state", {}
        ).get("tags", [])
        expected = newly and event["database"] in WIKIS and event.get("page_namespace", 0) == 0
        assert (label is not None) == expected
    assert all(lb.reverted and lb.tag == "mw-reverted" for lb in emitted)


def test_label_ingestor_produces_keyed_labels(
    tags_events: list[dict[str, Any]],
    json_producer: JsonProducer,
    kafka_producer: FakeKafkaProducer,
) -> None:
    ingestor = LabelIngestor(sse_client(), json_producer, TRACER, WIKIS, clock=lambda: NOW)
    for event in tags_events:
        ingestor.handle_event(SSEEvent(data=json.dumps(event), id="c"))
    labels = kafka_producer.values(TOPIC_LABELS)
    assert labels
    first = next(m for m in kafka_producer.messages if m["topic"] == TOPIC_LABELS)
    assert first["key"].decode() == f"{labels[0]['wiki']}|{labels[0]['rev_id']}"


def test_benchmark_ingestor_buffers_and_flushes(
    revert_risk_events: list[dict[str, Any]], monkeypatch: pytest.MonkeyPatch
) -> None:
    stored: list[Any] = []
    monkeypatch.setattr(
        "wikipulse.storage.postgres.upsert_benchmark_scores",
        lambda conn, scores: stored.extend(scores),
    )
    ingestor = BenchmarkIngestor(
        sse_client(), conn=None, tracer=TRACER, wikis=WIKIS, clock=lambda: NOW
    )
    for event in revert_risk_events:
        ingestor.handle_event(SSEEvent(data=json.dumps(event), id="c"))
    ingestor.maybe_checkpoint(force=True)
    expected = [e for e in revert_risk_events if e["wiki_id"] in WIKIS]
    assert len(stored) == len(expected)
    assert all(0 <= s.probability <= 1 for s in stored)
    assert score_from_event({"wiki_id": "enwiki"}, WIKIS, NOW) is None


def test_stream_ingestor_run_checkpoints_on_exit(
    json_producer: JsonProducer, tmp_path: Path
) -> None:
    class OneShot(SSEClient):
        def events(self, should_stop: Any = None) -> Any:  # type: ignore[override]
            yield SSEEvent(data=json.dumps({"wiki": "enwiki", "title": "T"}), id="only")

    sse = OneShot(
        "recentchange",
        "UA",
        MemoryCursorStore(),
        client=httpx.Client(transport=httpx.MockTransport(lambda r: httpx.Response(204))),
    )
    EditIngestor(
        sse, json_producer, TRACER, wikis=WIKIS, commit_every=100, commit_interval=999
    ).run(lambda: False, Heartbeat(tmp_path / "hb", min_interval=0))
    assert sse.cursor_store.get("recentchange") == "only"
    assert (tmp_path / "hb").exists()


# --------------------------------------------------------------------------- label-joiner


def test_label_joiner_upserts_and_computes_metrics() -> None:
    event_time = NOW - timedelta(hours=3)
    matured_cols = [
        "wiki",
        "rev_id",
        "event_time",
        "score",
        "predicted_label",
        "source",
        "model_version",
        "y",
        "benchmark_probability",
    ]
    matured = [
        ("enwiki", i, NOW - timedelta(hours=50), s, s > 0.5, "model", "1", y, b)
        for i, (s, y, b) in enumerate(
            [(0.9, True, 0.8), (0.8, True, None), (0.3, False, 0.2), (0.1, False, 0.4)]
        )
    ]
    conn = FakeConn(
        {
            "SELECT wiki, rev_id, event_time FROM predictions": (
                [("enwiki", 1, event_time)],
                ["wiki", "rev_id", "event_time"],
            ),
            "FROM predictions p": (matured, matured_cols),
        }
    )
    joiner = LabelJoiner(conn, lambda: 0.8, ["enwiki", "viwiki"], interval=0, clock=lambda: NOW)
    labels = [
        Label(wiki="enwiki", rev_id=1, event_time=NOW, received_at=NOW).model_dump_json(),
        Label(wiki="enwiki", rev_id=2, event_time=NOW, received_at=NOW).model_dump_json(),
        "garbage",
    ]
    stored = joiner.handle_batch([message(v) for v in labels])
    assert len(stored) == 2
    upsert_sql, rows = conn.executed[0]
    assert "INSERT INTO labels" in upsert_sql and rows[0]["labeled_at"] == NOW
    metrics = {m.wiki: m for m in joiner.compute_metrics()}
    assert metrics["enwiki"].pr_auc == pytest.approx(1.0)
    assert metrics["enwiki"].pr_auc_ratio == pytest.approx(1.25)
    assert metrics["enwiki"].benchmark_window_size == 3
    assert metrics["viwiki"].window_size == 0
    joiner.tick()
    # with per-version references, the rows of v1 are compared with v1's own score
    by_version = LabelJoiner(
        conn,
        lambda: 0.8,
        ["enwiki", "viwiki"],
        interval=0,
        clock=lambda: NOW,
        offline_reference=lambda version, wiki: {"1": 0.5}.get(version),
    )
    metrics = {m.wiki: m for m in by_version.compute_metrics()}
    assert metrics["enwiki"].reference_pr_auc == pytest.approx(0.5)
    assert metrics["enwiki"].pr_auc_ratio == pytest.approx(2.0)


def test_champion_cache() -> None:
    calls: list[int] = []

    def fetch() -> float:
        calls.append(1)
        return 0.5

    cached = ChampionPrAuc(fetch, ttl=1000)
    assert cached() == 0.5 and cached() == 0.5 and len(calls) == 1

    def broken() -> float:
        raise RuntimeError("mlflow down")

    assert ChampionPrAuc(broken)() is None


def test_version_pr_auc_cache() -> None:
    calls: list[str] = []

    def fetch(version: str) -> dict[str, float]:
        calls.append(version)
        return {"": 0.33, "enwiki": 0.37}

    cached = VersionPrAuc(fetch)
    assert cached("3", "enwiki") == 0.37
    assert cached("3", "viwiki") == 0.33  # wiki without its own value -> overall
    assert calls == ["3"]

    def broken(version: str) -> dict[str, float]:
        raise RuntimeError("mlflow down")

    assert VersionPrAuc(broken)("3", "enwiki") is None


# --------------------------------------------------------------------------- archiver


def test_archiver_flushes_partitions(tmp_path: Path, make_edit: EditFactory) -> None:
    fs = pafs.SubTreeFileSystem(str(tmp_path), pafs.LocalFileSystem())
    clock = {"t": 0.0}
    consumer = FakeConsumer([])
    archiver = Archiver(
        fs, "bucket", TRACER, flush_records=3, flush_seconds=60, clock=lambda: clock["t"]
    )
    archiver.consumer = consumer
    edits = [make_edit(minutes=m, wiki=w) for m, w in [(0, "enwiki"), (1, "viwiki")]]
    archiver.handle_batch([message(e) for e in edits])
    assert archiver.buffered == 2 and consumer.commits == 0
    archiver.handle_batch([message(make_edit(minutes=2)), FakeMessage(b"junk")])
    assert archiver.buffered == 0 and consumer.commits == 1
    files = s3.list_archive_files(
        fs, "bucket", edits[0].event_time.date(), edits[0].event_time.date(), ["enwiki", "viwiki"]
    )
    assert len(files) == 2 and all("/date=2026-12-01/part-00-" in f for f in files)
    frame = s3.read_archive(
        fs, "bucket", edits[0].event_time.date(), edits[0].event_time.date(), ["enwiki"]
    )
    assert len(frame) == 2 and set(frame["wiki"]) == {"enwiki"}
    archiver.handle_batch([message(make_edit(minutes=3))])
    clock["t"] = 61
    archiver.tick()
    assert consumer.commits == 2 and archiver.flush() == []


# --------------------------------------------------------------------------- runtime


def test_consume_loop_commits_after_success(tmp_path: Path) -> None:
    handled: list[int] = []
    batches = [[message({"a": 1}), FakeMessage(None, _error="boom")], [], [message({"a": 2})]]
    consumer = FakeConsumer(batches)
    ticks = {"n": 0}

    def stop() -> bool:
        return ticks["n"] >= 3

    def tick() -> None:
        ticks["n"] += 1

    _runtime.consume_loop(
        consumer,
        lambda b: handled.append(len(b)),
        stop,
        Heartbeat(tmp_path / "hb"),
        logging.getLogger("t"),
        on_tick=tick,
    )
    assert handled == [1, 1] and consumer.commits == 2 and consumer.closed


def test_run_with_retries() -> None:
    attempts: list[int] = []

    def flaky() -> None:
        attempts.append(1)
        if len(attempts) < 3:
            raise RuntimeError("transient")

    _runtime.run_with_retries(flaky, logging.getLogger("t"), sleep=lambda s: None)
    assert len(attempts) == 3
    with pytest.raises(RuntimeError):
        _runtime.run_with_retries(
            lambda: (_ for _ in ()).throw(RuntimeError("x")),
            logging.getLogger("t"),
            attempts=2,
            sleep=lambda s: None,
        )


def test_stop_flag() -> None:
    flag = _runtime.StopFlag()
    assert not flag()
    flag.set()
    assert flag() and flag.wait(0)


def test_matured_window_frame_shape() -> None:
    frame = pd.DataFrame(
        {"wiki": [], "score": [], "y": [], "predicted_label": [], "benchmark_probability": []}
    )
    from wikipulse.monitoring.online import compute_online_metrics

    assert [m.wiki for m in compute_online_metrics(frame, 0.5, wikis=["enwiki"])] == [
        "enwiki",
        "all",
    ]


class _RebalancingConsumer(FakeConsumer):
    """Fails every commit with the given Kafka error code."""

    def __init__(self, batches: Any, code: int) -> None:
        super().__init__(batches)
        self.code = code

    def commit(self, asynchronous: bool = True) -> None:
        from confluent_kafka import KafkaError, KafkaException

        raise KafkaException(KafkaError(self.code))


@pytest.mark.parametrize("code", [22, 25, 27, -168])
def test_consume_loop_survives_commit_errors_of_a_rebalance(tmp_path: Path, code: int) -> None:
    # KEDA scale-out triggers a rebalance; the old member's commit then fails with
    # ILLEGAL_GENERATION. The loop must keep running (the batch is redelivered to the new owner).
    handled: list[int] = []
    consumer = _RebalancingConsumer([[message({"a": 1})], [message({"a": 2})]], code)
    calls = {"n": 0}

    def stop() -> bool:
        calls["n"] += 1
        return calls["n"] > 2

    _runtime.consume_loop(
        consumer, lambda b: handled.append(len(b)), stop, Heartbeat(tmp_path / "hb"),
        logging.getLogger("t"),
    )  # fmt: skip
    assert handled == [1, 1] and consumer.closed


def test_consume_loop_still_raises_other_commit_errors(tmp_path: Path) -> None:
    from confluent_kafka import KafkaException

    consumer = _RebalancingConsumer([[message({"a": 1})]], 3)  # UNKNOWN_TOPIC_OR_PART
    with pytest.raises(KafkaException):
        _runtime.consume_loop(
            consumer, lambda b: None, lambda: False, Heartbeat(tmp_path / "hb"),
            logging.getLogger("t"),
        )  # fmt: skip
    assert consumer.closed
