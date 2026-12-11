"""Pod-side half of Experiment 4 (KEDA): replay real clean edits into ``wiki.edits.clean``.

Runs INSIDE the kind cluster (a throw-away pod on the app image, started by
``scripts/experiments/k8s_keda.py``), because the Strimzi Kafka is not reachable from Windows.

Each replayed message is a real edit from the Compose stream with three changes, so that it is
scored like a live edit and can be told apart afterwards:
  - ``rev_id`` = 9_000_000_000 + a running number (no collision with real edits, unique rows in
    ``predictions``),
  - ``event_time`` = ``received_at`` = the moment it is produced (event-to-score = queueing delay),
  - ``schema_uri`` = "replay:keda" (marker).

Prints one JSON line per event: phase changes and, every ``--sample`` seconds, the consumer lag of
the ``stream-scorer`` group (sum over partitions of high watermark - committed offset).

    python k8s_replay.py --file /tmp/edits.jsonl --rate 50 --duration 300 --start-seq 0
"""

from __future__ import annotations

import argparse
import json
import sys
import threading
import time
import uuid
from datetime import UTC, datetime

from confluent_kafka import Consumer, ConsumerGroupTopicPartitions, Producer, TopicPartition
from confluent_kafka.admin import AdminClient

REV_OFFSET = 9_000_000_000


def emit(kind: str, **fields: object) -> None:
    print(json.dumps({"t": time.time(), "kind": kind, **fields}), flush=True)


def lag_probe(bootstrap: str, group: str, topic: str):
    admin = AdminClient({"bootstrap.servers": bootstrap})
    probe = Consumer(
        {"bootstrap.servers": bootstrap, "group.id": "keda-lag-probe", "enable.auto.commit": False}
    )
    parts = sorted(probe.list_topics(topic, timeout=10).topics[topic].partitions)

    def lag() -> int:
        req = [ConsumerGroupTopicPartitions(group, [TopicPartition(topic, p) for p in parts])]
        res = admin.list_consumer_group_offsets(req)[group].result(timeout=10)
        committed = {tp.partition: tp.offset for tp in res.topic_partitions}
        total = 0
        for p in parts:
            _, high = probe.get_watermark_offsets(TopicPartition(topic, p), timeout=10)
            off = committed.get(p, -1)
            total += high - off if off >= 0 else high
        return total

    return lag


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--file", required=True)
    ap.add_argument("--rate", type=float, required=True, help="messages per second")
    ap.add_argument("--duration", type=float, default=300.0)
    ap.add_argument("--start-seq", type=int, default=0)
    ap.add_argument("--bootstrap", default="wikipulse-kafka-bootstrap:9092")
    ap.add_argument("--topic", default="wiki.edits.clean")
    ap.add_argument("--group", default="stream-scorer")
    ap.add_argument("--sample", type=float, default=2.0)
    ap.add_argument("--drain-lag", type=int, default=5, help="lag counted as drained")
    ap.add_argument("--drain-timeout", type=float, default=900.0)
    args = ap.parse_args()

    with open(args.file, encoding="utf-8") as fh:
        rows = [json.loads(line) for line in fh if line.strip()]
    lag = lag_probe(args.bootstrap, args.group, args.topic)
    stop = threading.Event()

    def sampler() -> None:
        while not stop.is_set():
            try:
                emit("lag", lag=lag())
            except Exception as exc:  # noqa: BLE001 - keep sampling
                emit("error", error=str(exc))
            stop.wait(args.sample)

    threading.Thread(target=sampler, daemon=True).start()
    producer = Producer({"bootstrap.servers": args.bootstrap, "linger.ms": 5, "acks": "all"})
    total = int(args.rate * args.duration)
    seq = args.start_seq
    emit("phase", phase="produce_start", rate=args.rate, messages=total, first_seq=seq)
    t0 = time.monotonic()
    for i in range(total):
        due = t0 + i / args.rate
        delay = due - time.monotonic()
        if delay > 0:
            time.sleep(delay)
        row = rows[(seq) % len(rows)]
        value = dict(row["value"])
        now = datetime.now(UTC).isoformat()
        value.update(
            rev_id=REV_OFFSET + seq,
            event_id=str(uuid.uuid4()),
            event_time=now,
            received_at=now,
            schema_uri="replay:keda",
        )
        key = row.get("key")
        producer.produce(
            args.topic,
            json.dumps(value).encode("utf-8"),
            key=key.encode("utf-8") if key else None,
        )
        producer.poll(0)
        seq += 1
    producer.flush(30)
    emit("phase", phase="produce_end", last_seq=seq - 1, seconds=time.monotonic() - t0)
    deadline = time.monotonic() + args.drain_timeout
    while time.monotonic() < deadline:
        current = lag()
        if current <= args.drain_lag:
            emit("phase", phase="drained", lag=current)
            break
        time.sleep(args.sample)
    else:
        emit("phase", phase="drain_timeout")
    stop.set()
    sys.exit(0)


if __name__ == "__main__":
    main()
