"""End-to-end checks against a running Docker Compose stack (``pytest -m e2e``).

Prerequisite: ``docker compose --profile core up -d`` (or ``full``) and, for the model path, a
registered ``champion``. Real fixture events are replayed into ``wiki.edits.raw`` with fresh ids
and timestamps; the test then waits until the stream scorer has written them to Postgres.

Endpoints default to the host ports published by docker-compose.yml and can be overridden with
``E2E_KAFKA_BOOTSTRAP``, ``E2E_POSTGRES_DSN``, ``E2E_MODEL_SERVER_URL``, ``E2E_RETRAIN_TRIGGER_URL``.
"""

from __future__ import annotations

import copy
import os
import random
import time
import uuid
from collections.abc import Iterator
from datetime import UTC, datetime
from typing import Any

import httpx
import pytest

from wikipulse.features import FEATURE_COLUMNS
from wikipulse.kafka import (
    TOPIC_EDITS_DLQ,
    TOPIC_EDITS_RAW,
    TOPIC_LABELS,
    JsonProducer,
    create_consumer,
    decode_value,
)
from wikipulse.schemas import Label, RawEnvelope

pytestmark = pytest.mark.e2e

KAFKA = os.environ.get("E2E_KAFKA_BOOTSTRAP", "localhost:9094")
POSTGRES = os.environ.get(
    "E2E_POSTGRES_DSN", "postgresql://wikipulse:wikipulse@localhost:5432/wikipulse"
)
MODEL_SERVER = os.environ.get("E2E_MODEL_SERVER_URL", "http://localhost:18000")
RETRAIN_TRIGGER = os.environ.get("E2E_RETRAIN_TRIGGER_URL", "http://localhost:18090")
WIKIS = {"enwiki", "viwiki"}
TIMEOUT_S = float(os.environ.get("E2E_TIMEOUT_SECONDS", "180"))


@pytest.fixture(scope="module")
def stack() -> None:
    """Skip unless the Compose stack answers."""
    try:
        httpx.get(f"{MODEL_SERVER}/health", timeout=5).raise_for_status()
    except httpx.HTTPError as exc:
        pytest.skip(f"Compose stack not reachable at {MODEL_SERVER}: {exc}")


@pytest.fixture(scope="module")
def pg(stack: None) -> Iterator[Any]:
    from wikipulse.storage import postgres

    conn = postgres.connect(POSTGRES)
    yield conn
    conn.close()


def fresh_events(events: list[dict[str, Any]], n: int = 10) -> list[dict[str, Any]]:
    """Scorable fixture events with new ids, revision ids and current timestamps."""
    base = random.randint(10**10, 2 * 10**10)
    now = datetime.now(UTC)
    out = []
    for i, event in enumerate(
        e
        for e in events
        if e["wiki"] in WIKIS
        and e["type"] in ("edit", "new")
        and e["namespace"] == 0
        and not e["bot"]
        and e.get("revision")
    ):
        if i >= n:
            break
        e = copy.deepcopy(event)
        e["meta"]["id"] = str(uuid.uuid4())
        e["meta"]["dt"] = now.isoformat().replace("+00:00", "Z")
        e["timestamp"] = int(now.timestamp())
        e["id"] = base + i
        e["revision"] = {"old": base + i - 1 if e["type"] == "edit" else None, "new": base + i}
        out.append(e)
    return out


def produce_raw(events: list[dict[str, Any]]) -> None:
    producer = JsonProducer.create(KAFKA, "e2e-test")
    for e in events:
        envelope = RawEnvelope(
            stream="recentchange", sse_id=None, received_at=datetime.now(UTC), data=e
        )
        producer.send(TOPIC_EDITS_RAW, envelope, key=f"{e['wiki']}|{e['title']}")
    producer.flush()


def wait_for_rows(
    conn: Any, sql: str, params: dict[str, Any], expected: int
) -> list[tuple[Any, ...]]:
    deadline = time.monotonic() + TIMEOUT_S
    rows: list[tuple[Any, ...]] = []
    while time.monotonic() < deadline:
        with conn.cursor() as cur:
            cur.execute(sql, params)
            rows = cur.fetchall()
        if len(rows) >= expected:
            return rows
        time.sleep(3)
    return rows


def test_model_server_contract(stack: None) -> None:
    if httpx.get(f"{MODEL_SERVER}/ready", timeout=5).status_code != 200:
        pytest.skip("model-server has no model loaded yet (train and promote a champion first)")
    assert httpx.get(f"{MODEL_SERVER}/model", timeout=5).json()["feature_set_version"] == "v1"
    body = {"wiki": "enwiki", "rev_id": 1, "features": dict.fromkeys(FEATURE_COLUMNS, 0.0)}
    scored = httpx.post(f"{MODEL_SERVER}/score", json=body, timeout=5).json()
    assert 0.0 <= scored["score"] <= 1.0
    missing = httpx.post(f"{MODEL_SERVER}/score", json={**body, "features": {}}, timeout=5)
    assert missing.status_code == 422
    assert "wikipulse_model_requests_total" in httpx.get(f"{MODEL_SERVER}/metrics", timeout=5).text


def test_replayed_edits_are_scored(pg: Any, recentchange_events: list[dict[str, Any]]) -> None:
    events = fresh_events(recentchange_events)
    assert events, "fixture has no scorable events"
    produce_raw(events)
    keys = {"wikis": [e["wiki"] for e in events], "rev_ids": [e["revision"]["new"] for e in events]}
    rows = wait_for_rows(
        pg,
        """
        SELECT source, feature_set_version, features, trace_id FROM predictions
        WHERE (wiki, rev_id) IN (SELECT * FROM unnest(%(wikis)s::text[], %(rev_ids)s::bigint[]))""",
        keys,
        len(events),
    )
    assert len(rows) == len(events)
    for source, fsv, features, _trace_id in rows:
        assert source in {"model", "liftwing", "rules"}
        assert fsv == "v1" and set(features) == set(FEATURE_COLUMNS)


def test_labels_reach_postgres(pg: Any) -> None:
    rev_id = random.randint(10**10, 2 * 10**10)
    now = datetime.now(UTC)
    producer = JsonProducer.create(KAFKA, "e2e-test")
    producer.send(
        TOPIC_LABELS,
        Label(wiki="enwiki", rev_id=rev_id, event_time=now, received_at=now),
        key=f"enwiki|{rev_id}",
    )
    producer.flush()
    rows = wait_for_rows(
        pg, "SELECT reverted FROM labels WHERE wiki = 'enwiki' AND rev_id = %(r)s", {"r": rev_id}, 1
    )
    assert rows == [(True,)]


def test_broken_event_goes_to_dlq(stack: None) -> None:
    from confluent_kafka import Producer

    marker = f"e2e-broken-{uuid.uuid4().hex}"
    consumer = create_consumer(
        KAFKA,
        f"e2e-dlq-{uuid.uuid4().hex[:8]}",
        [TOPIC_EDITS_DLQ],
        **{"auto.offset.reset": "latest"},
    )
    try:
        consumer.consume(num_messages=1, timeout=5.0)  # join the group before producing
        raw = Producer({"bootstrap.servers": KAFKA})
        raw.produce(TOPIC_EDITS_RAW, f'{{"truncated": "{marker}'.encode())
        raw.flush(10)
        deadline = time.monotonic() + 60
        found = False
        while time.monotonic() < deadline and not found:
            for msg in consumer.consume(num_messages=100, timeout=1.0):
                if msg.error() is None and marker in str(decode_value(msg).get("raw")):
                    found = True
    finally:
        consumer.close()
    assert found


def test_retrain_trigger_ignores_resolved_alerts(stack: None) -> None:
    try:
        httpx.get(f"{RETRAIN_TRIGGER}/health", timeout=5).raise_for_status()
    except httpx.HTTPError as exc:
        pytest.skip(f"retrain-trigger not reachable: {exc}")
    payload = {
        "version": "4",
        "groupKey": f"e2e-{uuid.uuid4().hex}",
        "status": "resolved",
        "receiver": "retrain",
        "groupLabels": {},
        "commonLabels": {},
        "commonAnnotations": {},
        "externalURL": "",
        "truncatedAlerts": 0,
        "alerts": [
            {
                "status": "resolved",
                "labels": {"alertname": "OnlinePrAucDrop", "action": "retrain"},
                "annotations": {},
                "startsAt": datetime.now(UTC).isoformat(),
                "endsAt": datetime.now(UTC).isoformat(),
                "generatorURL": "",
                "fingerprint": "e2e",
            }
        ],
    }
    response = httpx.post(f"{RETRAIN_TRIGGER}/alerts", json=payload, timeout=10)
    assert response.status_code == 200 and response.json()["result"] == "ignored"
