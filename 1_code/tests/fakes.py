"""Test doubles: Kafka messages / producer / consumer, a minimal Redis, synthetic edits."""

from __future__ import annotations

import contextlib
import json
import math
import random
from bisect import insort
from collections.abc import Iterable, Iterator
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from typing import Any

import httpx

from wikipulse.digest.llm import OllamaClient
from wikipulse.normalize import hash_user, user_kind
from wikipulse.schemas import CleanEdit

# --------------------------------------------------------------------------- Kafka


@dataclass
class FakeMessage:
    """Implements the parts of ``confluent_kafka.Message`` the services use."""

    _value: bytes | None
    _key: bytes | None = None
    _headers: list[tuple[str, bytes]] | None = None
    _topic: str = "topic"
    _error: Any = None
    _partition: int = 0
    _offset: int = 0

    def value(self) -> bytes | None:
        return self._value

    def key(self) -> bytes | None:
        return self._key

    def headers(self) -> list[tuple[str, bytes]] | None:
        return self._headers

    def error(self) -> Any:
        return self._error

    def topic(self) -> str:
        return self._topic

    def partition(self) -> int:
        return self._partition

    def offset(self) -> int:
        return self._offset


def message(
    value: Any, topic: str = "topic", headers: list[tuple[str, bytes]] | None = None
) -> FakeMessage:
    """Build a message from a dict / model / str / bytes value."""
    if hasattr(value, "model_dump_json"):
        raw = value.model_dump_json().encode()
    elif isinstance(value, bytes):
        raw = value
    elif isinstance(value, str):
        raw = value.encode()
    else:
        raw = json.dumps(value).encode()
    return FakeMessage(raw, _topic=topic, _headers=headers)


class FakeKafkaProducer:
    """Records ``produce`` calls like ``confluent_kafka.Producer``."""

    def __init__(self, fail_delivery: bool = False) -> None:
        self.messages: list[dict[str, Any]] = []
        self.fail_delivery = fail_delivery
        self.unreachable = False  # broker down: flush() times out with everything still queued
        self._callbacks: list[Any] = []

    def produce(
        self,
        topic: str,
        value: bytes,
        key: bytes | None = None,
        headers: list[tuple[str, bytes]] | None = None,
        on_delivery: Any = None,
    ) -> None:
        self.messages.append({"topic": topic, "value": value, "key": key, "headers": headers or []})
        if on_delivery:
            self._callbacks.append(on_delivery)

    def poll(self, timeout: float = 0) -> int:
        return 0

    def flush(self, timeout: float = 10.0) -> int:
        if self.unreachable:
            return len(self._callbacks)
        for cb in self._callbacks:
            cb("delivery failed" if self.fail_delivery else None, None)
        self._callbacks.clear()
        return 0

    def values(self, topic: str) -> list[Any]:
        return [json.loads(m["value"]) for m in self.messages if m["topic"] == topic]


class FakeConsumer:
    """Serves pre-loaded batches; records commits."""

    def __init__(self, batches: Iterable[list[FakeMessage]]) -> None:
        self.batches = list(batches)
        self.commits = 0
        self.closed = False

    def consume(self, num_messages: int = 1, timeout: float = 1.0) -> list[FakeMessage]:
        return self.batches.pop(0) if self.batches else []

    def commit(self, asynchronous: bool = True) -> None:
        self.commits += 1

    def close(self) -> None:
        self.closed = True


# --------------------------------------------------------------------------- Postgres


class FakeCursor:
    def __init__(self, conn: FakeConn) -> None:
        self.conn = conn
        self.description: Any = None
        self._rows: list[Any] = []

    def __enter__(self) -> FakeCursor:
        return self

    def __exit__(self, *exc: Any) -> None:
        return None

    def execute(self, sql: str, params: Any = None) -> None:
        self.conn.executed.append((sql, params))
        self._rows, columns = self.conn.respond(sql, params)
        self.description = [type("D", (), {"name": c})() for c in columns] if columns else None

    def executemany(self, sql: str, rows: list[Any]) -> None:
        self.conn.executed.append((sql, list(rows)))

    def fetchall(self) -> list[Any]:
        return self._rows


class FakeConn:
    def __init__(self, responses: dict[str, tuple[list[Any], list[str]]] | None = None) -> None:
        self.executed: list[tuple[str, Any]] = []
        self.responses = responses or {}

    def cursor(self) -> FakeCursor:
        return FakeCursor(self)

    @contextlib.contextmanager
    def transaction(self) -> Iterator[None]:
        self.transactions = getattr(self, "transactions", 0) + 1
        yield

    def respond(self, sql: str, params: Any) -> tuple[list[Any], list[str]]:
        for marker, response in self.responses.items():
            if marker in sql:
                return response
        return [], []


# --------------------------------------------------------------------------- Redis


def _bound(value: Any) -> tuple[float, bool]:
    """Parse a Redis score bound into (value, exclusive)."""
    if isinstance(value, bytes):
        value = value.decode()
    if isinstance(value, str):
        text = value.strip()
        exclusive = text.startswith("(")
        text = text[1:] if exclusive else text
        if text in ("-inf", "+inf", "inf"):
            return (-math.inf if text == "-inf" else math.inf), exclusive
        return float(text), exclusive
    return float(value), False


def _in_range(score: float, low: Any, high: Any) -> bool:
    lo, lo_ex = _bound(low)
    hi, hi_ex = _bound(high)
    above = score > lo if lo_ex else score >= lo
    below = score < hi if hi_ex else score <= hi
    return above and below


class FakeRedis:
    """In-memory subset of redis-py used by WikiPulse (strings, sorted sets, pipelines)."""

    def __init__(self) -> None:
        self.strings: dict[str, Any] = {}
        self.zsets: dict[str, dict[str, float]] = {}
        self.ttls: dict[str, int] = {}

    # strings
    def set(self, key: str, value: Any, nx: bool = False, ex: int | None = None) -> bool | None:
        if nx and key in self.strings:
            return None
        self.strings[key] = value if isinstance(value, bytes) else str(value).encode()
        if ex:
            self.ttls[key] = ex
        return True

    def get(self, key: str) -> bytes | None:
        return self.strings.get(key)

    # sorted sets
    def zadd(self, key: str, mapping: dict[str, float], gt: bool = False) -> int:
        zset = self.zsets.setdefault(key, {})
        added = 0
        for member, score in mapping.items():
            member = str(member)
            if member not in zset:
                added += 1
                zset[member] = float(score)
            elif not gt or float(score) > zset[member]:
                zset[member] = float(score)
        return added

    def zcount(self, key: str, low: Any, high: Any) -> int:
        return sum(1 for s in self.zsets.get(key, {}).values() if _in_range(s, low, high))

    def zrevrangebyscore(
        self,
        key: str,
        high: Any,
        low: Any,
        start: int | None = None,
        num: int | None = None,
        withscores: bool = False,
    ) -> list[Any]:
        items: list[tuple[float, str]] = []
        for member, score in self.zsets.get(key, {}).items():
            if _in_range(score, low, high):
                insort(items, (score, member))
        items.reverse()
        if start is not None and num is not None:
            items = items[start : start + num]
        if withscores:
            return [(m.encode(), s) for s, m in items]
        return [m.encode() for _, m in items]

    def zremrangebyscore(self, key: str, low: Any, high: Any) -> int:
        zset = self.zsets.get(key, {})
        stale = [m for m, s in zset.items() if _in_range(s, low, high)]
        for member in stale:
            del zset[member]
        return len(stale)

    def expire(self, key: str, seconds: int) -> bool:
        self.ttls[key] = seconds
        return True

    def pipeline(self, transaction: bool = True) -> FakePipeline:
        return FakePipeline(self)


class FakePipeline:
    """Queues FakeRedis calls and runs them on ``execute``."""

    def __init__(self, redis: FakeRedis) -> None:
        self.redis = redis
        self.calls: list[tuple[str, tuple[Any, ...], dict[str, Any]]] = []

    def __getattr__(self, name: str) -> Any:
        def queue(*args: Any, **kwargs: Any) -> FakePipeline:
            self.calls.append((name, args, kwargs))
            return self

        return queue

    def execute(self) -> list[Any]:
        results = [getattr(self.redis, name)(*args, **kwargs) for name, args, kwargs in self.calls]
        self.calls = []
        return results


# --------------------------------------------------------------------------- synthetic edits

T0 = datetime(2026, 12, 1, tzinfo=UTC)


@dataclass
class EditFactory:
    """Creates :class:`CleanEdit` objects with sensible defaults."""

    salt: str = "test-salt"
    counter: int = 0
    defaults: dict[str, Any] = field(default_factory=dict)

    def __call__(
        self, user: str = "Alice", page: str = "Page", minutes: float = 0.0, **overrides: Any
    ) -> CleanEdit:
        self.counter += 1
        wiki = overrides.pop("wiki", "enwiki")
        when = overrides.pop("event_time", T0 + timedelta(minutes=minutes))
        values: dict[str, Any] = {
            "event_id": f"evt-{self.counter}",
            "rc_id": 1000 + self.counter,
            "wiki": wiki,
            "rev_id": 5000 + self.counter,
            "rev_parent_id": 4000 + self.counter,
            "page_title": page,
            "namespace": 0,
            "edit_type": "edit",
            "user_hash": hash_user(user, wiki, self.salt),
            "user_kind": user_kind(user),
            "is_bot": False,
            "is_minor": False,
            "len_old": 1000,
            "len_new": 1100,
            "comment": "copyedit",
            "event_time": when,
            "received_at": when + timedelta(seconds=1),
            "schema_uri": "/mediawiki/recentchange/1.0.0",
        }
        values.update(self.defaults)
        values.update(overrides)
        return CleanEdit(**values)


def synthetic_stream(
    n: int = 2000, seed: int = 7, hours: float = 72.0
) -> tuple[list[CleanEdit], dict[tuple[str, int], int]]:
    """Edits + labels with a learnable signal: anonymous large removals without summary get reverted."""
    rng = random.Random(seed)
    make = EditFactory()
    edits: list[CleanEdit] = []
    labels: dict[tuple[str, int], int] = {}
    registered = [f"User_{i:04d}" for i in range(60)]
    pages = [f"Article {i}" for i in range(150)]
    for i in range(n):
        minutes = (i / n) * hours * 60 + rng.random()
        kind = rng.random()
        if kind < 0.2:
            user = f"192.0.2.{rng.randint(1, 250)}"
        elif kind < 0.35:
            user = f"~2026-{rng.randint(10000, 99999)}-{rng.randint(1, 99):02d}"
        else:
            user = rng.choice(registered)
        anonymous = kind < 0.35
        len_old = rng.randint(200, 40_000)
        if anonymous and rng.random() < 0.3 and len_old > 1_000:
            len_new = max(0, len_old - rng.randint(1_000, len_old))
        else:
            len_new = max(0, len_old + rng.randint(-300, 800))
        comment = (
            ""
            if (anonymous and rng.random() < 0.6) or rng.random() < 0.1
            else rng.choice(
                [
                    "/* History */ fix",
                    "copyedit",
                    "add source",
                    "typo",
                    "Undid revision 1 by User_0001",
                ]
            )
        )
        wiki = "viwiki" if rng.random() < 0.3 else "enwiki"
        edit = make(
            user=user,
            page=rng.choice(pages),
            minutes=minutes,
            wiki=wiki,
            len_old=len_old,
            len_new=len_new,
            comment=comment,
            edit_type="new" if rng.random() < 0.03 else "edit",
            is_minor=rng.random() < 0.1,
        )
        risk = 0.03
        removed = len_old - len_new
        if anonymous:
            risk += 0.15
        if removed > 1000:
            risk += 0.35 if anonymous else 0.1
        if comment == "":
            risk += 0.1
        if removed > 5000 and anonymous and comment == "":
            risk = 0.97
        edits.append(edit)
        labels[(edit.wiki, edit.rev_id)] = int(rng.random() < min(risk, 0.97))
    return edits, labels


# --------------------------------------------------------------------------- Ollama


class FakeOllama:
    """In-memory Ollama: answers per model, records requests."""

    def __init__(self, answers: dict[str, list[Any]], models: set[str] | None = None) -> None:
        self.answers = answers
        self.models = models if models is not None else set(answers)
        self.requests: list[dict[str, Any]] = []

    def handler(self, request: httpx.Request) -> httpx.Response:
        if request.url.path == "/api/tags":
            return httpx.Response(200, json={"models": [{"name": m} for m in self.models]})
        body = json.loads(request.content)
        self.requests.append(body)
        if body.get("keep_alive") == 0 and not body["messages"]:
            return httpx.Response(200, json={"done": True})
        answer = self.answers[body["model"]].pop(0)
        if isinstance(answer, int):
            return httpx.Response(answer, json={"error": "boom"})
        content = answer if isinstance(answer, str) else json.dumps(answer)
        return httpx.Response(
            200,
            json={
                "message": {"role": "assistant", "content": content},
                "prompt_eval_count": 100,
                "eval_count": 20,
                "total_duration": 2_000_000_000,
                "load_duration": 500_000_000,
            },
        )

    def client(self) -> OllamaClient:
        return OllamaClient("http://ollama:11434", client=httpx.Client(transport=self.transport))

    @property
    def transport(self) -> httpx.MockTransport:
        return httpx.MockTransport(self.handler)
