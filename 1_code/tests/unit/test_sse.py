from __future__ import annotations

import httpx
import pytest

from wikipulse.sse import (
    Backoff,
    MemoryCursorStore,
    RedisCursorStore,
    SSEClient,
    SSEEvent,
    parse_sse_lines,
)

WIRE = """:ok

event: message
id: [{"topic":"a","offset":1}]
data: {"n": 1}

event: message
id: [{"topic":"a","offset":2}]
data: {"n":
data:  2}

: heartbeat comment
data: no-id

"""


def test_parse_sse_lines() -> None:
    events = list(parse_sse_lines(WIRE.splitlines()))
    assert events[0] == SSEEvent(data='{"n": 1}', event="message", id='[{"topic":"a","offset":1}]')
    assert events[1].data == '{"n":\n 2}'
    assert events[2] == SSEEvent(data="no-id", event="message", id=None)
    assert len(events) == 3


def test_parse_flushes_trailing_event_without_blank_line() -> None:
    assert [e.data for e in parse_sse_lines(["data: x"])] == ["x"]


def test_backoff_grows_to_cap_and_resets() -> None:
    b = Backoff()
    delays = [b.next_delay() for _ in range(8)]
    assert delays == [1, 2, 4, 8, 16, 32, 60, 60]
    b.reset()
    assert b.next_delay() == 1


def test_cursor_stores(fake_redis: object) -> None:
    mem = MemoryCursorStore()
    mem.set("s", "c1")
    assert mem.get("s") == "c1"
    red = RedisCursorStore(fake_redis)
    assert red.get("recentchange") is None
    red.set("recentchange", "c2")
    assert red.get("recentchange") == "c2"
    assert fake_redis.strings["sse:cursor:recentchange"] == b"c2"  # type: ignore[attr-defined]


def test_request_args_prefers_cursor_over_since() -> None:
    store = MemoryCursorStore()
    client = SSEClient(
        "recentchange",
        "UA",
        store,
        backfill_since="2026-12-01T00:00:00Z",
        client=httpx.Client(transport=httpx.MockTransport(lambda r: httpx.Response(200))),
    )
    headers, params = client.request_args()
    assert params == {"since": "2026-12-01T00:00:00Z"} and "Last-Event-ID" not in headers
    assert headers["User-Agent"] == "UA"
    store.set("recentchange", "cur")
    resumed = SSEClient(
        "recentchange",
        "UA",
        store,
        backfill_since="2026-12-01T00:00:00Z",
        client=httpx.Client(transport=httpx.MockTransport(lambda r: httpx.Response(200))),
    )
    headers, params = resumed.request_args()
    assert headers["Last-Event-ID"] == "cur" and params == {}


def test_reconnects_with_last_event_id_and_backoff() -> None:
    seen: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen.append(request)
        if len(seen) == 1:
            return httpx.Response(200, text='id: c1\ndata: {"a": 1}\n\n')
        if len(seen) == 2:
            return httpx.Response(503)
        return httpx.Response(200, text='id: c2\ndata: {"a": 2}\n\n')

    sleeps: list[float] = []
    connects: list[int] = []
    disconnects: list[object] = []
    store = MemoryCursorStore()
    client = SSEClient(
        "recentchange",
        "UA",
        store,
        url="https://example.test/stream",
        client=httpx.Client(transport=httpx.MockTransport(handler)),
        sleep=sleeps.append,
        on_connect=lambda: connects.append(1),
        on_disconnect=disconnects.append,
    )
    received: list[SSEEvent] = []
    for event in client.events(lambda: len(received) >= 2):
        received.append(event)
    assert [e.id for e in received] == ["c1", "c2"]
    assert "last-event-id" not in seen[0].headers
    assert seen[1].headers["last-event-id"] == "c1"
    assert seen[2].headers["last-event-id"] == "c1"
    assert sleeps == [1.0, 2.0]  # reset on connect, doubled after the failed attempt
    assert len(connects) == 2 and len(disconnects) == 2
    client.commit()
    assert store.get("recentchange") == "c2"


@pytest.mark.parametrize("stop_now", [True])
def test_events_stops_immediately(stop_now: bool) -> None:
    client = SSEClient(
        "s",
        "UA",
        MemoryCursorStore(),
        client=httpx.Client(transport=httpx.MockTransport(lambda r: httpx.Response(500))),
    )
    assert list(client.events(lambda: stop_now)) == []
