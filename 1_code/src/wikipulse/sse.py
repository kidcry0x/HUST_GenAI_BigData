"""Server-Sent Events client for Wikimedia EventStreams.

* parses ``id:`` / ``event:`` / ``data:`` lines (comments ``:`` are ignored);
* resumes with ``Last-Event-ID`` (cursor kept in Redis under ``sse:cursor:{stream}``);
* without a cursor and with ``backfill_since`` set, starts from ``?since=<ISO>``;
* reconnects with exponential backoff 1 s -> 60 s.
"""

from __future__ import annotations

import time
from collections.abc import Callable, Iterable, Iterator
from dataclasses import dataclass, field
from typing import Any, Protocol

import httpx

from wikipulse.logging import get_logger

log = get_logger(__name__)

STREAM_BASE_URL = "https://stream.wikimedia.org/v2/stream/"


@dataclass
class SSEEvent:
    """One dispatched SSE event."""

    data: str
    event: str = "message"
    id: str | None = None


def parse_sse_lines(lines: Iterable[str]) -> Iterator[SSEEvent]:
    """Parse SSE wire-format lines into events (dispatch on blank line)."""
    data: list[str] = []
    event_type = ""
    event_id: str | None = None
    for raw in lines:
        line = raw.rstrip("\r\n")
        if line == "":
            if data:
                yield SSEEvent(data="\n".join(data), event=event_type or "message", id=event_id)
            data, event_type, event_id = [], "", None
            continue
        if line.startswith(":"):
            continue
        name, _, value = line.partition(":")
        value = value[1:] if value.startswith(" ") else value
        if name == "data":
            data.append(value)
        elif name == "event":
            event_type = value
        elif name == "id":
            event_id = value
    if data:
        yield SSEEvent(data="\n".join(data), event=event_type or "message", id=event_id)


class CursorStore(Protocol):
    """Persists the last processed SSE id per stream."""

    def get(self, stream: str) -> str | None:
        """Return the saved cursor or ``None``."""
        ...

    def set(self, stream: str, cursor: str) -> None:
        """Save ``cursor`` for ``stream``."""
        ...


class RedisCursorStore:
    """Cursor store using the Redis key ``sse:cursor:{stream}`` (no expiry)."""

    def __init__(self, redis_client: Any) -> None:
        self.redis = redis_client

    def get(self, stream: str) -> str | None:
        """Return the saved cursor or ``None``."""
        value = self.redis.get(f"sse:cursor:{stream}")
        if value is None:
            return None
        return value.decode() if isinstance(value, bytes) else str(value)

    def set(self, stream: str, cursor: str) -> None:
        """Save ``cursor`` for ``stream``."""
        self.redis.set(f"sse:cursor:{stream}", cursor)


class MemoryCursorStore:
    """Process-local cursor store (tests)."""

    def __init__(self) -> None:
        self.values: dict[str, str] = {}

    def get(self, stream: str) -> str | None:
        """Return the saved cursor or ``None``."""
        return self.values.get(stream)

    def set(self, stream: str, cursor: str) -> None:
        """Save ``cursor`` for ``stream``."""
        self.values[stream] = cursor


@dataclass
class Backoff:
    """Exponential backoff with a cap (1, 2, 4, ... 60 s)."""

    initial: float = 1.0
    maximum: float = 60.0
    factor: float = 2.0
    current: float = field(init=False)

    def __post_init__(self) -> None:
        self.current = self.initial

    def next_delay(self) -> float:
        """Return the next delay and grow the backoff."""
        delay = self.current
        self.current = min(self.current * self.factor, self.maximum)
        return delay

    def reset(self) -> None:
        """Reset after a successful connection."""
        self.current = self.initial


class SSEClient:
    """Reconnecting SSE reader. Call :meth:`events` and persist cursors with :meth:`commit`."""

    def __init__(
        self,
        stream: str,
        user_agent: str,
        cursor_store: CursorStore,
        backfill_since: str = "",
        url: str | None = None,
        client: httpx.Client | None = None,
        sleep: Callable[[float], None] = time.sleep,
        backoff: Backoff | None = None,
        on_connect: Callable[[], None] | None = None,
        on_disconnect: Callable[[Exception | None], None] | None = None,
        read_timeout: float = 60.0,
    ) -> None:
        self.stream = stream
        self.url = url or STREAM_BASE_URL + stream
        self.user_agent = user_agent
        self.cursor_store = cursor_store
        self.backfill_since = backfill_since
        self.client = client or httpx.Client(
            timeout=httpx.Timeout(connect=10.0, read=read_timeout, write=10.0, pool=10.0)
        )
        self.sleep = sleep
        self.backoff = backoff or Backoff()
        self.on_connect = on_connect
        self.on_disconnect = on_disconnect
        self.last_event_id: str | None = cursor_store.get(stream)

    def request_args(self) -> tuple[dict[str, str], dict[str, str]]:
        """Return (headers, params) for the next connection attempt."""
        headers = {"User-Agent": self.user_agent, "Accept": "text/event-stream"}
        params: dict[str, str] = {}
        if self.last_event_id:
            headers["Last-Event-ID"] = self.last_event_id
        elif self.backfill_since:
            params["since"] = self.backfill_since
        return headers, params

    def commit(self, event_id: str | None = None) -> None:
        """Persist the last received (or given) SSE id as the resume cursor."""
        cursor = event_id or self.last_event_id
        if cursor:
            self.cursor_store.set(self.stream, cursor)

    def _connect_once(self) -> Iterator[SSEEvent]:
        headers, params = self.request_args()
        with self.client.stream("GET", self.url, headers=headers, params=params) as response:
            response.raise_for_status()
            if self.on_connect:
                self.on_connect()
            self.backoff.reset()
            for event in parse_sse_lines(response.iter_lines()):
                if event.id:
                    self.last_event_id = event.id
                yield event

    def events(self, should_stop: Callable[[], bool] = lambda: False) -> Iterator[SSEEvent]:
        """Yield events forever (until ``should_stop()``), reconnecting with backoff."""
        while not should_stop():
            error: Exception | None = None
            try:
                for event in self._connect_once():
                    yield event
                    if should_stop():
                        return
            except (httpx.HTTPError, OSError) as exc:
                error = exc
                log.warning(
                    "sse connection error", extra={"stream": self.stream, "error": str(exc)}
                )
            if self.on_disconnect:
                self.on_disconnect(error)
            if should_stop():
                return
            self.sleep(self.backoff.next_delay())
