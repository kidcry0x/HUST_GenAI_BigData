"""Shared plumbing for worker services: bootstrap, stop signal, consumer loop."""

from __future__ import annotations

import logging
import signal
import threading
import time
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from functools import partial
from pathlib import Path
from typing import Any

from opentelemetry.trace import Tracer
from prometheus_client import start_http_server

from wikipulse.config import Settings, get_settings
from wikipulse.health import Heartbeat
from wikipulse.kafka import MessageLike
from wikipulse.logging import setup_logging
from wikipulse.telemetry import setup_tracing


class StopFlag:
    """Thread-safe stop flag, set by SIGTERM / SIGINT."""

    def __init__(self) -> None:
        self._event = threading.Event()

    def __call__(self) -> bool:
        return self._event.is_set()

    def set(self, *_: Any) -> None:
        """Request shutdown."""
        self._event.set()

    def install(self) -> StopFlag:
        """Install signal handlers (only possible in the main thread)."""
        if threading.current_thread() is threading.main_thread():
            signal.signal(signal.SIGTERM, self.set)
            signal.signal(signal.SIGINT, self.set)
        return self

    def wait(self, seconds: float) -> bool:
        """Sleep up to ``seconds``; return ``True`` if stop was requested."""
        return self._event.wait(seconds)


@dataclass
class Runtime:
    """Objects every worker needs."""

    settings: Settings
    log: logging.Logger
    tracer: Tracer
    stop: StopFlag
    heartbeat: Heartbeat

    def sleep(self, seconds: float) -> None:
        """Sleep interruptibly while keeping the heartbeat fresh."""
        end = time.monotonic() + seconds
        while not self.stop() and (remaining := end - time.monotonic()) > 0:
            self.heartbeat.beat()
            self.stop.wait(min(remaining, 5.0))
        self.heartbeat.beat()


def bootstrap(default_name: str, default_port: int, serve_metrics: bool = True) -> Runtime:
    """Configure logging, tracing, the ``/metrics`` endpoint and signal handling."""
    settings = get_settings()
    name = settings.service(default_name)
    log = setup_logging(name, settings.log_level)
    tracer = setup_tracing(name, settings.otlp_endpoint, settings.tracing_enabled)
    if serve_metrics:
        start_http_server(settings.port(default_port))
    heartbeat = Heartbeat(Path(settings.heartbeat_file))
    heartbeat.beat()
    log.info("service starting", extra={"metrics_port": settings.port(default_port)})
    return Runtime(settings, log, tracer, StopFlag().install(), heartbeat)


BatchHandler = Callable[[Sequence[MessageLike]], object]


def run_with_retries(
    func: Callable[[], object],
    log: logging.Logger,
    attempts: int = 5,
    base_delay: float = 1.0,
    sleep: Callable[[float], None] = time.sleep,
) -> None:
    """Call ``func`` with exponential backoff; re-raise after ``attempts`` failures."""
    for attempt in range(1, attempts + 1):
        try:
            func()
            return
        except Exception:
            if attempt == attempts:
                raise
            delay = min(base_delay * 2 ** (attempt - 1), 30.0)
            log.exception("batch failed, retrying", extra={"attempt": attempt, "delay": delay})
            sleep(delay)


# Commit errors that only mean "the group is rebalancing / this member's assignment changed".
# The batch was processed; its offsets are simply not stored, so the new owner of the partition
# re-reads it (at-least-once; every writer is idempotent on rev_id). Crashing instead made each
# KEDA scale-out a crash loop: every restart triggered a new rebalance, which failed the other
# replica's commit (experiment 4, ILLEGAL_GENERATION).
REBALANCE_COMMIT_ERRORS = frozenset(
    {
        22,  # ILLEGAL_GENERATION
        25,  # UNKNOWN_MEMBER_ID
        27,  # REBALANCE_IN_PROGRESS
        -168,  # _NO_OFFSET: nothing to commit
        -142,  # _ASSIGNMENT_LOST
    }
)


def commit_offsets(consumer: Any, log: logging.Logger) -> bool:
    """Synchronous commit that tolerates rebalances; returns ``True`` when committed.

    Any other commit error still raises (the process exits and is restarted).
    """
    try:
        consumer.commit(asynchronous=False)
    except Exception as exc:
        error: Any = exc.args[0] if exc.args else None  # confluent_kafka.KafkaError
        code = error.code() if hasattr(error, "code") else None
        if code not in REBALANCE_COMMIT_ERRORS:
            raise
        log.warning("commit skipped during rebalance", extra={"error": str(error)})
        return False
    return True


def consume_loop(
    consumer: Any,
    handle_batch: BatchHandler,
    should_stop: Callable[[], bool],
    heartbeat: Heartbeat,
    log: logging.Logger,
    batch_size: int = 500,
    poll_timeout: float = 1.0,
    on_tick: Callable[[], None] | None = None,
    commit: bool = True,
) -> None:
    """Poll batches, process them, then commit offsets (at-least-once).

    A batch that keeps failing raises after retries: the process exits, the
    orchestrator restarts it and Kafka redelivers the uncommitted messages.
    """
    try:
        while not should_stop():
            messages = consumer.consume(num_messages=batch_size, timeout=poll_timeout)
            heartbeat.beat()
            good = []
            for msg in messages or []:
                if msg.error() is not None:
                    log.warning("kafka message error", extra={"error": str(msg.error())})
                    continue
                good.append(msg)
            if good:
                run_with_retries(partial(handle_batch, good), log)
                if commit:
                    commit_offsets(consumer, log)
            if on_tick:
                on_tick()
    finally:
        consumer.close()
