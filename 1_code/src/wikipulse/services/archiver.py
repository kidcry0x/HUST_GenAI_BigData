"""archiver: ``wiki.edits.clean`` -> Parquet on S3 (SeaweedFS).

Records are buffered per (wiki, event date, event hour) and flushed every 1000
records or 60 s to ``archive/edits/wiki={wiki}/date={YYYY-MM-DD}/part-{HH}-{uuid}.parquet``.
Offsets are committed only after a successful flush (at-least-once; the dataset
builder drops duplicates by ``event_id``).
"""

from __future__ import annotations

import time
from collections import defaultdict
from collections.abc import Callable, Sequence
from datetime import datetime
from typing import Any

import pandas as pd
import pyarrow.fs as pafs
from opentelemetry.trace import Tracer
from prometheus_client import Counter, Gauge

from wikipulse.kafka import TOPIC_EDITS_CLEAN, MessageLike, create_consumer
from wikipulse.logging import get_logger
from wikipulse.schemas import CleanEdit
from wikipulse.services._runtime import bootstrap, commit_offsets, consume_loop
from wikipulse.storage import s3

SERVICE = "archiver"
METRICS_PORT = 9107
GROUP_ID = "archiver"
FLUSH_RECORDS = 1000
FLUSH_SECONDS = 60.0

log = get_logger(__name__)

ARCHIVED = Counter("wikipulse_archived_records_total", "Records archived to S3", ["wiki"])
LAST_FLUSH = Gauge("wikipulse_archive_last_flush_unixtime", "Time of the last archive flush")

PartitionKey = tuple[str, datetime]


def edits_to_frame(edits: Sequence[CleanEdit]) -> pd.DataFrame:
    """Convert clean edits into an archive DataFrame (CleanEdit columns)."""
    return pd.DataFrame([e.model_dump() for e in edits])


class Archiver:
    """Buffers clean edits and writes Parquet parts."""

    def __init__(
        self,
        fs: pafs.FileSystem,
        bucket: str,
        tracer: Tracer,
        flush_records: int = FLUSH_RECORDS,
        flush_seconds: float = FLUSH_SECONDS,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self.fs = fs
        self.bucket = bucket
        self.tracer = tracer
        self.flush_records = flush_records
        self.flush_seconds = flush_seconds
        self.clock = clock
        self.buffers: dict[PartitionKey, list[CleanEdit]] = defaultdict(list)
        self.buffered = 0
        self._last_flush = clock()
        self.consumer: Any = None

    def add(self, message: MessageLike) -> None:
        """Buffer one clean edit."""
        try:
            edit = CleanEdit.model_validate_json(message.value() or b"")
        except ValueError as exc:
            log.error("unparseable clean edit", extra={"error": str(exc)})
            return
        hour = edit.event_time.replace(minute=0, second=0, microsecond=0)
        self.buffers[(edit.wiki, hour)].append(edit)
        self.buffered += 1

    def due(self) -> bool:
        """``True`` when the buffer is full or old enough."""
        if not self.buffered:
            return False
        return (
            self.buffered >= self.flush_records
            or self.clock() - self._last_flush >= self.flush_seconds
        )

    def flush(self) -> list[str]:
        """Write every buffered partition; returns the object paths written."""
        if not self.buffered:
            self._last_flush = self.clock()
            return []
        written = []
        with self.tracer.start_as_current_span("archive.flush") as span:
            for (wiki, hour), edits in sorted(self.buffers.items()):
                path = s3.archive_path(self.bucket, wiki, hour)
                s3.write_parquet(self.fs, path, edits_to_frame(edits))
                ARCHIVED.labels(wiki).inc(len(edits))
                written.append(path)
            span.set_attribute("records", self.buffered)
            span.set_attribute("files", len(written))
        log.info("archive flushed", extra={"records": self.buffered, "files": len(written)})
        self.buffers.clear()
        self.buffered = 0
        self._last_flush = self.clock()
        LAST_FLUSH.set(time.time())
        return written

    def handle_batch(self, messages: Sequence[MessageLike]) -> None:
        """Buffer a batch; flush and commit when due."""
        for message in messages:
            self.add(message)
        self.tick()

    def tick(self) -> None:
        """Flush (and commit offsets) when due."""
        if self.due():
            self.flush()
            if self.consumer is not None:
                commit_offsets(self.consumer, log)


def main() -> None:
    """Run the archiver service."""
    rt = bootstrap(SERVICE, METRICS_PORT)
    settings = rt.settings
    fs = s3.filesystem_from_settings(settings)
    archiver = Archiver(fs, settings.s3_bucket, rt.tracer)

    def on_revoke(consumer: Any, partitions: Any) -> None:
        """Flush and commit before partitions move to another replica (or on close)."""
        if archiver.buffered:
            archiver.flush()
            try:
                consumer.commit(asynchronous=False)
            except Exception as exc:  # noqa: BLE001 - nothing to commit
                rt.log.warning("commit on revoke failed", extra={"error": str(exc)})

    consumer = create_consumer(
        settings.kafka_bootstrap, GROUP_ID, [TOPIC_EDITS_CLEAN], on_revoke=on_revoke
    )
    archiver.consumer = consumer
    consume_loop(
        consumer,
        archiver.handle_batch,
        rt.stop,
        rt.heartbeat,
        rt.log,
        on_tick=archiver.tick,
        commit=False,
    )
    rt.log.info("service stopped")


if __name__ == "__main__":
    main()
