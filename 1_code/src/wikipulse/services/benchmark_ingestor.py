"""benchmark-ingestor: SSE ``mediawiki.page_revert_risk_prediction_change.v1`` -> Postgres.

Stores Wikimedia's own revert-risk probability per revision in ``benchmark_scores``
so that label-joiner can compare our online PR-AUC with theirs on the same window.
"""

from __future__ import annotations

from collections.abc import Callable
from datetime import datetime
from typing import Any

from opentelemetry.trace import Tracer
from prometheus_client import Counter

from wikipulse.schemas import BenchmarkScore, utcnow
from wikipulse.services._ingest import StreamIngestor, make_sse_client
from wikipulse.services._runtime import bootstrap
from wikipulse.sse import RedisCursorStore, SSEClient
from wikipulse.storage import postgres

SERVICE = "benchmark-ingestor"
METRICS_PORT = 9103
STREAM = "mediawiki.page_revert_risk_prediction_change.v1"

BENCHMARK_SCORES = Counter("wikipulse_benchmark_scores_total", "Benchmark scores stored", ["wiki"])


def score_from_event(
    data: Any, wikis: frozenset[str], received_at: datetime
) -> BenchmarkScore | None:
    """Extract ``probabilities.true`` for a tracked wiki, or ``None``."""
    if not isinstance(data, dict) or data.get("wiki_id") not in wikis:
        return None
    revision = data.get("revision") or {}
    prediction = data.get("predicted_classification") or {}
    probability = (prediction.get("probabilities") or {}).get("true")
    rev_id = revision.get("rev_id")
    if not isinstance(rev_id, int) or not isinstance(probability, int | float):
        return None
    return BenchmarkScore(
        wiki=str(data["wiki_id"]),
        rev_id=rev_id,
        model_name=prediction.get("model_name"),
        model_version=str(prediction["model_version"]) if prediction.get("model_version") else None,
        probability=float(probability),
        received_at=received_at,
    )


class BenchmarkIngestor(StreamIngestor):
    """Buffers benchmark scores and upserts them on each checkpoint."""

    metric_stream = STREAM

    def __init__(
        self,
        sse: SSEClient,
        conn: Any,
        tracer: Tracer,
        wikis: frozenset[str],
        clock: Callable[[], datetime] = utcnow,
        **kwargs: Any,
    ) -> None:
        super().__init__(sse, tracer, clock=clock, **kwargs)
        self.conn = conn
        self.wikis = wikis
        self.buffer: list[BenchmarkScore] = []

    def process(self, data: Any, sse_id: str | None, received_at: datetime) -> None:
        """Buffer one benchmark score."""
        score = score_from_event(data, self.wikis, received_at)
        if score is not None:
            self.buffer.append(score)

    def flush(self) -> None:
        """Upsert buffered scores."""
        if not self.buffer:
            return
        postgres.upsert_benchmark_scores(self.conn, self.buffer)
        for score in self.buffer:
            BENCHMARK_SCORES.labels(score.wiki).inc()
        self.buffer = []


def main() -> None:
    """Run the benchmark-ingestor service."""
    import redis

    rt = bootstrap(SERVICE, METRICS_PORT)
    settings = rt.settings
    conn = postgres.connect(settings.postgres_dsn)
    postgres.init_schema(conn)
    redis_client = redis.Redis.from_url(settings.redis_url)
    sse = make_sse_client(settings, STREAM, RedisCursorStore(redis_client), sleep=rt.sleep)
    BenchmarkIngestor(sse, conn, rt.tracer, frozenset(settings.wikis)).run(rt.stop, rt.heartbeat)
    rt.log.info("service stopped")


if __name__ == "__main__":
    main()
