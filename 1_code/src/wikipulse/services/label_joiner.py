"""label-joiner: ``wiki.labels`` -> Postgres ``labels``; online metrics every 5 minutes."""

from __future__ import annotations

import time
from collections.abc import Callable, Sequence
from datetime import datetime
from typing import Any

from prometheus_client import Counter, Gauge, Histogram

from wikipulse.kafka import TOPIC_LABELS, MessageLike, create_consumer
from wikipulse.logging import get_logger
from wikipulse.modeling import registry
from wikipulse.monitoring.online import OfflineReference, OnlineMetrics, compute_online_metrics
from wikipulse.schemas import Label, utcnow
from wikipulse.services._runtime import bootstrap, consume_loop
from wikipulse.storage import postgres

SERVICE = "label-joiner"
METRICS_PORT = 9106
GROUP_ID = "label-joiner"
METRICS_INTERVAL_SECONDS = 300
CHAMPION_CACHE_SECONDS = 600

log = get_logger(__name__)

LABELS_JOINED = Counter("wikipulse_labels_joined_total", "Labels matched to a prediction", ["wiki"])
LABEL_DELAY = Histogram(
    "wikipulse_label_delay_seconds",
    "Time from edit to revert label",
    buckets=(60, 300, 900, 1800, 3600, 3 * 3600, 6 * 3600, 12 * 3600, 24 * 3600, 48 * 3600),
)
ONLINE_PR_AUC = Gauge("wikipulse_online_pr_auc", "Online PR-AUC (matured window)", ["wiki"])
ONLINE_RATIO = Gauge(
    "wikipulse_online_pr_auc_ratio",
    "Online PR-AUC / offline PR-AUC of the versions that scored the window (same wiki)",
    ["wiki"],
)
ONLINE_REFERENCE = Gauge(
    "wikipulse_online_reference_pr_auc",
    "Offline PR-AUC the online ratio divides by (row-weighted over scoring versions)",
    ["wiki"],
)
ONLINE_PRECISION = Gauge("wikipulse_online_precision_at_k", "Online precision@k", ["wiki", "k"])
ONLINE_REVERT_RATE = Gauge("wikipulse_online_revert_rate", "Revert rate (matured window)", ["wiki"])
ONLINE_POSITIVE_RATE = Gauge(
    "wikipulse_online_predicted_positive_rate", "Predicted positive rate", ["wiki"]
)
ONLINE_BENCHMARK = Gauge(
    "wikipulse_online_benchmark_pr_auc", "Wikimedia revert-risk PR-AUC, same window", ["wiki"]
)
ONLINE_WINDOW = Gauge("wikipulse_online_window_size", "Matured predictions in window", ["wiki"])


def publish(metrics: Sequence[OnlineMetrics]) -> None:
    """Set the online gauges."""
    for m in metrics:
        ONLINE_PR_AUC.labels(m.wiki).set(m.pr_auc)
        ONLINE_RATIO.labels(m.wiki).set(m.pr_auc_ratio)
        ONLINE_REFERENCE.labels(m.wiki).set(m.reference_pr_auc)
        ONLINE_REVERT_RATE.labels(m.wiki).set(m.revert_rate)
        ONLINE_POSITIVE_RATE.labels(m.wiki).set(m.predicted_positive_rate)
        ONLINE_BENCHMARK.labels(m.wiki).set(m.benchmark_pr_auc)
        ONLINE_WINDOW.labels(m.wiki).set(m.window_size)
        for k, value in m.precision_at_k.items():
            ONLINE_PRECISION.labels(m.wiki, str(k)).set(value)


class ChampionPrAuc:
    """Caches the champion's offline ``pr_auc`` version tag from MLflow."""

    def __init__(
        self, fetch: Callable[[], float | None], ttl: float = CHAMPION_CACHE_SECONDS
    ) -> None:
        self.fetch = fetch
        self.ttl = ttl
        self._value: float | None = None
        self._at = -float("inf")

    def __call__(self) -> float | None:
        if time.monotonic() - self._at >= self.ttl:
            try:
                self._value = self.fetch()
            except Exception as exc:  # noqa: BLE001 - MLflow may be unavailable
                log.warning("champion pr_auc fetch failed", extra={"error": str(exc)})
            self._at = time.monotonic()
        return self._value


class VersionPrAuc:
    """Caches each model version's offline PR-AUC per wiki (versions never change)."""

    def __init__(self, fetch: Callable[[str], dict[str, float]]) -> None:
        self.fetch = fetch
        self._cache: dict[str, dict[str, float]] = {}

    def __call__(self, version: str, wiki: str) -> float | None:
        values = self._cache.get(version)
        if values is None:
            try:
                values = self.fetch(version)
            except Exception as exc:  # noqa: BLE001 - MLflow may be unavailable; retried next time
                log.warning(
                    "version pr_auc fetch failed", extra={"version": version, "error": str(exc)}
                )
                return None
            self._cache[version] = values
        return values.get(wiki, values.get(""))


class LabelJoiner:
    """Persists labels and periodically recomputes online metrics."""

    def __init__(
        self,
        conn: Any,
        champion_pr_auc: Callable[[], float | None],
        wikis: Sequence[str],
        label_window_hours: int = 48,
        window_hours: int = 24,
        interval: float = METRICS_INTERVAL_SECONDS,
        clock: Callable[[], datetime] = utcnow,
        offline_reference: OfflineReference | None = None,
    ) -> None:
        self.conn = conn
        self.champion_pr_auc = champion_pr_auc
        self.offline_reference = offline_reference
        self.wikis = list(wikis)
        self.label_window_hours = label_window_hours
        self.window_hours = window_hours
        self.interval = interval
        self.clock = clock
        self._last_metrics = -float("inf")

    @staticmethod
    def parse(messages: Sequence[MessageLike]) -> list[Label]:
        """Decode label messages, skipping malformed ones."""
        labels = []
        for message in messages:
            try:
                labels.append(Label.model_validate_json(message.value() or b""))
            except ValueError as exc:
                log.error("unparseable label", extra={"error": str(exc)})
        return labels

    def handle_batch(self, messages: Sequence[MessageLike]) -> list[Label]:
        """Upsert labels and record join metrics."""
        labels = self.parse(messages)
        postgres.upsert_labels(self.conn, labels)
        times = postgres.prediction_event_times(self.conn, [(lb.wiki, lb.rev_id) for lb in labels])
        for label in labels:
            event_time = times.get((label.wiki, label.rev_id))
            if event_time is None:
                continue
            LABELS_JOINED.labels(label.wiki).inc()
            LABEL_DELAY.observe(max((label.event_time - event_time).total_seconds(), 0.0))
        return labels

    def compute_metrics(self) -> list[OnlineMetrics]:
        """Compute and publish matured-window metrics now."""
        frame = postgres.fetch_matured_window(
            self.conn, self.label_window_hours, self.window_hours, now=self.clock()
        )
        metrics = compute_online_metrics(
            frame, self.champion_pr_auc(), wikis=self.wikis, offline=self.offline_reference
        )
        publish(metrics)
        versions = (
            frame["model_version"].astype("string").value_counts().to_dict()
            if len(frame) and "model_version" in frame.columns
            else {}
        )
        log.info(
            "online metrics",
            extra={
                "window": {m.wiki: m.window_size for m in metrics},
                "pr_auc": {m.wiki: m.pr_auc for m in metrics},
                "reference": {m.wiki: m.reference_pr_auc for m in metrics},
                "versions": {str(k): int(v) for k, v in versions.items()},
            },
        )
        return metrics

    def tick(self) -> None:
        """Recompute metrics when the interval has elapsed."""
        if time.monotonic() - self._last_metrics < self.interval:
            return
        self._last_metrics = time.monotonic()
        try:
            self.compute_metrics()
        except Exception:
            log.exception("online metrics failed")


def main() -> None:
    """Run the label-joiner service."""
    rt = bootstrap(SERVICE, METRICS_PORT)
    settings = rt.settings
    conn = postgres.connect(settings.postgres_dsn)
    postgres.init_schema(conn)
    registry.configure_mlflow(settings)
    client = registry.get_client(settings.mlflow_tracking_uri)
    champion = ChampionPrAuc(lambda: registry.offline_pr_auc(client, settings.model_name))
    by_version = VersionPrAuc(
        lambda version: registry.offline_pr_auc_by_wiki(client, settings.model_name, version)
    )
    joiner = LabelJoiner(
        conn,
        champion,
        settings.wikis,
        label_window_hours=settings.label_window_hours,
        window_hours=settings.online_window_hours,
        offline_reference=by_version,
    )
    consumer = create_consumer(settings.kafka_bootstrap, GROUP_ID, [TOPIC_LABELS])
    consume_loop(consumer, joiner.handle_batch, rt.stop, rt.heartbeat, rt.log, on_tick=joiner.tick)
    rt.log.info("service stopped")


if __name__ == "__main__":
    main()
