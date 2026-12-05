"""PostgreSQL schema and queries (spec section 11) against a real server."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from typing import Any

import pytest

from wikipulse.features import FEATURE_COLUMNS
from wikipulse.schemas import BenchmarkScore, Label, Prediction
from wikipulse.services.label_joiner import LabelJoiner
from wikipulse.storage import postgres

pytestmark = pytest.mark.integration

NOW = datetime(2026, 12, 13, 12, 0, tzinfo=UTC)


def prediction(
    rev_id: int, event_time: datetime, score: float, wiki: str = "enwiki", source: str = "model"
) -> Prediction:
    return Prediction(
        wiki=wiki,
        rev_id=rev_id,
        event_id=f"e-{rev_id}",
        page_title="Page",
        event_time=event_time,
        scored_at=event_time + timedelta(seconds=1),
        score=score,
        predicted_label=score >= 0.5,
        threshold=0.5,
        source=source,
        model_name="wikipulse-revert-risk",
        model_version="1",
        feature_set_version="v1",
        features=dict.fromkeys(FEATURE_COLUMNS, 0.0),
        latency_ms=3.0,
        trace_id="ab" * 16,
    )


def label(rev_id: int, event_time: datetime, wiki: str = "enwiki") -> Label:
    return Label(wiki=wiki, rev_id=rev_id, event_time=event_time, received_at=event_time)


def test_schema_is_idempotent_and_matches_spec(pg_conn: Any) -> None:
    postgres.init_schema(pg_conn)
    with pg_conn.cursor() as cur:
        cur.execute("""SELECT table_name, column_name FROM information_schema.columns
                       WHERE table_schema = 'public' ORDER BY table_name, ordinal_position""")
        columns: dict[str, list[str]] = {}
        for table, column in cur.fetchall():
            columns.setdefault(table, []).append(column)
    assert columns["labels"] == ["wiki", "rev_id", "reverted", "tag", "labeled_at", "source"]
    assert columns["benchmark_scores"] == [
        "wiki",
        "rev_id",
        "model_name",
        "model_version",
        "probability",
        "received_at",
    ]
    assert columns["predictions"][:4] == ["wiki", "rev_id", "event_id", "page_title"]
    assert "features" in columns["predictions"] and "trace_id" in columns["predictions"]


def test_first_prediction_wins(pg_conn: Any) -> None:
    t = NOW - timedelta(hours=1)
    postgres.insert_predictions(pg_conn, [prediction(1, t, 0.9)])
    postgres.insert_predictions(pg_conn, [prediction(1, t, 0.1), prediction(2, t, 0.2)])
    frame = postgres.fetch_predictions(pg_conn, NOW - timedelta(days=1), NOW)
    assert dict(zip(frame["rev_id"], frame["score"], strict=True)) == {1: 0.9, 2: 0.2}
    assert set(frame["features"].iloc[0]) == set(FEATURE_COLUMNS)
    times = postgres.prediction_event_times(pg_conn, [("enwiki", 1), ("enwiki", 3)])
    assert list(times) == [("enwiki", 1)] and times[("enwiki", 1)] == t


def test_label_upsert_keeps_earliest_time(pg_conn: Any) -> None:
    late, early = NOW - timedelta(hours=1), NOW - timedelta(hours=5)
    postgres.upsert_labels(pg_conn, [label(7, late)])
    postgres.upsert_labels(pg_conn, [label(7, early)], source="backfill")
    frame = postgres.fetch_labels(pg_conn, NOW - timedelta(days=1), NOW)
    assert (
        len(frame) == 1 and frame["labeled_at"].iloc[0] == early and bool(frame["reverted"].iloc[0])
    )


def test_benchmark_upsert_overwrites(pg_conn: Any) -> None:
    for p in (0.2, 0.8):
        postgres.upsert_benchmark_scores(
            pg_conn,
            [
                BenchmarkScore(
                    wiki="enwiki",
                    rev_id=9,
                    model_name="revertrisk-language-agnostic",
                    model_version="3",
                    probability=p,
                    received_at=NOW,
                )
            ],
        )
    with pg_conn.cursor() as cur:
        cur.execute("SELECT probability FROM benchmark_scores WHERE rev_id = 9")
        assert cur.fetchall() == [(0.8,)]


def test_matured_window_semantics(pg_conn: Any) -> None:
    matured = NOW - timedelta(hours=60)  # older than the 48 h label window, inside the 24 h window
    postgres.insert_predictions(
        pg_conn,
        [
            prediction(10, matured, 0.9),  # reverted within 48 h -> y = 1
            prediction(11, matured, 0.8),  # reverted after 48 h -> y = 0
            prediction(12, matured, 0.1),  # never reverted -> y = 0
            prediction(13, matured, 0.4, source="rules"),  # fallback rows are excluded
            prediction(14, NOW - timedelta(hours=10), 0.9),  # not matured yet
            prediction(15, NOW - timedelta(hours=100), 0.9),  # outside the window
        ],
    )
    postgres.upsert_labels(
        pg_conn, [label(10, matured + timedelta(hours=2)), label(11, matured + timedelta(hours=50))]
    )
    postgres.upsert_benchmark_scores(
        pg_conn, [BenchmarkScore(wiki="enwiki", rev_id=10, probability=0.7, received_at=matured)]
    )
    frame = postgres.fetch_matured_window(pg_conn, label_window_hours=48, window_hours=24, now=NOW)
    rows = {int(r.rev_id): r for r in frame.itertuples()}
    assert set(rows) == {10, 11, 12}
    assert (bool(rows[10].y), bool(rows[11].y), bool(rows[12].y)) == (True, False, False)
    assert rows[10].benchmark_probability == pytest.approx(0.7)
    with_rules = postgres.fetch_matured_window(pg_conn, 48, 24, now=NOW, sources=("model", "rules"))
    assert set(with_rules["rev_id"]) == {10, 11, 12, 13}


def test_label_joiner_metrics_on_real_rows(pg_conn: Any) -> None:
    base = NOW - timedelta(hours=55)
    preds, labels = [], []
    for i in range(40):
        reverted = i % 4 == 0
        preds.append(
            prediction(100 + i, base + timedelta(minutes=i), 0.9 if reverted else 0.1 + i / 1000)
        )
        if reverted:
            labels.append(label(100 + i, base + timedelta(minutes=i, hours=1)))
    postgres.insert_predictions(pg_conn, preds)
    postgres.upsert_labels(pg_conn, labels)
    joiner = LabelJoiner(
        pg_conn, champion_pr_auc=lambda: 0.5, wikis=["enwiki", "viwiki"], clock=lambda: NOW
    )
    metrics = {m.wiki: m for m in joiner.compute_metrics()}
    assert metrics["enwiki"].window_size == 40 and metrics["enwiki"].positives == 10
    assert metrics["enwiki"].pr_auc == pytest.approx(1.0)
    assert metrics["enwiki"].pr_auc_ratio == pytest.approx(2.0)
    assert metrics["viwiki"].window_size == 0
