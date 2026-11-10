"""PostgreSQL schema (spec section 11) and query helpers (psycopg 3)."""

from __future__ import annotations

from collections.abc import Iterable, Sequence
from datetime import datetime, timedelta
from typing import Any

import pandas as pd

from wikipulse.schemas import BenchmarkScore, Label, Prediction, utcnow

DDL = """
CREATE TABLE IF NOT EXISTS predictions (
  wiki TEXT NOT NULL, rev_id BIGINT NOT NULL, event_id TEXT NOT NULL, page_title TEXT,
  event_time TIMESTAMPTZ NOT NULL, scored_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  score DOUBLE PRECISION NOT NULL, predicted_label BOOLEAN NOT NULL, threshold DOUBLE PRECISION,
  source TEXT NOT NULL, model_name TEXT, model_version TEXT, feature_set_version TEXT NOT NULL,
  features JSONB NOT NULL, latency_ms DOUBLE PRECISION, trace_id TEXT,
  PRIMARY KEY (wiki, rev_id));
CREATE INDEX IF NOT EXISTS predictions_event_time_idx ON predictions (event_time);

CREATE TABLE IF NOT EXISTS labels (
  wiki TEXT NOT NULL, rev_id BIGINT NOT NULL, reverted BOOLEAN NOT NULL, tag TEXT,
  labeled_at TIMESTAMPTZ NOT NULL DEFAULT now(), source TEXT NOT NULL DEFAULT 'stream',
  PRIMARY KEY (wiki, rev_id));

CREATE TABLE IF NOT EXISTS benchmark_scores (
  wiki TEXT NOT NULL, rev_id BIGINT NOT NULL, model_name TEXT, model_version TEXT,
  probability DOUBLE PRECISION NOT NULL, received_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  PRIMARY KEY (wiki, rev_id));

CREATE TABLE IF NOT EXISTS digest_items (
  window_end TIMESTAMPTZ NOT NULL, wiki TEXT NOT NULL, rank INT NOT NULL,
  page_title TEXT NOT NULL, url TEXT NOT NULL, edits INT NOT NULL, editors INT NOT NULL,
  ratio DOUBLE PRECISION, flagged INT, mean_risk DOUBLE PRECISION, summary TEXT NOT NULL,
  generated_by TEXT NOT NULL, category TEXT, fallback_reason TEXT, judge_score INT,
  writer_model TEXT, writer_prompt_version TEXT, created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  PRIMARY KEY (window_end, wiki, rank));
"""

UPSERT_DIGEST_ITEM = """
INSERT INTO digest_items (window_end, wiki, rank, page_title, url, edits, editors, ratio, flagged,
  mean_risk, summary, generated_by, category, fallback_reason, judge_score, writer_model,
  writer_prompt_version, created_at)
VALUES (%(window_end)s, %(wiki)s, %(rank)s, %(page_title)s, %(url)s, %(edits)s, %(editors)s,
  %(ratio)s, %(flagged)s, %(mean_risk)s, %(summary)s, %(generated_by)s, %(category)s,
  %(fallback_reason)s, %(judge_score)s, %(writer_model)s, %(writer_prompt_version)s,
  %(created_at)s)
ON CONFLICT (window_end, wiki, rank) DO UPDATE SET
  page_title = EXCLUDED.page_title, url = EXCLUDED.url, edits = EXCLUDED.edits,
  editors = EXCLUDED.editors, ratio = EXCLUDED.ratio, flagged = EXCLUDED.flagged,
  mean_risk = EXCLUDED.mean_risk, summary = EXCLUDED.summary,
  generated_by = EXCLUDED.generated_by, category = EXCLUDED.category,
  fallback_reason = EXCLUDED.fallback_reason, judge_score = EXCLUDED.judge_score,
  writer_model = EXCLUDED.writer_model, writer_prompt_version = EXCLUDED.writer_prompt_version,
  created_at = EXCLUDED.created_at
"""

DELETE_DIGEST_WINDOW = "DELETE FROM digest_items WHERE window_end = %(window_end)s"

PAGE_RISK = """
SELECT wiki, page_title, avg(score) AS mean_risk, sum(predicted_label::int) AS flagged
FROM predictions
WHERE event_time >= %(start)s AND event_time < %(end)s AND source = 'model'
GROUP BY wiki, page_title
"""

INSERT_PREDICTION = """
INSERT INTO predictions (wiki, rev_id, event_id, page_title, event_time, scored_at, score,
  predicted_label, threshold, source, model_name, model_version, feature_set_version, features,
  latency_ms, trace_id)
VALUES (%(wiki)s, %(rev_id)s, %(event_id)s, %(page_title)s, %(event_time)s, %(scored_at)s,
  %(score)s, %(predicted_label)s, %(threshold)s, %(source)s, %(model_name)s, %(model_version)s,
  %(feature_set_version)s, %(features)s, %(latency_ms)s, %(trace_id)s)
ON CONFLICT (wiki, rev_id) DO NOTHING
"""

UPSERT_LABEL = """
INSERT INTO labels (wiki, rev_id, reverted, tag, labeled_at, source)
VALUES (%(wiki)s, %(rev_id)s, %(reverted)s, %(tag)s, %(labeled_at)s, %(source)s)
ON CONFLICT (wiki, rev_id) DO UPDATE SET
  reverted = labels.reverted OR EXCLUDED.reverted,
  tag = COALESCE(labels.tag, EXCLUDED.tag),
  labeled_at = LEAST(labels.labeled_at, EXCLUDED.labeled_at)
"""

UPSERT_BENCHMARK = """
INSERT INTO benchmark_scores (wiki, rev_id, model_name, model_version, probability, received_at)
VALUES (%(wiki)s, %(rev_id)s, %(model_name)s, %(model_version)s, %(probability)s, %(received_at)s)
ON CONFLICT (wiki, rev_id) DO UPDATE SET
  model_name = EXCLUDED.model_name, model_version = EXCLUDED.model_version,
  probability = EXCLUDED.probability, received_at = EXCLUDED.received_at
"""

MATURED_WINDOW = """
SELECT p.wiki, p.rev_id, p.event_time, p.score, p.predicted_label, p.source, p.model_version,
       COALESCE(l.reverted AND l.labeled_at <= p.event_time + %(label_window)s, FALSE) AS y,
       b.probability AS benchmark_probability
FROM predictions p
LEFT JOIN labels l ON l.wiki = p.wiki AND l.rev_id = p.rev_id
LEFT JOIN benchmark_scores b ON b.wiki = p.wiki AND b.rev_id = p.rev_id
WHERE p.event_time <= %(now)s - %(label_window)s
  AND p.event_time > %(now)s - %(label_window)s - %(window)s
  AND p.source = ANY(%(sources)s)
"""

PREDICTIONS_RANGE = """
SELECT wiki, rev_id, event_time, score, source, model_version, features
FROM predictions WHERE event_time > %(start)s AND event_time <= %(end)s
ORDER BY event_time
"""

LABELS_RANGE = """
SELECT wiki, rev_id, reverted, labeled_at FROM labels
WHERE labeled_at > %(start)s AND labeled_at <= %(end)s
"""

PREDICTION_TIMES = """
SELECT wiki, rev_id, event_time FROM predictions
WHERE (wiki, rev_id) IN (SELECT * FROM unnest(%(wikis)s::text[], %(rev_ids)s::bigint[]))
"""


def connect(dsn: str) -> Any:
    """Open an autocommit psycopg connection."""
    import psycopg

    return psycopg.connect(dsn, autocommit=True)


def init_schema(conn: Any) -> None:
    """Create tables and indexes if they do not exist (idempotent)."""
    with conn.cursor() as cur:
        cur.execute(DDL)


def _prediction_row(pred: Prediction) -> dict[str, Any]:
    from psycopg.types.json import Jsonb

    row = pred.model_dump()
    row["features"] = Jsonb(pred.features)
    return row


def insert_predictions(conn: Any, predictions: Sequence[Prediction]) -> int:
    """Insert predictions; existing ``(wiki, rev_id)`` rows are kept (first score wins)."""
    if not predictions:
        return 0
    with conn.cursor() as cur:
        cur.executemany(INSERT_PREDICTION, [_prediction_row(p) for p in predictions])
    return len(predictions)


def upsert_labels(conn: Any, labels: Sequence[Label], source: str = "stream") -> int:
    """Upsert labels; ``labeled_at`` is the tag-change time and keeps the earliest value."""
    if not labels:
        return 0
    rows = [
        {
            "wiki": lb.wiki,
            "rev_id": lb.rev_id,
            "reverted": lb.reverted,
            "tag": lb.tag,
            "labeled_at": lb.event_time,
            "source": source,
        }
        for lb in labels
    ]
    with conn.cursor() as cur:
        cur.executemany(UPSERT_LABEL, rows)
    return len(rows)


def upsert_benchmark_scores(conn: Any, scores: Sequence[BenchmarkScore]) -> int:
    """Upsert Wikimedia benchmark scores."""
    if not scores:
        return 0
    with conn.cursor() as cur:
        cur.executemany(UPSERT_BENCHMARK, [s.model_dump() for s in scores])
    return len(scores)


def prediction_event_times(
    conn: Any, keys: Iterable[tuple[str, int]]
) -> dict[tuple[str, int], datetime]:
    """Return ``event_time`` of existing predictions for ``(wiki, rev_id)`` keys."""
    key_list = list(keys)
    if not key_list:
        return {}
    params = {"wikis": [k[0] for k in key_list], "rev_ids": [k[1] for k in key_list]}
    with conn.cursor() as cur:
        cur.execute(PREDICTION_TIMES, params)
        return {(row[0], int(row[1])): row[2] for row in cur.fetchall()}


def _frame(cur: Any) -> pd.DataFrame:
    columns = [d.name for d in cur.description] if cur.description else []
    return pd.DataFrame(cur.fetchall(), columns=columns)


def fetch_matured_window(
    conn: Any,
    label_window_hours: int,
    window_hours: int,
    now: datetime | None = None,
    sources: Sequence[str] = ("model",),
) -> pd.DataFrame:
    """Predictions whose label window has passed, with ``y`` (spec section 11) and benchmark."""
    params = {
        "now": now or utcnow(),
        "label_window": timedelta(hours=label_window_hours),
        "window": timedelta(hours=window_hours),
        "sources": list(sources),
    }
    with conn.cursor() as cur:
        cur.execute(MATURED_WINDOW, params)
        return _frame(cur)


def fetch_predictions(conn: Any, start: datetime, end: datetime) -> pd.DataFrame:
    """Predictions with ``start < event_time <= end`` (``features`` as dicts)."""
    with conn.cursor() as cur:
        cur.execute(PREDICTIONS_RANGE, {"start": start, "end": end})
        return _frame(cur)


def replace_digest_items(conn: Any, window_end: datetime, rows: Sequence[dict[str, Any]]) -> int:
    """Replace the digest rows of one window (a rerun of the same hour overwrites it)."""
    with conn.transaction(), conn.cursor() as cur:
        cur.execute(DELETE_DIGEST_WINDOW, {"window_end": window_end})
        if rows:
            cur.executemany(UPSERT_DIGEST_ITEM, list(rows))
    return len(rows)


def fetch_page_risk(
    conn: Any, start: datetime, end: datetime
) -> dict[tuple[str, str], dict[str, float]]:
    """Mean revert-risk score and flagged count per ``(wiki, page_title)`` in a window."""
    with conn.cursor() as cur:
        cur.execute(PAGE_RISK, {"start": start, "end": end})
        return {
            (str(w), str(t)): {"mean_risk": float(m), "flagged": float(f)}
            for w, t, m, f in cur.fetchall()
        }


def fetch_labels(conn: Any, start: datetime, end: datetime) -> pd.DataFrame:
    """Labels with ``start < labeled_at <= end``."""
    with conn.cursor() as cur:
        cur.execute(LABELS_RANGE, {"start": start, "end": end})
        return _frame(cur)
