from __future__ import annotations

from datetime import UTC, date, datetime, timedelta
from pathlib import Path

import pandas as pd
import pyarrow.fs as pafs
import pytest

from fakes import FakeConn
from wikipulse.features import FEATURE_COLUMNS
from wikipulse.schemas import BenchmarkScore, Label, Prediction
from wikipulse.storage import postgres, s3

NOW = datetime(2026, 12, 13, tzinfo=UTC)


@pytest.fixture
def fs(tmp_path: Path) -> pafs.FileSystem:
    return pafs.SubTreeFileSystem(str(tmp_path), pafs.LocalFileSystem())


def test_layout_paths() -> None:
    when = datetime(2026, 12, 13, 9, 30, tzinfo=UTC)
    path = s3.archive_path("wikipulse", "viwiki", when, part_id="abc")
    assert path == "wikipulse/archive/edits/wiki=viwiki/date=2026-12-13/part-09-abc.parquet"
    assert s3.dataset_paths("b", "id1")["manifest"] == "b/datasets/id1/manifest.json"
    assert s3.latest_dataset_pointer("b") == "b/datasets/latest.json"


def test_parquet_json_roundtrip(fs: pafs.FileSystem) -> None:
    frame = pd.DataFrame({"a": [1, 2], "b": ["x", "y"]})
    s3.write_parquet(fs, "b/x/t.parquet", frame)
    pd.testing.assert_frame_equal(s3.read_parquet(fs, "b/x/t.parquet"), frame)
    s3.write_json(fs, "b/x/m.json", {"k": 1})
    assert s3.read_json(fs, "b/x/m.json") == {"k": 1} and s3.exists(fs, "b/x/m.json")
    assert not s3.exists(fs, "b/missing")
    assert s3.frame_to_parquet_bytes(frame)[:4] == b"PAR1"


def test_list_archive_by_date_range(fs: pafs.FileSystem) -> None:
    for day in range(3):
        when = datetime(2026, 12, 10 + day, tzinfo=UTC)
        s3.write_parquet(fs, s3.archive_path("b", "enwiki", when), pd.DataFrame({"d": [day]}))
    files = s3.list_archive_files(
        fs, "b", date(2026, 12, 11), date(2026, 12, 12), ["enwiki", "viwiki"]
    )
    assert len(files) == 2
    assert s3.read_archive(fs, "b", date(2026, 12, 1), date(2026, 12, 2), ["enwiki"]).empty


def test_make_filesystem_parses_endpoint() -> None:
    fs = s3.make_filesystem("http://seaweedfs:8333", "k", "s")
    assert isinstance(fs, pafs.S3FileSystem)


def test_ddl_matches_spec() -> None:
    for table in ("predictions", "labels", "benchmark_scores", "digest_items"):
        assert f"CREATE TABLE IF NOT EXISTS {table}" in postgres.DDL
    assert "PRIMARY KEY (wiki, rev_id)" in postgres.DDL
    assert "predictions_event_time_idx" in postgres.DDL


def test_postgres_helpers_issue_expected_sql() -> None:
    conn = FakeConn()
    postgres.init_schema(conn)
    pred = Prediction(
        wiki="enwiki",
        rev_id=1,
        event_id="e",
        event_time=NOW,
        scored_at=NOW,
        score=0.5,
        predicted_label=False,
        source="rules",
        feature_set_version="v1",
        features=dict.fromkeys(FEATURE_COLUMNS, 0.0),
    )
    assert postgres.insert_predictions(conn, [pred]) == 1
    assert postgres.insert_predictions(conn, []) == 0
    label = Label(wiki="enwiki", rev_id=1, event_time=NOW, received_at=NOW)
    assert postgres.upsert_labels(conn, [label]) == 1 and postgres.upsert_labels(conn, []) == 0
    score = BenchmarkScore(wiki="enwiki", rev_id=1, probability=0.3, received_at=NOW)
    assert postgres.upsert_benchmark_scores(conn, [score]) == 1
    assert postgres.upsert_benchmark_scores(conn, []) == 0
    assert postgres.prediction_event_times(conn, []) == {}
    sqls = [sql for sql, _ in conn.executed]
    assert "CREATE TABLE" in sqls[0]
    assert "ON CONFLICT (wiki, rev_id) DO NOTHING" in sqls[1]
    row = conn.executed[1][1][0]
    assert row["features"].obj["bytes_delta"] == 0.0


def test_matured_window_parameters() -> None:
    conn = FakeConn()
    frame = postgres.fetch_matured_window(conn, 48, 24, now=NOW)
    sql, params = conn.executed[0]
    assert params["label_window"] == timedelta(hours=48) and params["window"] == timedelta(hours=24)
    assert params["sources"] == ["model"] and params["now"] == NOW
    assert "labeled_at <= p.event_time +" in sql
    assert frame.empty
    postgres.fetch_predictions(conn, NOW - timedelta(hours=6), NOW)
    postgres.fetch_labels(conn, NOW - timedelta(days=1), NOW)
    assert len(conn.executed) == 3
