"""Training table invariants: schema, value ranges, no temporal leakage, labels."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import pandas as pd
import pandera.errors
import pyarrow.fs as pafs
import pytest

from fakes import EditFactory, FakeConn, synthetic_stream
from wikipulse.features import FEATURE_COLUMNS
from wikipulse.normalize import from_rc_api, rc_api_is_reverted
from wikipulse.quality import validate_feature_table
from wikipulse.services.archiver import edits_to_frame
from wikipulse.storage import s3
from wikipulse.training import dataset

NOW = datetime(2026, 12, 13, tzinfo=UTC)


@pytest.fixture(scope="module")
def bundle() -> dataset.DatasetBundle:
    edits, labels = synthetic_stream(n=1500, seed=11, hours=48)
    return dataset.build_dataset(edits, labels, source="synthetic", warmup_hours=1.0)


def test_schema_and_ranges(bundle: dataset.DatasetBundle) -> None:
    for frame in (bundle.train, bundle.valid):
        validate_feature_table(frame)
        assert frame[FEATURE_COLUMNS].isna().sum().sum() == 0
        assert set(frame["y"].unique()) <= {0, 1}


def test_no_temporal_leakage(bundle: dataset.DatasetBundle) -> None:
    # Chronological within each wiki (the split is per wiki; features never cross wikis).
    for wiki in bundle.valid["wiki"].unique():
        train = bundle.train.loc[bundle.train["wiki"] == wiki, "event_time"]
        valid = bundle.valid.loc[bundle.valid["wiki"] == wiki, "event_time"]
        assert train.max() < valid.min()
    assert not set(zip(bundle.train.wiki, bundle.train.rev_id, strict=True)) & set(
        zip(bundle.valid.wiki, bundle.valid.rev_id, strict=True)
    )
    total = len(bundle.train) + len(bundle.valid)
    assert 0.15 <= len(bundle.valid) / total <= 0.25


def test_positive_rate_and_manifest(bundle: dataset.DatasetBundle) -> None:
    rate = bundle.train["y"].mean()
    assert 0.02 < rate < 0.6
    m = bundle.manifest
    assert m["dataset_id"] == bundle.dataset_id and m["feature_set_version"] == "v1"
    assert m["rows"]["train"] == len(bundle.train) and m["feature_columns"] == FEATURE_COLUMNS


def test_dataset_id_is_deterministic() -> None:
    edits, labels = synthetic_stream(n=300, seed=5)
    a = dataset.build_dataset(edits, labels, source="s")
    b = dataset.build_dataset(list(reversed(edits)), labels, source="s")
    assert a.dataset_id == b.dataset_id
    c = dataset.build_dataset(edits, {k: 1 - v for k, v in labels.items()}, source="s")
    assert c.dataset_id != a.dataset_id


def test_replay_dedups_and_orders(make_edit: EditFactory) -> None:
    e1, e2 = make_edit(user="A", minutes=5), make_edit(user="A", minutes=1)
    frame = dataset.replay([e1, e2, e1])
    assert list(frame["rev_id"]) == [e2.rev_id, e1.rev_id]
    assert frame.iloc[1]["user_edits_1h"] == 1


def test_warmup_drop(make_edit: EditFactory) -> None:
    frame = dataset.replay([make_edit(minutes=m) for m in (0, 30, 61, 120)])
    assert len(dataset.drop_warmup(frame, 1.0)) == 2
    assert len(dataset.drop_warmup(frame, 0)) == 4


def test_rc_api_fixture_builds_a_valid_table(rc_api_rows: list[dict[str, Any]]) -> None:
    edits = [from_rc_api(r["item"], r["wiki"], NOW, "salt") for r in rc_api_rows]
    labels = {
        (r["wiki"], r["item"]["revid"]): int(rc_api_is_reverted(r["item"])) for r in rc_api_rows
    }
    built = dataset.build_dataset(edits, labels, source="rc_api", warmup_hours=0)
    assert len(built.train) + len(built.valid) == len({(e.wiki, e.rev_id) for e in edits})
    assert built.train["y"].sum() + built.valid["y"].sum() == sum(labels.values())


def test_pandera_rejects_bad_tables(bundle: dataset.DatasetBundle) -> None:
    bad = bundle.train.copy()
    bad.loc[0, "hour_utc"] = 25
    bad.loc[1, "is_anonymous"] = 0.5
    with pytest.raises(pandera.errors.SchemaErrors):
        validate_feature_table(bad)
    dup = pd.concat([bundle.train.head(2), bundle.train.head(1)])
    with pytest.raises(pandera.errors.SchemaErrors):
        validate_feature_table(dup)


def test_archive_label_window(make_edit: EditFactory) -> None:
    e1, e2, e3 = make_edit(minutes=0), make_edit(minutes=0), make_edit(minutes=0)
    edits = pd.DataFrame(
        {
            "wiki": ["enwiki"] * 3,
            "rev_id": [e1.rev_id, e2.rev_id, e3.rev_id],
            "event_time": [e1.event_time] * 3,
        }
    )
    labels = pd.DataFrame(
        {
            "wiki": ["enwiki"] * 3,
            "rev_id": [e1.rev_id, e2.rev_id, e3.rev_id],
            "reverted": [True, True, False],
            "labeled_at": [
                e1.event_time + timedelta(hours=2),
                e1.event_time + timedelta(hours=49),
                e1.event_time + timedelta(hours=1),
            ],
        }
    )
    assert dataset.archive_labels(edits, labels, 48) == {("enwiki", e1.rev_id): 1}
    assert dataset.archive_labels(edits, labels.iloc[0:0], 48) == {}


def test_save_load_roundtrip(bundle: dataset.DatasetBundle, tmp_path: Path) -> None:
    fs = pafs.SubTreeFileSystem(str(tmp_path), pafs.LocalFileSystem())
    paths = dataset.save_dataset(bundle, fs, "bucket")
    assert paths["train"].endswith(f"datasets/{bundle.dataset_id}/train.parquet")
    loaded = dataset.load_dataset(fs, "bucket")
    assert loaded.dataset_id == bundle.dataset_id
    pd.testing.assert_frame_equal(loaded.valid, bundle.valid, check_dtype=False)
    assert dataset.content_hash(loaded.train, loaded.valid) == bundle.dataset_id


def test_build_from_archive(tmp_path: Path) -> None:
    fs = pafs.SubTreeFileSystem(str(tmp_path), pafs.LocalFileSystem())
    edits, labels = synthetic_stream(n=800, seed=2, hours=96)
    # a load-test replay of 50 mid-stream edits (matured, past warm-up), archived like real edits
    replayed = [
        e.model_copy(update={"rev_id": 9_000_000_000 + i, "schema_uri": "replay:keda"})
        for i, e in enumerate(edits[300:350])
    ]
    for wiki in ("enwiki", "viwiki"):
        part = [e for e in edits + replayed if e.wiki == wiki]
        for day in sorted({e.event_time.date() for e in part}):
            day_edits = [e for e in part if e.event_time.date() == day]
            s3.write_parquet(
                fs,
                s3.archive_path("bucket", wiki, day_edits[0].event_time),
                edits_to_frame(day_edits),
            )
    positives = [e for e in edits if labels[(e.wiki, e.rev_id)]]
    label_rows = [(e.wiki, e.rev_id, True, e.event_time + timedelta(hours=1)) for e in positives]
    conn = FakeConn({"FROM labels": (label_rows, ["wiki", "rev_id", "reverted", "labeled_at"])})
    now = max(e.event_time for e in edits) + timedelta(hours=1)
    built = dataset.build_from_archive(
        fs, "bucket", conn, ["enwiki", "viwiki"], days=14, now=now, context_hours=6
    )
    matured_until = now - timedelta(hours=48)
    assert built.valid["event_time"].max() <= pd.Timestamp(matured_until)
    assert built.manifest["source"] == "archive"
    assert built.train["y"].sum() > 0
    rev_ids = pd.concat([built.train["rev_id"], built.valid["rev_id"]])
    assert (rev_ids < 9_000_000_000).all()


def test_warmup_and_split_are_per_wiki(make_edit: EditFactory) -> None:
    """enwiki spans hours, viwiki days: each wiki gets its own warm-up and its own time cut."""
    vi = [make_edit(wiki="viwiki", minutes=m) for m in range(0, 14 * 24 * 60, 120)]  # 14 days
    en = [make_edit(wiki="enwiki", minutes=13 * 24 * 60 + m) for m in range(0, 600, 3)]  # 10 h
    frame = dataset.replay(vi + en)
    warm = dataset.drop_warmup(frame, 1.0)
    for wiki in ("enwiki", "viwiki"):
        first = frame.loc[frame["wiki"] == wiki, "event_time"].min()
        kept = warm.loc[warm["wiki"] == wiki, "event_time"]
        assert kept.min() >= first + pd.Timedelta(hours=1)

    train, valid = dataset.time_split(warm, 0.2)
    assert len(train) + len(valid) == len(warm)
    for wiki in ("enwiki", "viwiki"):
        t, v = train[train["wiki"] == wiki], valid[valid["wiki"] == wiki]
        share = len(v) / (len(t) + len(v))
        assert 0.15 <= share <= 0.25  # every wiki keeps ~20 % for validation
        assert t["event_time"].max() < v["event_time"].min()  # chronological within a wiki

    g_train, g_valid = dataset.time_split(warm, 0.2, by=None)  # old global cut
    assert (g_valid["wiki"] == "viwiki").sum() < (valid["wiki"] == "viwiki").sum()
