"""Chronological replay -> feature table + labels -> time-based split.

Features are produced by replaying edits in event-time order through
:func:`wikipulse.features.compute_features` with an :class:`InMemoryWindowStore`
— the same code path the online scorer uses with Redis.
"""

from __future__ import annotations

import hashlib
import json
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from typing import Any

import pandas as pd

from wikipulse.features import (
    FEATURE_COLUMNS,
    FEATURE_SET_VERSION,
    InMemoryWindowStore,
    compute_features,
)
from wikipulse.logging import get_logger
from wikipulse.quality import validate_feature_table
from wikipulse.schemas import CleanEdit, utcnow

log = get_logger(__name__)

META_COLUMNS = ["wiki", "rev_id", "event_id", "event_time", "user_kind", "page_title"]
# Load tests re-publish real edits onto the clean topic with new ids and times, marked with this
# schema_uri prefix (scripts/experiments/k8s_replay.py). The archiver stores them like any edit;
# they must never reach a training set (copied features, no label).
SYNTHETIC_SCHEMA_PREFIX = "replay:"
LABEL_COLUMN = "y"


@dataclass
class DatasetBundle:
    """A built dataset: train / valid frames plus manifest."""

    train: pd.DataFrame
    valid: pd.DataFrame
    dataset_id: str
    manifest: dict[str, Any] = field(default_factory=dict)


def sort_edits(edits: Iterable[CleanEdit]) -> list[CleanEdit]:
    """Order by event time (ties by rc_id, rev_id) and drop duplicate revisions."""
    seen: set[tuple[str, int]] = set()
    ordered = []
    for edit in sorted(edits, key=lambda e: (e.event_time, e.rc_id, e.rev_id)):
        key = (edit.wiki, edit.rev_id)
        if key in seen:
            continue
        seen.add(key)
        ordered.append(edit)
    return ordered


def replay(edits: Iterable[CleanEdit]) -> pd.DataFrame:
    """Replay edits chronologically and return one row of features + metadata per edit."""
    store = InMemoryWindowStore()
    rows = []
    for edit in sort_edits(edits):
        row: dict[str, Any] = dict(compute_features(edit, store))
        row.update(
            wiki=edit.wiki,
            rev_id=edit.rev_id,
            event_id=edit.event_id,
            event_time=pd.Timestamp(edit.event_time),
            user_kind=edit.user_kind,
            page_title=edit.page_title,
        )
        rows.append(row)
    columns = FEATURE_COLUMNS + META_COLUMNS
    return pd.DataFrame(rows, columns=columns)


def attach_labels(frame: pd.DataFrame, labels: Mapping[tuple[str, int], int]) -> pd.DataFrame:
    """Add the ``y`` column; edits without a label entry are negatives."""
    out = frame.copy()
    out[LABEL_COLUMN] = [
        int(labels.get((w, int(r)), 0)) for w, r in zip(out["wiki"], out["rev_id"], strict=True)
    ]
    return out


def drop_warmup(frame: pd.DataFrame, hours: float) -> pd.DataFrame:
    """Drop the first ``hours`` of each wiki's replay, whose window features lack history.

    Per wiki, because sources cover different spans: the bootstrap fetch caps rows per
    wiki, so enwiki (~1 edit/s) spans hours while viwiki spans the full ``days``.
    """
    if frame.empty or hours <= 0:
        return frame
    offset = timedelta(seconds=round(hours * 3600))
    start = frame.groupby("wiki")["event_time"].transform("min") + offset
    return frame[frame["event_time"] >= start].reset_index(drop=True)


def time_split(
    frame: pd.DataFrame, valid_fraction: float = 0.2, by: str | None = "wiki"
) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Split by time: the latest ``valid_fraction`` of rows is validation, per ``by`` group.

    Splitting each wiki on its own keeps every wiki in the validation set (a global cut
    would leave it almost all enwiki and make the viwiki slice metrics meaningless). Within
    a wiki the split stays strictly chronological; features never cross wikis.
    """
    if by and by in frame.columns and frame[by].nunique() > 1:
        parts = [_time_split_one(group, valid_fraction) for _, group in frame.groupby(by)]
        train = pd.concat([p[0] for p in parts], ignore_index=True)
        valid = pd.concat([p[1] for p in parts], ignore_index=True)
        order = ["event_time", "rev_id"]
        return (
            train.sort_values(order, kind="stable").reset_index(drop=True),
            valid.sort_values(order, kind="stable").reset_index(drop=True),
        )
    return _time_split_one(frame, valid_fraction)


def _time_split_one(
    frame: pd.DataFrame, valid_fraction: float
) -> tuple[pd.DataFrame, pd.DataFrame]:
    ordered = frame.sort_values(["event_time", "rev_id"], kind="stable").reset_index(drop=True)
    if len(ordered) < 2:
        return ordered, ordered.iloc[0:0]
    cut = int(round(len(ordered) * (1.0 - valid_fraction)))
    cut = min(max(cut, 1), len(ordered) - 1)
    boundary = ordered["event_time"].iloc[cut]
    train = ordered[ordered["event_time"] < boundary]
    valid = ordered[ordered["event_time"] >= boundary]
    if train.empty:
        train, valid = ordered.iloc[:cut], ordered.iloc[cut:]
    return train.reset_index(drop=True), valid.reset_index(drop=True)


def content_hash(*frames: pd.DataFrame) -> str:
    """Deterministic content hash of feature tables (dataset id)."""
    digest = hashlib.sha256()
    for frame in frames:
        hashed = pd.util.hash_pandas_object(frame.reset_index(drop=True), index=False)
        digest.update(hashed.to_numpy().tobytes())
        digest.update(json.dumps(list(frame.columns)).encode())
    return digest.hexdigest()[:16]


def _range(frame: pd.DataFrame) -> list[str | None]:
    if frame.empty:
        return [None, None]
    return [frame["event_time"].min().isoformat(), frame["event_time"].max().isoformat()]


def _per_wiki(train: pd.DataFrame, valid: pd.DataFrame) -> dict[str, dict[str, Any]]:
    out: dict[str, dict[str, Any]] = {}
    for name, part in (("train", train), ("valid", valid)):
        if part.empty:
            continue
        for wiki, group in part.groupby("wiki"):
            out.setdefault(str(wiki), {})[name] = {
                "rows": len(group),
                "positives": int(group[LABEL_COLUMN].sum()),
                "time_range": _range(group),
            }
    return out


def build_dataset(
    edits: Sequence[CleanEdit],
    labels: Mapping[tuple[str, int], int],
    source: str,
    valid_fraction: float = 0.2,
    warmup_hours: float = 1.0,
    keep: Any = None,
    extra: Mapping[str, Any] | None = None,
) -> DatasetBundle:
    """Replay, label, validate (Pandera) and split; ``keep`` optionally filters rows."""
    frame = drop_warmup(attach_labels(replay(edits), labels), warmup_hours)
    if keep is not None and not frame.empty:
        frame = frame[keep(frame)].reset_index(drop=True)
    frame = validate_feature_table(frame)
    train, valid = time_split(frame, valid_fraction)
    dataset_id = content_hash(train, valid)
    manifest = {
        "dataset_id": dataset_id,
        "source": source,
        "created_at": utcnow().isoformat(),
        "feature_set_version": FEATURE_SET_VERSION,
        "feature_columns": FEATURE_COLUMNS,
        "rows": {"train": len(train), "valid": len(valid)},
        "positives": {
            "train": int(train[LABEL_COLUMN].sum()),
            "valid": int(valid[LABEL_COLUMN].sum()),
        },
        "time_range": {"train": _range(train), "valid": _range(valid)},
        "per_wiki": _per_wiki(train, valid),
        "wikis": sorted(frame["wiki"].unique().tolist()) if not frame.empty else [],
        "warmup_hours": warmup_hours,
        "valid_fraction": valid_fraction,
        **(dict(extra) if extra else {}),
    }
    log.info("dataset built", extra={"dataset_id": dataset_id, "rows": manifest["rows"]})
    return DatasetBundle(train=train, valid=valid, dataset_id=dataset_id, manifest=manifest)


# --------------------------------------------------------------------------- sources


def build_from_rc_api(
    wikis: Sequence[str],
    days: float,
    max_rows_per_wiki: int,
    user_agent: str,
    salt: str,
    label_window_hours: int = 48,
    warmup_hours: float = 1.0,
    requests_per_minute: float = 8.0,
    client: Any = None,
    sleep: Any = None,
) -> DatasetBundle:
    """Bootstrap dataset from the MediaWiki RC API (label = current ``mw-reverted`` tag)."""
    import time

    from wikipulse.training.rc_api import FetchConfig, fetch_edits

    edits: list[CleanEdit] = []
    labels: dict[tuple[str, int], int] = {}
    for wiki in wikis:
        cfg = FetchConfig(
            wiki=wiki,
            days=days,
            max_rows=max_rows_per_wiki,
            label_window_hours=label_window_hours,
            requests_per_minute=requests_per_minute,
        )
        wiki_edits, wiki_labels = fetch_edits(
            cfg, user_agent, salt, client=client, sleep=sleep or time.sleep
        )
        edits.extend(wiki_edits)
        labels.update(wiki_labels)
    return build_dataset(
        edits,
        labels,
        source="rc_api",
        warmup_hours=warmup_hours,
        extra={
            "label_definition": "rc_api: mw-reverted tag present at fetch time (edits older than "
            f"{label_window_hours} h)",
            "days": days,
        },
    )


def archive_labels(
    edits_frame: pd.DataFrame, labels_frame: pd.DataFrame, label_window_hours: int
) -> dict[tuple[str, int], int]:
    """``y = 1`` when a revert label arrived within the label window after the edit."""
    if labels_frame.empty or edits_frame.empty:
        return {}
    times = {
        (w, int(r)): t
        for w, r, t in zip(
            edits_frame["wiki"], edits_frame["rev_id"], edits_frame["event_time"], strict=True
        )
    }
    window = timedelta(hours=label_window_hours)
    result: dict[tuple[str, int], int] = {}
    for wiki, rev_id, reverted, labeled_at in labels_frame[
        ["wiki", "rev_id", "reverted", "labeled_at"]
    ].itertuples(index=False):
        key = (wiki, int(rev_id))
        event_time = times.get(key)
        if (
            event_time is not None
            and bool(reverted)
            and pd.Timestamp(labeled_at) <= pd.Timestamp(event_time) + window
        ):
            result[key] = 1
    return result


def build_from_archive(
    fs: Any,
    bucket: str,
    conn: Any,
    wikis: Sequence[str],
    days: float = 14.0,
    label_window_hours: int = 48,
    now: datetime | None = None,
    context_hours: float = 24.0,
) -> DatasetBundle:
    """Dataset from archived clean edits (S3) and stream labels (Postgres), matured edits only."""
    from wikipulse.storage import postgres, s3

    current = now or utcnow()
    matured_until = current - timedelta(hours=label_window_hours)
    start = matured_until - timedelta(days=days) - timedelta(hours=context_hours)
    raw = s3.read_archive(fs, bucket, start.date(), current.date(), wikis)
    edits = [] if raw.empty else [CleanEdit.model_validate(r) for r in raw.to_dict("records")]
    edits = [
        e
        for e in edits
        if start <= e.event_time <= current and not e.schema_uri.startswith(SYNTHETIC_SCHEMA_PREFIX)
    ]
    labels_frame = postgres.fetch_labels(conn, start, current)
    edits_frame = pd.DataFrame(
        {
            "wiki": [e.wiki for e in edits],
            "rev_id": [e.rev_id for e in edits],
            "event_time": [e.event_time for e in edits],
        }
    )
    labels = archive_labels(edits_frame, labels_frame, label_window_hours)
    cutoff = pd.Timestamp(matured_until)
    return build_dataset(
        edits,
        labels,
        source="archive",
        warmup_hours=context_hours,
        keep=lambda f: f["event_time"] <= cutoff,
        extra={
            "label_definition": f"stream: mw-reverted within {label_window_hours} h",
            "days": days,
        },
    )


# --------------------------------------------------------------------------- persistence


def save_dataset(bundle: DatasetBundle, fs: Any, bucket: str) -> dict[str, str]:
    """Write ``datasets/{id}/{train,valid}.parquet`` + ``manifest.json`` and the latest pointer."""
    from wikipulse.storage import s3

    paths = s3.dataset_paths(bucket, bundle.dataset_id)
    s3.write_parquet(fs, paths["train"], bundle.train)
    s3.write_parquet(fs, paths["valid"], bundle.valid)
    s3.write_json(fs, paths["manifest"], bundle.manifest)
    s3.write_json(fs, s3.latest_dataset_pointer(bucket), {"dataset_id": bundle.dataset_id})
    return paths


def load_dataset(fs: Any, bucket: str, dataset_id: str | None = None) -> DatasetBundle:
    """Load a saved dataset (the latest one when ``dataset_id`` is ``None``)."""
    from wikipulse.storage import s3

    if not dataset_id:
        dataset_id = str(s3.read_json(fs, s3.latest_dataset_pointer(bucket))["dataset_id"])
    paths = s3.dataset_paths(bucket, dataset_id)
    return DatasetBundle(
        train=s3.read_parquet(fs, paths["train"]),
        valid=s3.read_parquet(fs, paths["valid"]),
        dataset_id=dataset_id,
        manifest=s3.read_json(fs, paths["manifest"]),
    )
