"""Parquet / JSON / HTML objects on S3 (SeaweedFS) via ``pyarrow.fs``.

Paths are ``{bucket}/{key}``. Any ``pyarrow.fs.FileSystem`` can be injected
(``LocalFileSystem`` in tests).
"""

from __future__ import annotations

import io
import json
import uuid
from collections.abc import Iterable
from datetime import date, datetime, timedelta
from typing import Any
from urllib.parse import urlparse

import pandas as pd
import pyarrow as pa
import pyarrow.fs as pafs
import pyarrow.parquet as pq

ARCHIVE_PREFIX = "archive/edits"
DATASETS_PREFIX = "datasets"
DRIFT_PREFIX = "reports/drift"
DIGEST_PREFIX = "digest"


def make_filesystem(endpoint: str, access_key: str, secret_key: str) -> pafs.FileSystem:
    """Create an S3 filesystem for an S3-compatible endpoint such as SeaweedFS."""
    parsed = urlparse(endpoint)
    return pafs.S3FileSystem(
        access_key=access_key,
        secret_key=secret_key,
        endpoint_override=parsed.netloc or parsed.path,
        scheme=parsed.scheme or "http",
        region="us-east-1",
        allow_bucket_creation=True,
    )


def filesystem_from_settings(settings: Any) -> pafs.FileSystem:
    """Create the S3 filesystem from :class:`wikipulse.config.Settings`."""
    return make_filesystem(
        settings.s3_endpoint, settings.aws_access_key_id, settings.aws_secret_access_key
    )


def _parent(path: str) -> str:
    return path.rsplit("/", 1)[0] if "/" in path else ""


def _ensure_dir(fs: pafs.FileSystem, path: str) -> None:
    parent = _parent(path)
    if parent and isinstance(fs, pafs.LocalFileSystem | pafs.SubTreeFileSystem):
        fs.create_dir(parent, recursive=True)


def write_parquet(fs: pafs.FileSystem, path: str, frame: pd.DataFrame | pa.Table) -> None:
    """Write a DataFrame / Table to ``path`` as Parquet."""
    table = (
        frame if isinstance(frame, pa.Table) else pa.Table.from_pandas(frame, preserve_index=False)
    )
    _ensure_dir(fs, path)
    with fs.open_output_stream(path) as out:
        pq.write_table(table, out, compression="zstd")


def read_parquet(fs: pafs.FileSystem, path: str) -> pd.DataFrame:
    """Read one Parquet object into a DataFrame."""
    with fs.open_input_file(path) as src:
        return pq.read_table(src).to_pandas()


def write_bytes(fs: pafs.FileSystem, path: str, data: bytes) -> None:
    """Write raw bytes to ``path``."""
    _ensure_dir(fs, path)
    with fs.open_output_stream(path) as out:
        out.write(data)


def read_bytes(fs: pafs.FileSystem, path: str) -> bytes:
    """Read raw bytes from ``path``."""
    with fs.open_input_stream(path) as src:
        return bytes(src.read())


def write_json(fs: pafs.FileSystem, path: str, payload: Any) -> None:
    """Write ``payload`` as pretty JSON."""
    write_bytes(fs, path, json.dumps(payload, indent=2, default=str).encode("utf-8"))


def read_json(fs: pafs.FileSystem, path: str) -> Any:
    """Read a JSON object."""
    return json.loads(read_bytes(fs, path).decode("utf-8"))


def exists(fs: pafs.FileSystem, path: str) -> bool:
    """Return ``True`` when ``path`` exists."""
    return fs.get_file_info(path).type != pafs.FileType.NotFound


# --------------------------------------------------------------------------- layout helpers


def archive_path(bucket: str, wiki: str, event_hour: datetime, part_id: str | None = None) -> str:
    """``archive/edits/wiki={wiki}/date={YYYY-MM-DD}/part-{HH}-{uuid}.parquet``."""
    part = part_id or uuid.uuid4().hex
    return (
        f"{bucket}/{ARCHIVE_PREFIX}/wiki={wiki}/date={event_hour:%Y-%m-%d}/"
        f"part-{event_hour:%H}-{part}.parquet"
    )


def dataset_paths(bucket: str, dataset_id: str) -> dict[str, str]:
    """Object paths of a training dataset."""
    base = f"{bucket}/{DATASETS_PREFIX}/{dataset_id}"
    return {
        "train": f"{base}/train.parquet",
        "valid": f"{base}/valid.parquet",
        "manifest": f"{base}/manifest.json",
    }


def latest_dataset_pointer(bucket: str) -> str:
    """Object holding the id of the most recently built dataset."""
    return f"{bucket}/{DATASETS_PREFIX}/latest.json"


def digest_path(bucket: str, window_end: datetime) -> str:
    """``digest/date={YYYY-MM-DD}/hour={HH}.json`` (hour = end of the digest window)."""
    return f"{bucket}/{DIGEST_PREFIX}/date={window_end:%Y-%m-%d}/hour={window_end:%H}.json"


def drift_report_path(bucket: str, when: datetime) -> str:
    """``reports/drift/{YYYY-MM-DD}/{HHMMSS}.html``."""
    return f"{bucket}/{DRIFT_PREFIX}/{when:%Y-%m-%d}/{when:%H%M%S}.html"


def _dates(start: date, end: date) -> Iterable[date]:
    day = start
    while day <= end:
        yield day
        day += timedelta(days=1)


def list_archive_files(
    fs: pafs.FileSystem, bucket: str, start: date, end: date, wikis: Iterable[str]
) -> list[str]:
    """List archive Parquet parts for ``wikis`` with ``start <= date <= end``."""
    files: list[str] = []
    for wiki in wikis:
        for day in _dates(start, end):
            prefix = f"{bucket}/{ARCHIVE_PREFIX}/wiki={wiki}/date={day:%Y-%m-%d}"
            selector = pafs.FileSelector(prefix, allow_not_found=True, recursive=False)
            files.extend(
                info.path
                for info in fs.get_file_info(selector)
                if info.type == pafs.FileType.File and info.path.endswith(".parquet")
            )
    return sorted(files)


def read_archive(
    fs: pafs.FileSystem, bucket: str, start: date, end: date, wikis: Iterable[str]
) -> pd.DataFrame:
    """Concatenate archived clean edits for a date range (may contain duplicates)."""
    frames = [read_parquet(fs, path) for path in list_archive_files(fs, bucket, start, end, wikis)]
    if not frames:
        return pd.DataFrame()
    return pd.concat(frames, ignore_index=True)


def frame_to_parquet_bytes(frame: pd.DataFrame) -> bytes:
    """Serialize a DataFrame to Parquet bytes (used for hashing / artifacts)."""
    buffer = io.BytesIO()
    pq.write_table(pa.Table.from_pandas(frame, preserve_index=False), buffer)
    return buffer.getvalue()
