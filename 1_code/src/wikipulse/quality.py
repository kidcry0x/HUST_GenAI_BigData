"""Data-quality rules: event validation (validator service), dedup, batch table schema."""

from __future__ import annotations

import json
import re
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Any, Literal, Protocol

import pandas as pd
import pandera.pandas as pa
from pydantic import ValidationError

from wikipulse.features import BINARY_COLUMNS, FEATURE_COLUMNS, MAX_GAP_SECONDS
from wikipulse.normalize import from_stream
from wikipulse.schemas import CleanEdit, DLQRecord, RawEnvelope, RecentChangeEvent, utcnow

Outcome = Literal["valid", "filtered", "invalid", "duplicate"]

ALLOWED_TYPES = frozenset({"edit", "new"})
SUPPORTED_SCHEMA_MAJOR = 1
MAX_FUTURE = timedelta(minutes=5)
DEDUP_TTL_SECONDS = 86400
# Size limits (oversized-record test, 16/12/2026). Real raw records are small: median 1.4 KB, the
# largest of 30,427 sampled was 2.8 KB. Kafka refuses messages above about 1 MB, so a record near
# that size used to make the DLQ copy (raw + error, JSON-escaped) too large to produce: the whole
# batch failed and Kafka redelivered it after every restart (a poison pill).
MAX_RAW_BYTES = 64 * 1024
DLQ_RAW_MAX_BYTES = 64 * 1024
DLQ_PREVIEW_CHARS = 2000
OVERSIZED_MARKER = "wikipulse_oversized_bytes"  # set by edit-ingestor on a too-large SSE event
_SCHEMA_VERSION = re.compile(r"/(\d+)\.\d+\.\d+$")


@dataclass
class ValidationResult:
    """Outcome of validating one raw message."""

    outcome: Outcome
    edit: CleanEdit | None = None
    reason: str | None = None
    error: str | None = None
    raw: Any = None
    lag_seconds: float | None = None


def schema_major(schema_uri: str) -> int | None:
    """Return the major version of a ``$schema`` URI such as ``/mediawiki/recentchange/1.0.0``."""
    match = _SCHEMA_VERSION.search(schema_uri or "")
    return int(match.group(1)) if match else None


def _invalid(error_type: str, error: str, raw: Any) -> ValidationResult:
    return ValidationResult(outcome="invalid", reason=error_type, error=error[:2000], raw=raw)


def _filter_reason(event: RecentChangeEvent, wikis: frozenset[str]) -> str | None:
    if event.wiki not in wikis:
        return "wiki"
    if event.type not in ALLOWED_TYPES:
        return "type"
    if event.namespace != 0:
        return "namespace"
    if event.bot:
        return "bot"
    return None


def _decode(value: bytes | str | dict[str, Any]) -> Any:
    if isinstance(value, dict):
        return value
    text = value.decode("utf-8") if isinstance(value, bytes) else value
    return json.loads(text)


def validate_raw(
    value: bytes | str | dict[str, Any],
    wikis: frozenset[str] | set[str],
    salt: str,
    now: datetime | None = None,
) -> ValidationResult:
    """Apply the validator rules (spec section 6) to one ``wiki.edits.raw`` message.

    Never raises: unexpected exceptions become ``invalid`` results named after the exception.
    A record above :data:`MAX_RAW_BYTES` is ``invalid`` (``too_large``) without being parsed.
    """
    size = raw_size(value)
    if size > MAX_RAW_BYTES:
        return _invalid(
            "too_large", f"raw record of {size} bytes > {MAX_RAW_BYTES} bytes", preview(value)
        )
    try:
        return _validate(value, frozenset(wikis), salt, now or utcnow())
    except Exception as exc:  # noqa: BLE001 - the validator must never crash on input
        return _invalid(type(exc).__name__, str(exc), _safe_raw(value))


def _safe_raw(value: Any) -> Any:
    if isinstance(value, bytes):
        return value.decode("utf-8", "replace")
    return value


def raw_size(value: Any) -> int:
    """Byte size of a raw Kafka value (0 for an already decoded object)."""
    if isinstance(value, bytes):
        return len(value)
    if isinstance(value, str):
        return len(value.encode("utf-8"))
    return 0


def preview(value: Any) -> str:
    """First :data:`DLQ_PREVIEW_CHARS` characters of a raw value, as text."""
    text = value.decode("utf-8", "replace") if isinstance(value, bytes) else str(value)
    return text[:DLQ_PREVIEW_CHARS]


def _validate(
    value: bytes | str | dict[str, Any], wikis: frozenset[str], salt: str, now: datetime
) -> ValidationResult:
    try:
        decoded = _decode(value)
    except (json.JSONDecodeError, UnicodeDecodeError) as exc:
        return _invalid(type(exc).__name__, str(exc), _safe_raw(value))
    try:
        envelope = RawEnvelope.model_validate(decoded)
    except ValidationError as exc:
        return _invalid("ValidationError", _short_errors(exc), decoded)
    if not isinstance(envelope.data, dict):
        return _invalid("invalid_data", "envelope data is not a JSON object", decoded)
    if OVERSIZED_MARKER in envelope.data:
        size = envelope.data[OVERSIZED_MARKER]
        return _invalid(
            "too_large", f"source event of {size} bytes > {MAX_RAW_BYTES} bytes", decoded
        )
    major = schema_major(str(envelope.data.get("$schema", "")))
    if major != SUPPORTED_SCHEMA_MAJOR:
        return _invalid("schema_version", f"unsupported $schema major {major}", decoded)
    try:
        event = RecentChangeEvent.model_validate(envelope.data)
    except ValidationError as exc:
        return _invalid("ValidationError", _short_errors(exc), decoded)
    reason = _filter_reason(event, wikis)
    if reason:
        return ValidationResult(outcome="filtered", reason=reason, raw=decoded)
    return _check_edit(event, envelope.received_at, salt, now, decoded)


def _check_edit(
    event: RecentChangeEvent, received_at: datetime, salt: str, now: datetime, raw: Any
) -> ValidationResult:
    if event.revision is None or event.revision.new is None:
        return _invalid("missing_revision", "missing revision.new", raw)
    lengths = event.length
    if lengths and ((lengths.old or 0) < 0 or (lengths.new or 0) < 0):
        return _invalid("negative_length", f"negative length {lengths.old}/{lengths.new}", raw)
    edit = from_stream(event, received_at, salt)
    if edit.event_time - now > MAX_FUTURE:
        return _invalid("future_event_time", f"event_time {edit.event_time.isoformat()}", raw)
    lag = (edit.received_at - edit.event_time).total_seconds()
    return ValidationResult(outcome="valid", edit=edit, raw=raw, lag_seconds=lag)


def _short_errors(exc: ValidationError) -> str:
    parts = [f"{'.'.join(str(p) for p in err['loc'])}: {err['msg']}" for err in exc.errors()[:5]]
    return "; ".join(parts)


def to_dlq(result: ValidationResult, failed_at: datetime | None = None) -> DLQRecord:
    """Build the DLQ message for an ``invalid`` result (raw copy bounded in size)."""
    return DLQRecord(
        stage="validator",
        error_type=result.reason or "unknown",
        error=result.error or "",
        failed_at=failed_at or utcnow(),
        raw=bounded_raw(result.raw),
    )


def bounded_raw(raw: Any) -> Any:
    """``raw``, or a short preview when its JSON form exceeds :data:`DLQ_RAW_MAX_BYTES`.

    Measured after JSON escaping: a string of quotes doubles in size, control characters grow
    six-fold, so a raw record well under Kafka's limit could still produce an oversized DLQ copy.
    """
    text = json.dumps(raw, ensure_ascii=False, default=str)
    size = len(text.encode("utf-8"))
    if size <= DLQ_RAW_MAX_BYTES:
        return raw
    return {"truncated": True, "json_bytes": size, "preview": text[:DLQ_PREVIEW_CHARS]}


# --------------------------------------------------------------------------- dedup


class Deduplicator(Protocol):
    """Remembers event ids; ``is_duplicate`` marks the id as seen."""

    def is_duplicate(self, event_id: str) -> bool:
        """Return ``True`` if ``event_id`` was already seen, otherwise remember it."""
        ...


class RedisDeduplicator:
    """``SET dedup:{event_id} 1 NX EX 86400`` — a failed SET means duplicate."""

    def __init__(self, redis_client: Any, ttl_seconds: int = DEDUP_TTL_SECONDS) -> None:
        self.redis = redis_client
        self.ttl = ttl_seconds

    def is_duplicate(self, event_id: str) -> bool:
        """Return ``True`` when the dedup key already exists."""
        created = self.redis.set(f"dedup:{event_id}", 1, nx=True, ex=self.ttl)
        return not created


class InMemoryDeduplicator:
    """Process-local deduplicator used by tests and offline replays."""

    def __init__(self) -> None:
        self._seen: set[str] = set()

    def is_duplicate(self, event_id: str) -> bool:
        """Return ``True`` when ``event_id`` was seen before."""
        if event_id in self._seen:
            return True
        self._seen.add(event_id)
        return False


# --------------------------------------------------------------------------- batch table schema


def _feature_checks(column: str) -> list[pa.Check]:
    if column in BINARY_COLUMNS:
        return [pa.Check.isin([0.0, 1.0])]
    ranges: dict[str, tuple[float, float]] = {
        "rel_bytes_delta": (-1.0, 10.0),
        "hour_utc": (0.0, 23.0),
        "day_of_week": (0.0, 6.0),
        "wiki_code": (-1.0, 1.0),
        "secs_since_user_last_edit": (0.0, float(MAX_GAP_SECONDS)),
        "secs_since_page_last_edit": (0.0, float(MAX_GAP_SECONDS)),
    }
    if column in ranges:
        low, high = ranges[column]
        return [pa.Check.in_range(low, high)]
    if column == "bytes_delta":
        return []
    return [pa.Check.ge(0.0)]


def feature_table_schema(with_label: bool = True) -> pa.DataFrameSchema:
    """Pandera schema for training / scoring feature tables."""
    columns: dict[str, pa.Column] = {
        col: pa.Column(float, checks=_feature_checks(col), nullable=False, coerce=True)
        for col in FEATURE_COLUMNS
    }
    columns["wiki"] = pa.Column(str, nullable=False)
    columns["rev_id"] = pa.Column(int, pa.Check.gt(0), nullable=False, coerce=True)
    columns["event_time"] = pa.Column("datetime64[ns, UTC]", nullable=False, coerce=True)
    if with_label:
        columns["y"] = pa.Column(int, pa.Check.isin([0, 1]), nullable=False, coerce=True)
    return pa.DataFrameSchema(columns, strict=False, unique=["wiki", "rev_id"])


def validate_feature_table(df: pd.DataFrame, with_label: bool = True) -> pd.DataFrame:
    """Validate (and coerce) a feature table; raises ``pandera.errors.SchemaErrors``.

    The index is reset first: Pandera cannot report failures on a duplicated index.
    """
    return feature_table_schema(with_label).validate(df.reset_index(drop=True), lazy=True)
