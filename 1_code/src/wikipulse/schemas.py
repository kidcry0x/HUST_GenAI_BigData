"""Pydantic models shared by producers and consumers (the Kafka / HTTP contracts).

Producers and consumers import the same classes so message schemas cannot drift.
"""

from __future__ import annotations

from datetime import UTC, datetime
from typing import Any, Literal

from pydantic import BaseModel, ConfigDict, Field, field_validator

EditType = Literal["edit", "new"]
UserKind = Literal["registered", "anonymous", "temporary"]
PredictionSource = Literal["model", "liftwing", "rules"]


def utcnow() -> datetime:
    """Return the current time as an aware UTC datetime."""
    return datetime.now(UTC)


def _as_utc(value: datetime) -> datetime:
    return value.replace(tzinfo=UTC) if value.tzinfo is None else value.astimezone(UTC)


class _UtcModel(BaseModel):
    """Base model that normalizes every datetime field to aware UTC."""

    @field_validator("*", mode="after")
    @classmethod
    def _utc(cls, value: Any) -> Any:
        return _as_utc(value) if isinstance(value, datetime) else value


# --------------------------------------------------------------------------- raw stream events


class EventMeta(BaseModel):
    """``meta`` block of an EventStreams event."""

    model_config = ConfigDict(extra="allow")

    id: str = Field(min_length=1)
    dt: str | None = None
    domain: str | None = None
    stream: str | None = None


class RevisionIds(BaseModel):
    """``revision`` block of a recentchange event."""

    model_config = ConfigDict(extra="allow")

    old: int | None = None
    new: int | None = None


class Lengths(BaseModel):
    """``length`` block of a recentchange event."""

    model_config = ConfigDict(extra="allow")

    old: int | None = None
    new: int | None = None


class RecentChangeEvent(BaseModel):
    """A ``mediawiki/recentchange`` event as delivered by EventStreams."""

    model_config = ConfigDict(extra="allow", populate_by_name=True)

    schema_uri: str = Field(alias="$schema")
    meta: EventMeta
    id: int | None = None
    type: str
    namespace: int
    title: str
    comment: str = ""
    timestamp: int
    user: str = ""
    bot: bool = False
    minor: bool = False
    length: Lengths | None = None
    revision: RevisionIds | None = None
    wiki: str


class RawEnvelope(_UtcModel):
    """Message on ``wiki.edits.raw``: the original event plus ingestion metadata."""

    stream: str = "recentchange"
    sse_id: str | None = None
    received_at: datetime
    data: Any


# --------------------------------------------------------------------------- clean edits & labels


class CleanEdit(_UtcModel):
    """Normalized edit on ``wiki.edits.clean`` (identical for stream and RC API sources)."""

    event_id: str
    rc_id: int
    wiki: str
    rev_id: int
    rev_parent_id: int = 0
    page_title: str
    namespace: int = 0
    edit_type: EditType
    user_hash: str
    user_kind: UserKind
    is_bot: bool = False
    is_minor: bool = False
    len_old: int = 0
    len_new: int = 0
    comment: str = ""
    event_time: datetime
    received_at: datetime
    schema_uri: str


class Label(_UtcModel):
    """Message on ``wiki.labels``: a revision newly tagged ``mw-reverted``."""

    wiki: str
    rev_id: int
    tag: str = "mw-reverted"
    reverted: bool = True
    event_time: datetime
    received_at: datetime


class DLQRecord(_UtcModel):
    """Message on ``wiki.edits.dlq``."""

    stage: str = "validator"
    error_type: str
    error: str
    failed_at: datetime
    raw: Any


class BenchmarkScore(_UtcModel):
    """Wikimedia revert-risk score stored in ``benchmark_scores``."""

    wiki: str
    rev_id: int
    model_name: str | None = None
    model_version: str | None = None
    probability: float = Field(ge=0.0, le=1.0)
    received_at: datetime


class Prediction(_UtcModel):
    """A scored edit, persisted in the ``predictions`` table."""

    wiki: str
    rev_id: int
    event_id: str
    page_title: str | None = None
    event_time: datetime
    scored_at: datetime
    score: float
    predicted_label: bool
    threshold: float | None = None
    source: PredictionSource
    model_name: str | None = None
    model_version: str | None = None
    feature_set_version: str
    features: dict[str, float]
    latency_ms: float | None = None
    trace_id: str | None = None


# --------------------------------------------------------------------------- model-server API


class ScoreRequest(BaseModel):
    """Body of ``POST /score``."""

    wiki: str
    rev_id: int
    features: dict[str, float]


class ScoreResponse(BaseModel):
    """Response of ``POST /score``."""

    model_config = ConfigDict(protected_namespaces=())

    score: float
    label: bool
    threshold: float
    model_name: str
    model_version: str
    feature_set_version: str


class BatchScoreRequest(BaseModel):
    """Body of ``POST /score/batch``."""

    items: list[ScoreRequest]


class BatchScoreResponse(BaseModel):
    """Response of ``POST /score/batch``."""

    results: list[ScoreResponse]
