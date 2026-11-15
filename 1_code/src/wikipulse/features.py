"""Feature definitions — the ONLY feature code path (spec section 7).

:func:`compute_features` is called online by stream-scorer with a
:class:`RedisWindowStore` and offline by the dataset replay with an
:class:`InMemoryWindowStore`. Both stores implement exactly the same window
semantics, which prevents train-serving skew:

* window counts include stored edits with ``now - W < ts <= now``;
* "last edit" lookups only see the 24 h window (older state expires, like Redis TTLs);
  an unseen user/page gets :data:`MAX_GAP_SECONDS`;
* window features are read **before** the current edit is added to the store.
"""

from __future__ import annotations

import math
import re
from collections import defaultdict
from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from typing import Any, Protocol

from wikipulse.schemas import CleanEdit

FEATURE_SET_VERSION = "v1"

FEATURE_COLUMNS: list[str] = [
    "bytes_delta",
    "abs_bytes_delta",
    "log_abs_bytes_delta",
    "rel_bytes_delta",
    "len_new",
    "is_new_page",
    "is_minor",
    "is_anonymous",
    "is_temp_account",
    "comment_length",
    "comment_is_empty",
    "comment_is_section_edit",
    "comment_has_revert_keyword",
    "hour_utc",
    "day_of_week",
    "wiki_code",
    "user_edits_1h",
    "user_edits_24h",
    "page_edits_1h",
    "page_edits_24h",
    "page_distinct_users_24h",
    "secs_since_user_last_edit",
    "secs_since_page_last_edit",
]

BINARY_COLUMNS = frozenset(
    {
        "is_new_page",
        "is_minor",
        "is_anonymous",
        "is_temp_account",
        "comment_is_empty",
        "comment_is_section_edit",
        "comment_has_revert_keyword",
    }
)

WIKI_CODES: dict[str, int] = {"enwiki": 0, "viwiki": 1}
WINDOW_1H = 3600
WINDOW_24H = 86400
MAX_GAP_SECONDS = 604800
KEY_TTL_SECONDS = 25 * 3600
REVERT_KEYWORD = re.compile(r"(?i)\b(revert(ed)?|rv|undo|undid|rollback|lùi sửa|hoàn tác)\b")


@dataclass(frozen=True)
class WindowStats:
    """Sliding-window aggregates for one edit, read before the edit is stored."""

    user_edits_1h: int = 0
    user_edits_24h: int = 0
    page_edits_1h: int = 0
    page_edits_24h: int = 0
    page_distinct_users_24h: int = 0
    user_last_ts: float | None = None
    page_last_ts: float | None = None


class WindowStore(Protocol):
    """Storage for per-user / per-page sliding windows."""

    def read(self, wiki: str, user_hash: str, page: str, now_ts: float) -> WindowStats:
        """Return window aggregates as of ``now_ts`` (excluding the current edit)."""
        ...

    def add(self, wiki: str, user_hash: str, page: str, rev_id: int, ts: float) -> None:
        """Record an edit at ``ts``."""
        ...


# --------------------------------------------------------------------------- in-memory store


class InMemoryWindowStore:
    """Window store backed by dictionaries (offline replay, tests)."""

    def __init__(self) -> None:
        self._user_edits: dict[tuple[str, str], dict[int, float]] = defaultdict(dict)
        self._page_edits: dict[tuple[str, str], dict[int, float]] = defaultdict(dict)
        self._page_users: dict[tuple[str, str], dict[str, float]] = defaultdict(dict)

    @staticmethod
    def _count(values: Iterable[float], low: float, high: float) -> int:
        return sum(1 for ts in values if low < ts <= high)

    @staticmethod
    def _last(values: Iterable[float], low: float, high: float) -> float | None:
        eligible = [ts for ts in values if low < ts <= high]
        return max(eligible) if eligible else None

    def read(self, wiki: str, user_hash: str, page: str, now_ts: float) -> WindowStats:
        """Return window aggregates as of ``now_ts``."""
        user = self._user_edits.get((wiki, user_hash), {}).values()
        pages = self._page_edits.get((wiki, page), {}).values()
        users_on_page = self._page_users.get((wiki, page), {}).values()
        day_ago = now_ts - WINDOW_24H
        hour_ago = now_ts - WINDOW_1H
        return WindowStats(
            user_edits_1h=self._count(user, hour_ago, now_ts),
            user_edits_24h=self._count(user, day_ago, now_ts),
            page_edits_1h=self._count(pages, hour_ago, now_ts),
            page_edits_24h=self._count(pages, day_ago, now_ts),
            page_distinct_users_24h=self._count(users_on_page, day_ago, now_ts),
            user_last_ts=self._last(user, day_ago, now_ts),
            page_last_ts=self._last(pages, day_ago, now_ts),
        )

    def add(self, wiki: str, user_hash: str, page: str, rev_id: int, ts: float) -> None:
        """Record an edit and prune entries older than 24 h before ``ts``."""
        cutoff = ts - WINDOW_24H
        for bucket, member in (
            (self._user_edits[(wiki, user_hash)], rev_id),
            (self._page_edits[(wiki, page)], rev_id),
        ):
            bucket[member] = ts
            _prune(bucket, cutoff)
        users = self._page_users[(wiki, page)]
        users[user_hash] = max(ts, users.get(user_hash, ts))
        _prune(users, cutoff)


def _prune(bucket: dict[Any, float], cutoff: float) -> None:
    stale = [key for key, ts in bucket.items() if ts <= cutoff]
    for key in stale:
        del bucket[key]


# --------------------------------------------------------------------------- Redis store


class RedisWindowStore:
    """Window store backed by Redis sorted sets (online scoring).

    Keys (all expire after 25 h): ``win:ue:{wiki}:{user_hash}`` (rev_id -> ts),
    ``win:pe:{wiki}:{page}`` (rev_id -> ts), ``win:pu:{wiki}:{page}`` (user_hash -> last ts).
    """

    def __init__(self, redis_client: Any, ttl_seconds: int = KEY_TTL_SECONDS) -> None:
        self.redis = redis_client
        self.ttl = ttl_seconds

    @staticmethod
    def keys(wiki: str, user_hash: str, page: str) -> tuple[str, str, str]:
        """Return the (user-edits, page-edits, page-users) keys."""
        return (f"win:ue:{wiki}:{user_hash}", f"win:pe:{wiki}:{page}", f"win:pu:{wiki}:{page}")

    def read(self, wiki: str, user_hash: str, page: str, now_ts: float) -> WindowStats:
        """Read all aggregates in one pipeline round-trip."""
        ue, pe, pu = self.keys(wiki, user_hash, page)
        hour_ago = f"({now_ts - WINDOW_1H}"
        day_ago = f"({now_ts - WINDOW_24H}"
        pipe = self.redis.pipeline(transaction=False)
        pipe.zcount(ue, hour_ago, now_ts)
        pipe.zcount(ue, day_ago, now_ts)
        pipe.zcount(pe, hour_ago, now_ts)
        pipe.zcount(pe, day_ago, now_ts)
        pipe.zcount(pu, day_ago, now_ts)
        pipe.zrevrangebyscore(ue, now_ts, day_ago, start=0, num=1, withscores=True)
        pipe.zrevrangebyscore(pe, now_ts, day_ago, start=0, num=1, withscores=True)
        u1, u24, p1, p24, pu24, user_last, page_last = pipe.execute()
        return WindowStats(
            user_edits_1h=int(u1),
            user_edits_24h=int(u24),
            page_edits_1h=int(p1),
            page_edits_24h=int(p24),
            page_distinct_users_24h=int(pu24),
            user_last_ts=float(user_last[0][1]) if user_last else None,
            page_last_ts=float(page_last[0][1]) if page_last else None,
        )

    def add(self, wiki: str, user_hash: str, page: str, rev_id: int, ts: float) -> None:
        """Record an edit, prune entries older than 24 h and refresh TTLs."""
        ue, pe, pu = self.keys(wiki, user_hash, page)
        cutoff = ts - WINDOW_24H
        pipe = self.redis.pipeline(transaction=False)
        pipe.zadd(ue, {str(rev_id): ts})
        pipe.zadd(pe, {str(rev_id): ts})
        pipe.zadd(pu, {user_hash: ts}, gt=True)
        for key in (ue, pe, pu):
            pipe.zremrangebyscore(key, "-inf", cutoff)
            pipe.expire(key, self.ttl)
        pipe.execute()


# --------------------------------------------------------------------------- features


def _gap(last_ts: float | None, now_ts: float) -> float:
    if last_ts is None:
        return float(MAX_GAP_SECONDS)
    return float(min(max(now_ts - last_ts, 0.0), MAX_GAP_SECONDS))


def edit_features(edit: CleanEdit) -> dict[str, float]:
    """Features that depend only on the edit itself (no window state)."""
    bytes_delta = edit.len_new - edit.len_old
    abs_delta = abs(bytes_delta)
    rel = max(-1.0, min(10.0, bytes_delta / max(edit.len_old, 1)))
    comment = edit.comment or ""
    ts = edit.event_time
    return {
        "bytes_delta": float(bytes_delta),
        "abs_bytes_delta": float(abs_delta),
        "log_abs_bytes_delta": math.log1p(abs_delta),
        "rel_bytes_delta": float(rel),
        "len_new": float(edit.len_new),
        "is_new_page": float(edit.edit_type == "new"),
        "is_minor": float(edit.is_minor),
        "is_anonymous": float(edit.user_kind == "anonymous"),
        "is_temp_account": float(edit.user_kind == "temporary"),
        "comment_length": float(len(comment)),
        "comment_is_empty": float(comment.strip() == ""),
        "comment_is_section_edit": float(comment.startswith("/*")),
        "comment_has_revert_keyword": float(bool(REVERT_KEYWORD.search(comment))),
        "hour_utc": float(ts.hour),
        "day_of_week": float(ts.weekday()),
        "wiki_code": float(WIKI_CODES.get(edit.wiki, -1)),
    }


def window_features(stats: WindowStats, now_ts: float) -> dict[str, float]:
    """Convert :class:`WindowStats` into feature values."""
    return {
        "user_edits_1h": float(stats.user_edits_1h),
        "user_edits_24h": float(stats.user_edits_24h),
        "page_edits_1h": float(stats.page_edits_1h),
        "page_edits_24h": float(stats.page_edits_24h),
        "page_distinct_users_24h": float(stats.page_distinct_users_24h),
        "secs_since_user_last_edit": _gap(stats.user_last_ts, now_ts),
        "secs_since_page_last_edit": _gap(stats.page_last_ts, now_ts),
    }


def compute_features(edit: CleanEdit, store: WindowStore, update: bool = True) -> dict[str, float]:
    """Compute the 23 ``FEATURE_COLUMNS`` for ``edit``; then add the edit to ``store``.

    Window features are read before the store is updated, so an edit never counts itself.
    """
    now_ts = edit.event_time.timestamp()
    stats = store.read(edit.wiki, edit.user_hash, edit.page_title, now_ts)
    features = edit_features(edit)
    features.update(window_features(stats, now_ts))
    if update:
        store.add(edit.wiki, edit.user_hash, edit.page_title, edit.rev_id, now_ts)
    return {col: features[col] for col in FEATURE_COLUMNS}


def missing_features(features: Mapping[str, Any]) -> list[str]:
    """Return the ``FEATURE_COLUMNS`` absent from ``features``."""
    return [col for col in FEATURE_COLUMNS if col not in features]


def to_vector(features: Mapping[str, Any]) -> list[float]:
    """Return feature values ordered as ``FEATURE_COLUMNS``."""
    return [float(features[col]) for col in FEATURE_COLUMNS]
