"""Online feature store, deduplication and SSE cursor against a real Redis server."""

from __future__ import annotations

from typing import Any

import pytest

from fakes import EditFactory, synthetic_stream
from wikipulse.features import (
    KEY_TTL_SECONDS,
    InMemoryWindowStore,
    RedisWindowStore,
    compute_features,
)
from wikipulse.quality import RedisDeduplicator
from wikipulse.sse import RedisCursorStore

pytestmark = pytest.mark.integration


def test_redis_and_memory_stores_give_identical_features(redis_client: Any) -> None:
    edits, _ = synthetic_stream(n=600, seed=3, hours=30)
    redis_store, memory_store = RedisWindowStore(redis_client), InMemoryWindowStore()
    for edit in edits:
        assert compute_features(edit, redis_store) == compute_features(edit, memory_store), (
            edit.event_id
        )


def test_feature_keys_expire(redis_client: Any) -> None:
    make = EditFactory()
    edit = make(user="User_0001", page="Some page")
    compute_features(edit, RedisWindowStore(redis_client))
    keys = [k.decode() if isinstance(k, bytes) else k for k in redis_client.keys("win:*")]
    assert keys
    for key in keys:
        assert 0 < redis_client.ttl(key) <= KEY_TTL_SECONDS


def test_read_does_not_write(redis_client: Any) -> None:
    edit = EditFactory()(user="User_0002")
    compute_features(edit, RedisWindowStore(redis_client), update=False)
    assert redis_client.keys("win:*") == []


def test_dedup_and_cursor(redis_client: Any) -> None:
    dedup = RedisDeduplicator(redis_client)
    assert not dedup.is_duplicate("evt-1")
    assert dedup.is_duplicate("evt-1")
    assert 0 < redis_client.ttl("dedup:evt-1") <= 86_400
    cursors = RedisCursorStore(redis_client)
    assert cursors.get("recentchange") is None
    cursors.set(
        "recentchange", '[{"topic":"eqiad.mediawiki.recentchange","partition":0,"offset":42}]'
    )
    assert "offset" in (cursors.get("recentchange") or "")
