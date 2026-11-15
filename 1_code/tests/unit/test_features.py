from __future__ import annotations

import math
from datetime import UTC, datetime, timedelta
from typing import Any

import pytest
from hypothesis import given, settings
from hypothesis import strategies as st

from fakes import EditFactory, FakeRedis, synthetic_stream
from wikipulse.features import (
    FEATURE_COLUMNS,
    FEATURE_SET_VERSION,
    MAX_GAP_SECONDS,
    InMemoryWindowStore,
    RedisWindowStore,
    compute_features,
    missing_features,
    to_vector,
)
from wikipulse.normalize import from_stream


def test_feature_columns_contract() -> None:
    assert FEATURE_SET_VERSION == "v1"
    assert len(FEATURE_COLUMNS) == 23
    assert len(set(FEATURE_COLUMNS)) == 23
    assert (
        FEATURE_COLUMNS[0] == "bytes_delta" and FEATURE_COLUMNS[-1] == "secs_since_page_last_edit"
    )


def test_edit_level_features(make_edit: EditFactory) -> None:
    edit = make_edit(
        user="192.0.2.1",
        len_old=8000,
        len_new=10,
        comment="",
        event_time=datetime(2026, 12, 14, 13, 5, tzinfo=UTC),
    )  # a Monday
    f = compute_features(edit, InMemoryWindowStore())
    assert f["bytes_delta"] == -7990
    assert f["abs_bytes_delta"] == 7990
    assert f["log_abs_bytes_delta"] == pytest.approx(math.log1p(7990))
    assert f["rel_bytes_delta"] == pytest.approx(-7990 / 8000)
    assert f["len_new"] == 10
    assert f["is_anonymous"] == 1.0 and f["is_temp_account"] == 0.0
    assert f["comment_is_empty"] == 1.0 and f["comment_length"] == 0.0
    assert f["hour_utc"] == 13 and f["day_of_week"] == 0
    assert f["wiki_code"] == 0
    assert all(isinstance(v, float) for v in f.values())
    assert list(f) == FEATURE_COLUMNS


def test_rel_bytes_delta_clipped_for_new_pages(make_edit: EditFactory) -> None:
    f = compute_features(make_edit(edit_type="new", len_old=0, len_new=5000), InMemoryWindowStore())
    assert f["is_new_page"] == 1.0
    assert f["rel_bytes_delta"] == 10.0


@pytest.mark.parametrize(
    ("comment", "section", "revert"),
    [
        ("/* History */ expand", 1.0, 0.0),
        ("Reverted edits by X", 0.0, 1.0),
        ("rv vandalism", 0.0, 1.0),
        ("Undid revision 123", 0.0, 1.0),
        ("Đã lùi sửa đổi của X", 0.0, 1.0),
        ("Hoàn tác sửa đổi", 0.0, 1.0),
        ("revolution in France", 0.0, 0.0),
        ("server move", 0.0, 0.0),
    ],
)
def test_comment_features(
    make_edit: EditFactory, comment: str, section: float, revert: float
) -> None:
    f = compute_features(make_edit(comment=comment), InMemoryWindowStore())
    assert f["comment_is_section_edit"] == section
    assert f["comment_has_revert_keyword"] == revert


def test_unknown_wiki_code_and_temp_account(make_edit: EditFactory) -> None:
    f = compute_features(make_edit(user="~2026-10000-01", wiki="dewiki"), InMemoryWindowStore())
    assert f["wiki_code"] == -1
    assert f["is_temp_account"] == 1.0 and f["is_anonymous"] == 0.0


def test_window_reads_before_adding(make_edit: EditFactory) -> None:
    store = InMemoryWindowStore()
    first = compute_features(make_edit(user="A", page="P", minutes=0), store)
    assert first["user_edits_1h"] == 0 and first["page_edits_24h"] == 0
    assert first["secs_since_user_last_edit"] == MAX_GAP_SECONDS
    assert first["secs_since_page_last_edit"] == MAX_GAP_SECONDS
    second = compute_features(make_edit(user="A", page="P", minutes=10), store)
    assert second["user_edits_1h"] == 1
    assert second["page_edits_1h"] == 1
    assert second["page_distinct_users_24h"] == 1
    assert second["secs_since_user_last_edit"] == 600
    assert second["secs_since_page_last_edit"] == 600


def test_window_boundaries(make_edit: EditFactory) -> None:
    store = InMemoryWindowStore()
    compute_features(make_edit(user="A", page="P", minutes=0), store)
    compute_features(make_edit(user="B", page="P", minutes=31), store)
    later = compute_features(make_edit(user="A", page="P", minutes=90), store)
    assert later["user_edits_1h"] == 0  # A's edit is 90 min old
    assert later["user_edits_24h"] == 1
    assert later["page_edits_1h"] == 1  # B edited 59 min ago: inside (now-3600, now]
    assert later["page_edits_24h"] == 2
    assert later["page_distinct_users_24h"] == 2
    much_later = compute_features(make_edit(user="A", page="P", minutes=90 + 24 * 60 + 1), store)
    assert much_later["user_edits_24h"] == 0
    assert much_later["secs_since_user_last_edit"] == MAX_GAP_SECONDS


def test_update_false_does_not_change_store(make_edit: EditFactory) -> None:
    store = InMemoryWindowStore()
    compute_features(make_edit(user="A", minutes=0), store, update=False)
    assert compute_features(make_edit(user="A", minutes=1), store)["user_edits_1h"] == 0


def test_window_is_per_wiki(make_edit: EditFactory) -> None:
    store = InMemoryWindowStore()
    compute_features(make_edit(user="A", page="P", wiki="enwiki"), store)
    other = compute_features(make_edit(user="A", page="P", wiki="viwiki", minutes=1), store)
    assert other["page_edits_1h"] == 0


def test_missing_and_vector() -> None:
    assert missing_features({"bytes_delta": 1}) == FEATURE_COLUMNS[1:]
    assert to_vector(dict.fromkeys(FEATURE_COLUMNS, 1)) == [1.0] * 23


# --------------------------------------------------------------------------- train-serving parity


def _features_with(store: Any, edits: list[Any]) -> list[dict[str, float]]:
    return [compute_features(edit, store) for edit in edits]


def test_redis_and_memory_stores_agree_on_synthetic_stream(fake_redis: FakeRedis) -> None:
    edits, _ = synthetic_stream(n=600, seed=3, hours=50)
    edits.sort(key=lambda e: (e.event_time, e.rc_id))
    offline = _features_with(InMemoryWindowStore(), edits)
    online = _features_with(RedisWindowStore(fake_redis), edits)
    assert offline == online
    assert any(f["page_edits_24h"] > 0 for f in offline)
    assert any(f["page_distinct_users_24h"] > 1 for f in offline)


def test_redis_and_memory_stores_agree_on_real_fixture(
    fake_redis: FakeRedis, recentchange_events: list[dict[str, Any]]
) -> None:
    now = datetime(2026, 12, 13, tzinfo=UTC)
    edits = [
        from_stream(e, now, "salt")
        for e in recentchange_events
        if e.get("type") in ("edit", "new") and e.get("revision", {}).get("new")
    ]
    edits.sort(key=lambda e: (e.event_time, e.rc_id))
    assert _features_with(InMemoryWindowStore(), edits) == _features_with(
        RedisWindowStore(fake_redis), edits
    )


def test_redis_store_key_layout_and_ttl(fake_redis: FakeRedis, make_edit: EditFactory) -> None:
    edit = make_edit(user="A", page="Some page")
    compute_features(edit, RedisWindowStore(fake_redis))
    ue, pe, pu = RedisWindowStore.keys("enwiki", edit.user_hash, "Some page")
    assert ue == f"win:ue:enwiki:{edit.user_hash}"
    assert pe == "win:pe:enwiki:Some page" and pu == "win:pu:enwiki:Some page"
    assert fake_redis.zsets[ue] == {str(edit.rev_id): edit.event_time.timestamp()}
    assert all(fake_redis.ttls[k] == 25 * 3600 for k in (ue, pe, pu))


@settings(max_examples=40, deadline=None)
@given(
    st.lists(
        st.tuples(
            st.integers(0, 4),  # user
            st.integers(0, 3),  # page
            st.floats(0, 60 * 60 * 30, allow_nan=False),  # seconds offset
        ),
        min_size=1,
        max_size=40,
    )
)
def test_store_parity_property(events: list[tuple[int, int, float]]) -> None:
    make = EditFactory()
    base = datetime(2026, 12, 1, tzinfo=UTC)
    edits = [
        make(user=f"U{u}", page=f"P{p}", event_time=base + timedelta(seconds=round(s, 3)))
        for u, p, s in events
    ]
    edits.sort(key=lambda e: (e.event_time, e.rc_id))
    assert _features_with(InMemoryWindowStore(), edits) == _features_with(
        RedisWindowStore(FakeRedis()), edits
    )


def test_out_of_order_duplicate_is_idempotent(
    fake_redis: FakeRedis, make_edit: EditFactory
) -> None:
    """Redelivery of the same revision does not inflate counts."""
    store = RedisWindowStore(fake_redis)
    edit = make_edit(user="A", page="P")
    compute_features(edit, store)
    compute_features(edit, store)
    later = compute_features(make_edit(user="A", page="P", minutes=5), store)
    assert later["user_edits_1h"] == 1
