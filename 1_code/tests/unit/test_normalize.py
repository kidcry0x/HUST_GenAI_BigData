from __future__ import annotations

from datetime import UTC, datetime
from typing import Any

import pytest

from wikipulse.normalize import (
    RC_API_SCHEMA,
    NormalizationError,
    from_rc_api,
    from_stream,
    hash_user,
    is_ip_address,
    rc_api_is_reverted,
    user_kind,
)

NOW = datetime(2026, 12, 13, 12, tzinfo=UTC)


def test_hash_user_is_salted_per_wiki() -> None:
    h = hash_user("User_0001", "enwiki", "salt")
    assert len(h) == 16
    assert h == hash_user("User_0001", "enwiki", "salt")
    assert h != hash_user("User_0001", "viwiki", "salt")
    assert h != hash_user("User_0001", "enwiki", "other")


@pytest.mark.parametrize(
    ("user", "kind"),
    [
        ("192.0.2.7", "anonymous"),
        ("2001:db8::1", "anonymous"),
        ("~2026-10001-01", "temporary"),
        ("User_0001", "registered"),
        ("1.2.3", "registered"),
    ],
)
def test_user_kind(user: str, kind: str) -> None:
    assert user_kind(user) == kind


def test_user_kind_flags_take_precedence() -> None:
    assert user_kind("Hidden", anon=True) == "anonymous"
    assert user_kind("Somebody", temp=True) == "temporary"
    assert is_ip_address(" 192.0.2.1 ")


def _first(events: list[dict[str, Any]], **match: Any) -> dict[str, Any]:
    return next(e for e in events if all(e.get(k) == v for k, v in match.items()))


def test_from_stream_maps_all_fields(recentchange_events: list[dict[str, Any]]) -> None:
    raw = _first(recentchange_events, wiki="enwiki", type="edit", namespace=0, bot=False)
    edit = from_stream(raw, NOW, "salt")
    assert edit.event_id == raw["meta"]["id"]
    assert edit.rc_id == raw["id"]
    assert edit.rev_id == raw["revision"]["new"]
    assert edit.rev_parent_id == raw["revision"]["old"]
    assert edit.page_title == raw["title"]
    assert edit.len_old == raw["length"]["old"] and edit.len_new == raw["length"]["new"]
    assert edit.event_time == datetime.fromtimestamp(raw["timestamp"], tz=UTC)
    assert edit.schema_uri == raw["$schema"]
    assert edit.user_hash == hash_user(raw["user"], "enwiki", "salt")
    assert edit.received_at == NOW


def test_from_stream_new_page_has_zero_parent_and_old_length(
    recentchange_events: list[dict[str, Any]],
) -> None:
    raw = _first(recentchange_events, wiki="enwiki", type="new", namespace=0)
    edit = from_stream(raw, NOW, "salt")
    assert edit.edit_type == "new"
    assert edit.rev_parent_id == 0
    assert edit.len_old == 0


def test_from_stream_rejects_missing_revision(recentchange_events: list[dict[str, Any]]) -> None:
    raw = dict(_first(recentchange_events, type="edit"))
    raw.pop("revision")
    with pytest.raises(NormalizationError):
        from_stream(raw, NOW, "salt")


def test_from_rc_api_maps_all_fields(rc_api_rows: list[dict[str, Any]]) -> None:
    row = next(r for r in rc_api_rows if r["item"]["type"] == "edit")
    item = row["item"]
    edit = from_rc_api(item, row["wiki"], NOW, "salt")
    assert edit.event_id == f"rc-{item['rcid']}"
    assert edit.rev_id == item["revid"] and edit.rev_parent_id == item["old_revid"]
    assert edit.len_old == item["oldlen"] and edit.len_new == item["newlen"]
    assert edit.schema_uri == RC_API_SCHEMA
    assert edit.event_time == datetime.fromisoformat(item["timestamp"].replace("Z", "+00:00"))


def test_rc_api_temp_flag_and_label(rc_api_rows: list[dict[str, Any]]) -> None:
    temp = next(r for r in rc_api_rows if r["item"].get("temp"))
    assert from_rc_api(temp["item"], temp["wiki"], NOW, "s").user_kind == "temporary"
    reverted = [r for r in rc_api_rows if rc_api_is_reverted(r["item"])]
    assert reverted, "fixture contains mw-reverted rows"


def test_stream_and_rc_api_formats_give_the_same_edit() -> None:
    """The same revision seen in both formats normalizes to identical feature-relevant fields."""
    stream = {
        "$schema": "/mediawiki/recentchange/1.0.0",
        "meta": {"id": "abc", "dt": "2026-12-10T10:00:00Z"},
        "id": 777,
        "type": "edit",
        "namespace": 0,
        "title": "Hà Nội",
        "comment": "",
        "timestamp": 1796896800,
        "user": "192.0.2.9",
        "bot": False,
        "minor": True,
        "length": {"old": 5000, "new": 120},
        "revision": {"old": 10, "new": 11},
        "wiki": "viwiki",
    }
    api = {
        "type": "edit",
        "ns": 0,
        "title": "Hà Nội",
        "revid": 11,
        "old_revid": 10,
        "rcid": 777,
        "user": "192.0.2.9",
        "anon": True,
        "bot": False,
        "new": False,
        "minor": True,
        "oldlen": 5000,
        "newlen": 120,
        "timestamp": "2026-12-10T10:00:00Z",
        "comment": "",
        "tags": [],
    }
    a = from_stream(stream, NOW, "salt").model_dump()
    b = from_rc_api(api, "viwiki", NOW, "salt").model_dump()
    for field in ("event_id", "schema_uri"):
        a.pop(field), b.pop(field)
    assert a == b


@pytest.mark.parametrize("missing", ["rcid", "revid", "title", "timestamp", "type"])
def test_from_rc_api_missing_fields(missing: str) -> None:
    item = {
        "type": "edit",
        "title": "T",
        "revid": 1,
        "rcid": 2,
        "timestamp": "2026-12-10T10:00:00Z",
    }
    item.pop(missing)
    with pytest.raises(NormalizationError):
        from_rc_api(item, "enwiki", NOW, "s")


def test_from_rc_api_rejects_log_type() -> None:
    item = {"type": "log", "title": "T", "revid": 1, "rcid": 2, "timestamp": "2026-12-10T10:00:00Z"}
    with pytest.raises(NormalizationError):
        from_rc_api(item, "enwiki", NOW, "s")
