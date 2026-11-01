"""Convert recentchange events (EventStreams or MediaWiki RC API) into :class:`CleanEdit`.

Both sources go through the same helpers (user hashing, user kind, lengths), so
offline training data and online events have identical field semantics.
"""

from __future__ import annotations

import hashlib
import ipaddress
from datetime import UTC, datetime
from typing import Any

from wikipulse.schemas import CleanEdit, EditType, RecentChangeEvent, UserKind

RC_API_SCHEMA = "rc_api"


class NormalizationError(ValueError):
    """Raised when an event lacks a field needed to build a :class:`CleanEdit`."""


def hash_user(user: str, wiki: str, salt: str) -> str:
    """Return ``sha256(salt + wiki + user)[:16]`` (pseudonymous, per-wiki user id)."""
    return hashlib.sha256(f"{salt}{wiki}{user}".encode()).hexdigest()[:16]


def is_ip_address(user: str) -> bool:
    """Return ``True`` when ``user`` is an IPv4 or IPv6 address."""
    try:
        ipaddress.ip_address(user.strip())
    except ValueError:
        return False
    return True


def user_kind(user: str, *, anon: bool = False, temp: bool = False) -> UserKind:
    """Classify a user name: IP -> anonymous, ``~`` prefix -> temporary, else registered."""
    if temp or user.startswith("~"):
        return "temporary"
    if anon or is_ip_address(user):
        return "anonymous"
    return "registered"


def _epoch_to_utc(seconds: int | float) -> datetime:
    return datetime.fromtimestamp(float(seconds), tz=UTC)


def _iso_to_utc(value: str) -> datetime:
    parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    return parsed.replace(tzinfo=UTC) if parsed.tzinfo is None else parsed.astimezone(UTC)


def _edit_type(value: str) -> EditType:
    if value == "edit":
        return "edit"
    if value == "new":
        return "new"
    raise NormalizationError(f"unsupported type {value!r}")


def from_stream(
    event: RecentChangeEvent | dict[str, Any], received_at: datetime, salt: str
) -> CleanEdit:
    """Normalize an EventStreams ``recentchange`` event."""
    rc = event if isinstance(event, RecentChangeEvent) else RecentChangeEvent.model_validate(event)
    if rc.revision is None or rc.revision.new is None:
        raise NormalizationError("missing revision.new")
    edit_type = _edit_type(rc.type)
    lengths = rc.length
    return CleanEdit(
        event_id=rc.meta.id,
        rc_id=rc.id or 0,
        wiki=rc.wiki,
        rev_id=rc.revision.new,
        rev_parent_id=rc.revision.old or 0,
        page_title=rc.title,
        namespace=rc.namespace,
        edit_type=edit_type,
        user_hash=hash_user(rc.user, rc.wiki, salt),
        user_kind=user_kind(rc.user),
        is_bot=rc.bot,
        is_minor=rc.minor,
        len_old=(lengths.old or 0) if lengths else 0,
        len_new=(lengths.new or 0) if lengths else 0,
        comment=rc.comment or "",
        event_time=_epoch_to_utc(rc.timestamp),
        received_at=received_at,
        schema_uri=rc.schema_uri,
    )


def from_rc_api(item: dict[str, Any], wiki: str, received_at: datetime, salt: str) -> CleanEdit:
    """Normalize one item of MediaWiki ``action=query&list=recentchanges`` (formatversion=2)."""
    for field in ("rcid", "revid", "title", "timestamp", "type"):
        if item.get(field) in (None, ""):
            raise NormalizationError(f"missing {field}")
    edit_type = _edit_type(str(item["type"]))
    user = str(item.get("user", ""))
    return CleanEdit(
        event_id=f"rc-{item['rcid']}",
        rc_id=int(item["rcid"]),
        wiki=wiki,
        rev_id=int(item["revid"]),
        rev_parent_id=int(item.get("old_revid") or 0),
        page_title=str(item["title"]),
        namespace=int(item.get("ns", 0)),
        edit_type=edit_type,
        user_hash=hash_user(user, wiki, salt),
        user_kind=user_kind(user, anon=bool(item.get("anon")), temp=bool(item.get("temp"))),
        is_bot=bool(item.get("bot", False)),
        is_minor=bool(item.get("minor", False)),
        len_old=int(item.get("oldlen") or 0),
        len_new=int(item.get("newlen") or 0),
        comment=str(item.get("comment") or ""),
        event_time=_iso_to_utc(str(item["timestamp"])),
        received_at=received_at,
        schema_uri=RC_API_SCHEMA,
    )


def rc_api_is_reverted(item: dict[str, Any]) -> bool:
    """Bootstrap label: the revision currently carries the ``mw-reverted`` tag."""
    return "mw-reverted" in (item.get("tags") or [])
