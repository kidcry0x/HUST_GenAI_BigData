"""Real fixture events must pass the validator; broken events must go to the DLQ."""

from __future__ import annotations

import json
from datetime import UTC, datetime, timedelta
from typing import Any

import pytest
from hypothesis import HealthCheck, given, settings
from hypothesis import strategies as st

from wikipulse.quality import (
    DLQ_RAW_MAX_BYTES,
    MAX_RAW_BYTES,
    schema_major,
    to_dlq,
    validate_raw,
)
from wikipulse.schemas import DLQRecord, RawEnvelope

NOW = datetime(2026, 12, 13, 10, 30, tzinfo=UTC)
WIKIS = {"enwiki", "viwiki"}


def wrap(data: Any, received_at: datetime = NOW) -> str:
    return RawEnvelope(
        stream="recentchange", sse_id="x", received_at=received_at, data=data
    ).model_dump_json()


def test_every_real_event_is_valid_or_filtered(recentchange_events: list[dict[str, Any]]) -> None:
    outcomes = [validate_raw(wrap(e), WIKIS, "salt", now=NOW) for e in recentchange_events]
    assert {r.outcome for r in outcomes} <= {"valid", "filtered"}
    valid = [r for r in outcomes if r.outcome == "valid"]
    assert len(valid) >= 20
    assert {r.edit.wiki for r in valid if r.edit} == WIKIS


def test_filter_reasons_match_rules(recentchange_events: list[dict[str, Any]]) -> None:
    for event in recentchange_events:
        result = validate_raw(wrap(event), WIKIS, "salt", now=NOW)
        if event["wiki"] not in WIKIS:
            assert result.reason == "wiki"
        elif event["type"] not in ("edit", "new"):
            assert result.reason == "type"
        elif event["namespace"] != 0:
            assert result.reason == "namespace"
        elif event.get("bot"):
            assert result.reason == "bot"
        else:
            assert result.outcome == "valid"


@pytest.mark.parametrize("case_index", range(17))
def test_broken_events_go_to_dlq(broken_events: list[dict[str, Any]], case_index: int) -> None:
    case = broken_events[case_index]
    result = validate_raw(case["value"], WIKIS, "salt", now=NOW)
    assert result.outcome == "invalid", case["case"]
    assert result.reason == case["expected_error_type"], case["case"]
    record = to_dlq(result, NOW)
    assert DLQRecord.model_validate_json(record.model_dump_json()).stage == "validator"
    assert record.raw is not None


@pytest.mark.parametrize("filler", [b"x", b'"'])
def test_oversized_record_goes_to_dlq_unparsed(filler: bytes) -> None:
    value = b'{"stream": "recentchange", "data": "' + filler * (MAX_RAW_BYTES + 1) + b'"}'
    result = validate_raw(value, WIKIS, "salt", now=NOW)
    assert result.outcome == "invalid" and result.reason == "too_large"
    assert len(to_dlq(result, NOW).model_dump_json()) < 10_000


def test_dlq_copy_is_bounded_after_json_escaping() -> None:
    # Under the raw limit, but its JSON-escaped copy (every quote doubled) is not.
    value = b'"' * (MAX_RAW_BYTES - 10)
    result = validate_raw(value, WIKIS, "salt", now=NOW)
    assert result.outcome == "invalid" and result.reason == "JSONDecodeError"
    record = to_dlq(result, NOW)
    assert record.raw["truncated"] is True and record.raw["json_bytes"] > DLQ_RAW_MAX_BYTES
    assert len(record.model_dump_json()) < 10_000


def test_broken_fixture_count(broken_events: list[dict[str, Any]]) -> None:
    assert len(broken_events) == 17


def test_late_events_are_kept_and_lag_measured(recentchange_events: list[dict[str, Any]]) -> None:
    event = next(
        e
        for e in recentchange_events
        if e["wiki"] == "enwiki" and e["type"] == "edit" and e["namespace"] == 0
    )
    late = validate_raw(wrap(event, received_at=NOW + timedelta(hours=3)), WIKIS, "salt", now=NOW)
    assert (
        late.outcome == "valid"
        and late.lag_seconds is not None
        and late.lag_seconds > 3 * 3600 - 600
    )


def test_slightly_future_event_is_tolerated(recentchange_events: list[dict[str, Any]]) -> None:
    event = dict(
        next(
            e
            for e in recentchange_events
            if e["wiki"] == "enwiki" and e["type"] == "edit" and e["namespace"] == 0
        )
    )
    event["timestamp"] = int((NOW + timedelta(minutes=4)).timestamp())
    assert validate_raw(wrap(event), WIKIS, "salt", now=NOW).outcome == "valid"
    event["timestamp"] = int((NOW + timedelta(minutes=6)).timestamp())
    assert validate_raw(wrap(event), WIKIS, "salt", now=NOW).reason == "future_event_time"


@pytest.mark.parametrize(
    ("uri", "major"),
    [("/mediawiki/recentchange/1.0.0", 1), ("/x/2.1.3", 2), ("", None), ("bad", None)],
)
def test_schema_major(uri: str, major: int | None) -> None:
    assert schema_major(uri) == major


json_values = st.recursive(
    st.none() | st.booleans() | st.integers() | st.floats(allow_nan=True) | st.text(max_size=20),
    lambda children: (
        st.lists(children, max_size=4) | st.dictionaries(st.text(max_size=10), children, max_size=5)
    ),
    max_leaves=20,
)


@settings(max_examples=200, deadline=None, suppress_health_check=[HealthCheck.too_slow])
@given(json_values)
def test_validator_never_crashes_on_random_json(value: Any) -> None:
    result = validate_raw(json.dumps(value), WIKIS, "salt", now=NOW)
    assert result.outcome in {"invalid", "filtered", "valid"}


@settings(max_examples=150, deadline=None)
@given(st.binary(max_size=200))
def test_validator_never_crashes_on_random_bytes(value: bytes) -> None:
    assert validate_raw(value, WIKIS, "salt", now=NOW).outcome in {"invalid", "filtered", "valid"}


@settings(max_examples=150, deadline=None)
@given(
    st.fixed_dictionaries(
        {
            "$schema": st.sampled_from(
                ["/mediawiki/recentchange/1.0.0", "/mediawiki/recentchange/2.0.0"]
            ),
            "meta": st.fixed_dictionaries({"id": st.text(max_size=8)}),
            "type": st.sampled_from(["edit", "new", "log", "categorize"]),
            "namespace": st.integers(-2, 3),
            "title": st.text(max_size=10),
            "timestamp": st.integers(-(10**12), 10**12),
            "wiki": st.sampled_from(["enwiki", "viwiki", "dewiki"]),
            "bot": st.booleans(),
            "length": st.fixed_dictionaries(
                {"old": st.integers(-10, 10**6), "new": st.integers(-10, 10**6)}
            ),
            "revision": st.fixed_dictionaries({"new": st.integers(0, 10**9)}),
        }
    )
)
def test_validator_never_crashes_on_mutated_events(data: dict[str, Any]) -> None:
    result = validate_raw(wrap(data), WIKIS, "salt", now=NOW)
    assert result.outcome in {"invalid", "filtered", "valid"}
    if result.outcome == "valid":
        assert result.edit is not None and result.edit.len_new >= 0
