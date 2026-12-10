from __future__ import annotations

import pytest

from wikipulse.features import FEATURE_COLUMNS
from wikipulse.rules import RULES_THRESHOLD, label_rules, score_rules


def _features(**overrides: float) -> dict[str, float]:
    base = dict.fromkeys(FEATURE_COLUMNS, 0.0)
    base.update(overrides)
    return base


@pytest.mark.parametrize(
    ("overrides", "expected"),
    [
        ({}, 0.05),
        ({"is_anonymous": 1.0}, 0.45),
        ({"is_temp_account": 1.0}, 0.45),
        ({"bytes_delta": -1500.0}, 0.35),
        ({"rel_bytes_delta": -0.6}, 0.35),
        ({"comment_is_empty": 1.0}, 0.25),
        ({"is_anonymous": 1.0, "bytes_delta": -5000.0, "comment_is_empty": 1.0}, 0.95),
    ],
)
def test_score_rules(overrides: dict[str, float], expected: float) -> None:
    assert score_rules(_features(**overrides)) == pytest.approx(expected)


def test_score_is_capped_and_labelled() -> None:
    score = score_rules(
        _features(is_anonymous=1, is_temp_account=1, bytes_delta=-9999, comment_is_empty=1)
    )
    assert score <= 0.99
    assert label_rules(score)
    assert not label_rules(RULES_THRESHOLD - 0.01)
