"""M0 heuristic scorer — the last fallback of stream-scorer (spec section 9)."""

from __future__ import annotations

from collections.abc import Mapping

RULES_MODEL_NAME = "m0-rules"
RULES_MODEL_VERSION = "1"
# anonymous + large removal (0.75) or all three signals (0.95) are flagged;
# anonymous + empty comment alone (0.65) is very common and is not.
RULES_THRESHOLD = 0.7


def score_rules(features: Mapping[str, float]) -> float:
    """Return the M0 score: 0.05 + 0.40 anon/temp + 0.30 big removal + 0.20 empty comment."""
    score = 0.05
    if features.get("is_anonymous", 0.0) >= 1.0 or features.get("is_temp_account", 0.0) >= 1.0:
        score += 0.40
    if features.get("bytes_delta", 0.0) < -1000 or features.get("rel_bytes_delta", 0.0) < -0.5:
        score += 0.30
    if features.get("comment_is_empty", 0.0) >= 1.0:
        score += 0.20
    return min(score, 0.99)


def label_rules(score: float, threshold: float = RULES_THRESHOLD) -> bool:
    """Return the predicted label for an M0 score."""
    return score >= threshold
