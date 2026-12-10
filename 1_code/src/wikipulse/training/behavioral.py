"""Behavioral tests (CheckList-style MFT / DIR) for revert-risk models (spec section 9).

All tests perturb real validation rows and only touch feature columns, so they work for
any model exposing ``score(frame) -> array``.
"""

from __future__ import annotations

import math
from collections.abc import Callable
from dataclasses import asdict, dataclass
from typing import Any

import numpy as np
import pandas as pd

from wikipulse.features import FEATURE_COLUMNS, MAX_GAP_SECONDS

ScoreFn = Callable[[pd.DataFrame], np.ndarray]

MFT_MIN_PASS_RATE = 0.9
DIR_MIN_PASS_RATE = 0.8
EPSILON = 1e-9


@dataclass
class BehavioralResult:
    """Outcome of one behavioral test."""

    name: str
    kind: str
    passed: bool
    pass_rate: float
    required: float
    n: int
    detail: str = ""


def _sample(base: pd.DataFrame, n: int, seed: int) -> pd.DataFrame:
    rows = base[FEATURE_COLUMNS].astype(float)
    if len(rows) > n:
        rows = rows.sample(n=n, random_state=seed)
    return rows.reset_index(drop=True)


def _set_size(
    frame: pd.DataFrame, len_old: pd.Series | float, len_new: pd.Series | float
) -> pd.DataFrame:
    """Rewrite the size-derived features consistently with ``features.edit_features``."""
    out = frame.copy()
    old = pd.Series(len_old, index=out.index, dtype=float)
    new = pd.Series(len_new, index=out.index, dtype=float)
    delta = new - old
    out["bytes_delta"] = delta
    out["abs_bytes_delta"] = delta.abs()
    out["log_abs_bytes_delta"] = np.log1p(delta.abs())
    out["rel_bytes_delta"] = (delta / old.clip(lower=1)).clip(-1.0, 10.0)
    out["len_new"] = new
    out["is_new_page"] = 0.0
    return out


def _as_unregistered(frame: pd.DataFrame) -> pd.DataFrame:
    """A logged-out editor. Since 2025 enwiki/viwiki give logged-out editors a temporary
    account (``~2026-...``) instead of showing their IP: the training data has no IP edits,
    so an "IP anonymous" probe would be an unseen feature combination, not a realistic edit."""
    out = frame.copy()
    out["is_anonymous"] = 0.0
    out["is_temp_account"] = 1.0
    # A *fresh* temporary account: the sampled base rows keep their own editor history, and
    # copying a prolific registered editor's (e.g. 950 edits/24 h) onto a temporary account
    # builds an impossible probe (first training run: 23 % of MFT probes looked like that).
    out["user_edits_1h"] = 0.0
    out["user_edits_24h"] = 0.0
    out["secs_since_user_last_edit"] = float(MAX_GAP_SECONDS)
    return out


def _empty_comment(frame: pd.DataFrame) -> pd.DataFrame:
    out = frame.copy()
    out["comment_length"] = 0.0
    out["comment_is_empty"] = 1.0
    out["comment_is_section_edit"] = 0.0
    out["comment_has_revert_keyword"] = 0.0
    return out


def mft_page_blanking(
    score: ScoreFn, base: pd.DataFrame, threshold: float, seed: int = 0
) -> BehavioralResult:
    """Unregistered page blanking (len_new ~ 0, >= 5000 bytes removed, no summary) is flagged."""
    rows = _sample(base, 100, seed)
    rng = np.random.default_rng(seed)
    len_old = pd.Series(rng.integers(5_000, 60_000, len(rows)), dtype=float)
    blanked = _empty_comment(
        _as_unregistered(_set_size(rows, len_old, rng.integers(0, 50, len(rows))))
    )
    scores = score(blanked)
    rate = float(np.mean(scores >= threshold)) if len(scores) else 0.0
    return BehavioralResult(
        "mft_unregistered_page_blanking",
        "MFT",
        rate >= MFT_MIN_PASS_RATE,
        rate,
        MFT_MIN_PASS_RATE,
        len(rows),
        f"threshold={threshold:.4f}",
    )


def dir_more_removed_bytes(score: ScoreFn, base: pd.DataFrame, seed: int = 0) -> BehavioralResult:
    """For unregistered editors, removing more bytes must not lower the score."""
    rows = _as_unregistered(_sample(base, 200, seed))
    rng = np.random.default_rng(seed + 1)
    len_old = pd.Series(rng.integers(2_000, 50_000, len(rows)), dtype=float)
    small = rng.uniform(0.0, 0.3, len(rows))
    large = np.minimum(small + rng.uniform(0.2, 0.7, len(rows)), 1.0)
    less = _set_size(rows, len_old, len_old * (1 - small))
    more = _set_size(rows, len_old, len_old * (1 - large))
    rate = float(np.mean(score(more) >= score(less) - EPSILON)) if len(rows) else 0.0
    return BehavioralResult(
        "dir_more_removed_bytes_not_lower",
        "DIR",
        rate >= DIR_MIN_PASS_RATE,
        rate,
        DIR_MIN_PASS_RATE,
        len(rows),
    )


def dir_unregistered_vs_registered(
    score: ScoreFn, base: pd.DataFrame, seed: int = 0
) -> BehavioralResult:
    """The same edit by an unregistered editor scores >= a registered user with a history."""
    rows = _sample(base, 200, seed + 2)
    anon = _as_unregistered(rows)
    anon["user_edits_1h"] = 0.0
    anon["user_edits_24h"] = 0.0
    anon["secs_since_user_last_edit"] = float(MAX_GAP_SECONDS)
    registered = rows.copy()
    registered["is_anonymous"] = 0.0
    registered["is_temp_account"] = 0.0
    registered["user_edits_1h"] = 5.0
    registered["user_edits_24h"] = 40.0
    registered["secs_since_user_last_edit"] = 600.0
    rate = float(np.mean(score(anon) >= score(registered) - EPSILON)) if len(rows) else 0.0
    return BehavioralResult(
        "dir_unregistered_ge_registered",
        "DIR",
        rate >= DIR_MIN_PASS_RATE,
        rate,
        DIR_MIN_PASS_RATE,
        len(rows),
    )


def range_and_determinism(score: ScoreFn, base: pd.DataFrame, seed: int = 0) -> BehavioralResult:
    """Scores lie in [0, 1] and identical inputs give identical scores."""
    rows = _sample(base, 200, seed + 3)
    first, second = score(rows), score(rows.copy())
    in_range = bool(np.all((first >= 0) & (first <= 1)) and not np.any(np.isnan(first)))
    same = bool(np.array_equal(first, second))
    passed = in_range and same
    return BehavioralResult(
        "range_and_determinism",
        "INV",
        passed,
        1.0 if passed else 0.0,
        1.0,
        len(rows),
        f"in_range={in_range} deterministic={same}",
    )


def run_behavioral_tests(
    score: ScoreFn, base: pd.DataFrame, threshold: float, seed: int = 42
) -> dict[str, Any]:
    """Run all behavioral tests; ``all_passed`` drives the promotion gate."""
    results = [
        mft_page_blanking(score, base, threshold, seed),
        dir_more_removed_bytes(score, base, seed),
        dir_unregistered_vs_registered(score, base, seed),
        range_and_determinism(score, base, seed),
    ]
    payload = [asdict(r) for r in results]
    for item in payload:
        if isinstance(item["pass_rate"], float) and math.isnan(item["pass_rate"]):
            item["pass_rate"] = None
    return {"all_passed": all(r.passed for r in results), "tests": payload, "threshold": threshold}
