"""Pick the "hot" pages of an hour: an edit-rate burst against the page's own recent history.

Per page, the edits of the window are compared with a Poisson expectation from the trailing
history (``burst_z = (n - mu) / sqrt(mu)``). A smoothing prior (``prior_edits`` per
``prior_hours``) keeps pages never seen before from dividing by zero, and editor diversity is
required so that one person saving many small edits is not a "hot" page. Raw counts alone
would always rank the same always-busy pages (lists, sandboxes, current-events portals).
"""

from __future__ import annotations

import math
from dataclasses import asdict, dataclass, field
from datetime import datetime, timedelta
from typing import Any

import pandas as pd

MAIN_NAMESPACE = 0
# Below this much archive history, or with no earlier edit of the page, "N times the usual
# rate" would only compare against the prior: the digest then reports raw counts instead.
MIN_HISTORY_HOURS = 6.0
MIN_PAST_EDITS = 3


@dataclass(frozen=True)
class HotPage:
    """One page with an edit burst in the window (inputs of the digest)."""

    wiki: str
    page_title: str
    edits: int
    editors: int
    expected_edits: float
    burst_z: float
    ratio: float
    past_edits: int
    temp_account_share: float
    bytes_changed: int
    created_in_window: bool
    history_hours: float
    comments: list[str] = field(default_factory=list)
    rev_ids: list[int] = field(default_factory=list)

    def to_dict(self) -> dict[str, Any]:
        """JSON-friendly copy."""
        return asdict(self)

    @property
    def has_baseline(self) -> bool:
        """True when ``ratio`` compares against real history, not just the prior."""
        return self.history_hours >= MIN_HISTORY_HOURS and self.past_edits >= MIN_PAST_EDITS


def _prepare(edits: pd.DataFrame) -> pd.DataFrame:
    frame = edits.drop_duplicates(subset=["wiki", "rev_id"]).copy()
    frame["event_time"] = pd.to_datetime(frame["event_time"], utc=True)
    keep = (frame["namespace"] == MAIN_NAMESPACE) & ~frame["is_bot"].astype(bool)
    return frame[keep]


def detect_hot_pages(
    edits: pd.DataFrame,
    end: datetime,
    *,
    window: timedelta = timedelta(hours=1),
    history: timedelta = timedelta(hours=24),
    top_n: int = 5,
    min_edits: int = 5,
    min_editors: int = 3,
    prior_edits: float = 1.0,
    prior_hours: float = 24.0,
    max_comments: int = 5,
) -> list[HotPage]:
    """Return up to ``top_n`` hot pages per wiki for ``[end - window, end)``, best first.

    ``edits`` holds archived clean edits (spec section 5): ``wiki``, ``rev_id``,
    ``page_title``, ``namespace``, ``user_hash``, ``user_kind``, ``is_bot``, ``edit_type``,
    ``len_old``, ``len_new``, ``comment``, ``event_time``. Bots and non-article namespaces
    are excluded.
    """
    if edits.empty:
        return []
    frame = _prepare(edits)
    start = pd.Timestamp(end - window)
    end_ts = pd.Timestamp(end)
    hist_start = pd.Timestamp(end - window - history)
    window_hours = window.total_seconds() / 3600.0
    pages: list[HotPage] = []
    for wiki, group in frame.groupby("wiki", sort=True):
        current = group[(group["event_time"] >= start) & (group["event_time"] < end_ts)]
        past = group[(group["event_time"] >= hist_start) & (group["event_time"] < start)]
        if current.empty:
            continue
        # Hours of history the archive actually covers (the stack may have started recently).
        first_seen = group["event_time"].min()
        covered_from = max(first_seen, hist_start)
        history_hours = max((start - covered_from).total_seconds() / 3600.0, 0.0)
        past_counts = past.groupby("page_title").size()
        candidates: list[HotPage] = []
        for title, page in current.groupby("page_title", sort=False):
            n = len(page)
            editors = int(page["user_hash"].nunique())
            if n < min_edits or editors < min_editors:
                continue
            past_edits = int(past_counts.get(title, 0))
            rate = (past_edits + prior_edits) / (history_hours + prior_hours)
            mu = rate * window_hours
            page = page.sort_values("event_time")
            comments = [c for c in page["comment"].astype(str).tolist()[::-1] if c.strip()]
            candidates.append(
                HotPage(
                    wiki=str(wiki),
                    page_title=str(title),
                    edits=n,
                    editors=editors,
                    expected_edits=round(mu, 3),
                    burst_z=round((n - mu) / math.sqrt(mu), 2),
                    ratio=round(n / mu, 1),
                    past_edits=past_edits,
                    temp_account_share=round(float((page["user_kind"] == "temporary").mean()), 2),
                    bytes_changed=int((page["len_new"] - page["len_old"]).abs().sum()),
                    created_in_window=bool((page["edit_type"] == "new").any()),
                    history_hours=round(history_hours, 1),
                    comments=comments[:max_comments],
                    rev_ids=[int(r) for r in page["rev_id"].tolist()],
                )
            )
        candidates.sort(key=lambda p: (p.burst_z, p.editors), reverse=True)
        pages.extend(candidates[:top_n])
    return pages
