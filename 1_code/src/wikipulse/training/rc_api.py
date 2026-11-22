"""Polite MediaWiki ``list=recentchanges`` fetcher for the bootstrap dataset.

Follows API etiquette: descriptive User-Agent, ``maxlag=5``, ``formatversion=2``,
``rclimit=500``, continuation tokens, requests in series, retry on maxlag, and the
Wikimedia API rate limits (new in 2026, enforced per minute): a User-Agent without
contact information is "unidentified" and limited to 10 requests/minute, a compliant
one (with a URL or e-mail) to 200. Requests are paced to ``requests_per_minute`` and
429/503 answers are retried after ``Retry-After`` (exponential back-off otherwise).
See https://www.mediawiki.org/wiki/Wikimedia_APIs/Rate_limits
Only edits older than the label window are fetched, so their ``mw-reverted`` tag
has had time to appear (bootstrap label approximation, spec section 8).
"""

from __future__ import annotations

import time
from collections.abc import Callable, Iterator
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Any

import httpx

from wikipulse.config import wiki_to_lang
from wikipulse.logging import get_logger
from wikipulse.normalize import NormalizationError, from_rc_api, rc_api_is_reverted
from wikipulse.schemas import CleanEdit, utcnow

log = get_logger(__name__)

RC_PROPS = "title|ids|sizes|flags|user|timestamp|comment|tags"
MAX_MAXLAG_RETRIES = 5
MAX_THROTTLE_RETRIES = 6
THROTTLE_STATUS = {429, 503}


def api_url(wiki: str) -> str:
    """``enwiki`` -> ``https://en.wikipedia.org/w/api.php``."""
    return f"https://{wiki_to_lang(wiki)}.wikipedia.org/w/api.php"


def _iso(ts: datetime) -> str:
    return ts.strftime("%Y-%m-%dT%H:%M:%SZ")


@dataclass
class FetchConfig:
    """Parameters of one bootstrap fetch."""

    wiki: str
    days: float = 14.0
    max_rows: int = 50_000
    label_window_hours: int = 48
    requests_per_minute: float = 8.0
    rclimit: int = 500

    @property
    def pause_seconds(self) -> float:
        """Pause between two requests so the pace stays under ``requests_per_minute``."""
        return 60.0 / max(self.requests_per_minute, 0.1)


def _retry_after(response: httpx.Response, attempt: int) -> float:
    """Seconds to wait after a throttled answer: ``Retry-After`` or 5 s x 2^attempt."""
    value = response.headers.get("Retry-After", "")
    try:
        return max(float(value), 1.0)
    except ValueError:
        return min(5.0 * 2**attempt, 300.0)


def base_params(cfg: FetchConfig, now: datetime) -> dict[str, Any]:
    """Query parameters: newest edit = now - label window, oldest = that minus ``days``."""
    newest = now - timedelta(hours=cfg.label_window_hours)
    oldest = newest - timedelta(days=cfg.days)
    return {
        "action": "query",
        "list": "recentchanges",
        "format": "json",
        "formatversion": 2,
        "maxlag": 5,
        "rcnamespace": 0,
        "rctype": "edit|new",
        "rcshow": "!bot",
        "rcprop": RC_PROPS,
        "rclimit": cfg.rclimit,
        "rcdir": "older",
        "rcstart": _iso(newest),
        "rcend": _iso(oldest),
    }


def iter_rc_items(
    cfg: FetchConfig,
    user_agent: str,
    client: httpx.Client | None = None,
    sleep: Callable[[float], None] = time.sleep,
    now: datetime | None = None,
) -> Iterator[dict[str, Any]]:
    """Yield raw RC API items (newest first) until ``max_rows`` or the range is exhausted."""
    http = client or httpx.Client(timeout=30.0)
    params = base_params(cfg, now or utcnow())
    headers = {"User-Agent": user_agent, "Accept-Encoding": "gzip"}
    yielded = 0
    maxlag_retries = 0
    throttle_retries = 0
    while True:
        response = http.get(api_url(cfg.wiki), params=params, headers=headers)
        if response.status_code in THROTTLE_STATUS and throttle_retries < MAX_THROTTLE_RETRIES:
            wait = _retry_after(response, throttle_retries)
            throttle_retries += 1
            log.warning(
                "api throttled, backing off",
                extra={"wiki": cfg.wiki, "status": response.status_code, "wait_seconds": wait},
            )
            sleep(wait)
            continue
        response.raise_for_status()
        throttle_retries = 0
        data = response.json()
        error = data.get("error")
        if error:
            if error.get("code") == "maxlag" and maxlag_retries < MAX_MAXLAG_RETRIES:
                maxlag_retries += 1
                sleep(float(response.headers.get("Retry-After", 5)))
                continue
            raise RuntimeError(f"MediaWiki API error: {error}")
        maxlag_retries = 0
        for item in data.get("query", {}).get("recentchanges", []):
            yield item
            yielded += 1
            if yielded >= cfg.max_rows:
                return
        if "continue" not in data:
            return
        params = {**params, **data["continue"]}
        sleep(cfg.pause_seconds)


def fetch_edits(
    cfg: FetchConfig,
    user_agent: str,
    salt: str,
    client: httpx.Client | None = None,
    sleep: Callable[[float], None] = time.sleep,
    now: datetime | None = None,
) -> tuple[list[CleanEdit], dict[tuple[str, int], int]]:
    """Fetch and normalize edits; return ``(edits, labels)`` with ``labels[(wiki, rev_id)] = y``."""
    received_at = now or utcnow()
    edits: list[CleanEdit] = []
    labels: dict[tuple[str, int], int] = {}
    skipped = 0
    for item in iter_rc_items(cfg, user_agent, client=client, sleep=sleep, now=received_at):
        try:
            edit = from_rc_api(item, cfg.wiki, received_at, salt)
        except (NormalizationError, ValueError):
            skipped += 1
            continue
        edits.append(edit)
        labels[(edit.wiki, edit.rev_id)] = int(rc_api_is_reverted(item))
    log.info(
        "rc api fetch done",
        extra={
            "wiki": cfg.wiki,
            "rows": len(edits),
            "skipped": skipped,
            "positives": sum(labels.values()),
        },
    )
    return edits, labels
