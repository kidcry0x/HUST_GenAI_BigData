"""What the digest LLM may use about a page: its Wikipedia REST summary (lead extract).

``GET https://{lang}.wikipedia.org/api/rest_v1/page/summary/{title}`` counts toward the
Wikimedia API rate limits like the Action API (spec section 4), so requests are paced and a
429 / 503 is retried after ``Retry-After``, as in ``training.rc_api``.
"""

from __future__ import annotations

import logging
import time
from collections.abc import Callable
from dataclasses import asdict, dataclass
from typing import Any
from urllib.parse import quote

import httpx

from wikipulse.config import wiki_to_lang
from wikipulse.training.rc_api import MAX_THROTTLE_RETRIES, THROTTLE_STATUS, _retry_after

log = logging.getLogger(__name__)

MAX_EXTRACT_CHARS = 1500


@dataclass(frozen=True)
class PageSummary:
    """Lead summary of a page; ``found`` is false for deleted / missing pages."""

    wiki: str
    title: str
    url: str
    description: str = ""
    extract: str = ""
    found: bool = True

    def to_dict(self) -> dict[str, Any]:
        """JSON-friendly copy."""
        return asdict(self)


def page_url(wiki: str, title: str) -> str:
    """Desktop URL of an article."""
    return f"https://{wiki_to_lang(wiki)}.wikipedia.org/wiki/{quote(title.replace(' ', '_'))}"


def summary_url(wiki: str, title: str) -> str:
    """REST summary endpoint of an article."""
    slug = quote(title.replace(" ", "_"), safe="")
    return f"https://{wiki_to_lang(wiki)}.wikipedia.org/api/rest_v1/page/summary/{slug}"


def fetch_summary(
    client: httpx.Client,
    wiki: str,
    title: str,
    user_agent: str,
    sleep: Callable[[float], None] = time.sleep,
) -> PageSummary:
    """Fetch one summary; a missing page yields ``found=False`` instead of an error."""
    headers = {"User-Agent": user_agent, "Accept": "application/json"}
    for attempt in range(MAX_THROTTLE_RETRIES + 1):
        response = client.get(summary_url(wiki, title), headers=headers, follow_redirects=True)
        if response.status_code in THROTTLE_STATUS and attempt < MAX_THROTTLE_RETRIES:
            wait = _retry_after(response, attempt)
            log.warning(
                "summary api throttled, backing off",
                extra={"wiki": wiki, "status": response.status_code, "wait_seconds": wait},
            )
            sleep(wait)
            continue
        if response.status_code == 404:
            return PageSummary(wiki=wiki, title=title, url=page_url(wiki, title), found=False)
        response.raise_for_status()
        data = response.json()
        url = data.get("content_urls", {}).get("desktop", {}).get("page") or page_url(wiki, title)
        return PageSummary(
            wiki=wiki,
            title=str(data.get("title") or title),
            url=str(url),
            description=str(data.get("description") or ""),
            extract=str(data.get("extract") or "")[:MAX_EXTRACT_CHARS],
        )
    raise RuntimeError("unreachable")  # pragma: no cover - the loop always returns or raises


def fetch_summaries(
    pages: list[tuple[str, str]],
    user_agent: str,
    requests_per_minute: float,
    client: httpx.Client | None = None,
    sleep: Callable[[float], None] = time.sleep,
) -> dict[tuple[str, str], PageSummary]:
    """Summaries keyed by ``(wiki, title)``; a page that fails is left out (not fatal)."""
    http = client or httpx.Client(timeout=20.0)
    pause = 60.0 / max(requests_per_minute, 0.1)
    out: dict[tuple[str, str], PageSummary] = {}
    for i, (wiki, title) in enumerate(pages):
        if i:
            sleep(pause)
        try:
            out[(wiki, title)] = fetch_summary(http, wiki, title, user_agent, sleep=sleep)
        except (httpx.HTTPError, ValueError) as exc:
            log.warning("summary fetch failed", extra={"wiki": wiki, "error": str(exc)})
    return out
