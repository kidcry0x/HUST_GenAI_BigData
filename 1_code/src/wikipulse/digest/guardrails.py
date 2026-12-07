"""Deterministic checks a note must pass before it can be shown (cheap, run before the judge).

- no links (the dashboard adds the article link itself);
- 1 to 4 sentences, bounded length;
- every number in the note appears in the source: catches invented dates, ages and counts,
  the most common hallucination on breaking-news pages. Allowed: rounding to a whole number,
  a round approximation within 5 % ("hơn 2.700" for 2,712) and month numbers of month names
  in the source ("tháng 11" for "November", Vietnamese months are numbered);
- no verbatim copy of an edit summary (6+ consecutive words): user-typed text, possibly a
  prompt injection or vandalism, must never be echoed to the dashboard.
"""

from __future__ import annotations

import json
import re
from dataclasses import dataclass, field
from typing import Any

MAX_CHARS = 700
MAX_SENTENCES = 4
SHINGLE_WORDS = 6
_URL = re.compile(r"(?:https?://|www\.)|\b[\w-]+\.(?:com|org|net|io|vn|ru)\b", re.IGNORECASE)
_NUMBER = re.compile(r"\d+(?:[.,]\d+)*")
_SENTENCE_END = re.compile(r"[.!?…]+(?:\s|$)")
_WORD = re.compile(r"\w+", re.UNICODE)
_MONTHS = [
    "january",
    "february",
    "march",
    "april",
    "may",
    "june",
    "july",
    "august",
    "september",
    "october",
    "november",
    "december",
]
_MONTH_NAME = re.compile(r"\b(" + "|".join(_MONTHS) + r")\b", re.IGNORECASE)
APPROX_TOLERANCE = 0.05


@dataclass(frozen=True)
class GuardrailResult:
    """``passed`` is false when there is at least one violation."""

    violations: list[str] = field(default_factory=list)

    @property
    def passed(self) -> bool:
        """True when the note may go on to the judge."""
        return not self.violations


def _readings(token: str) -> set[float]:
    """Possible values of a number written in English or Vietnamese style."""
    out = {float(token.replace(",", "").replace(".", ""))}
    for decimal, thousands in ((".", ","), (",", ".")):
        head, sep, tail = token.rpartition(decimal)
        if sep and tail and len(tail) != 3:  # "1.234" / "1,234" are thousands, not decimals
            try:
                out.add(float(head.replace(thousands, "") + "." + tail))
            except ValueError:  # mixed separators in an unexpected order
                continue
    return out


def _source_numbers(source: Any) -> set[float]:
    numbers: set[float] = set()
    text = json.dumps(source, ensure_ascii=False)
    for token in _NUMBER.findall(text):
        numbers |= _readings(token)
    numbers |= {float(_MONTHS.index(m.lower()) + 1) for m in _MONTH_NAME.findall(text)}
    return numbers


def _supported(value: float, known: set[float]) -> bool:
    round_number = value >= 100 and value % 10 == 0
    return any(
        abs(value - k) <= 0.5 or (round_number and abs(value - k) <= APPROX_TOLERANCE * k)
        for k in known
    )


def _shingles(text: str, n: int = SHINGLE_WORDS) -> set[tuple[str, ...]]:
    words = [w.casefold() for w in _WORD.findall(text)]
    return {tuple(words[i : i + n]) for i in range(len(words) - n + 1)}


def check_note(summary: str, source: dict[str, Any]) -> GuardrailResult:
    """Run every check of the module docstring against ``source`` (the writer's data)."""
    violations: list[str] = []
    text = summary.strip()
    if not text:
        return GuardrailResult(["empty note"])
    if len(text) > MAX_CHARS:
        violations.append(f"too long ({len(text)} > {MAX_CHARS} chars)")
    sentences = len(_SENTENCE_END.findall(text + " "))
    if sentences > MAX_SENTENCES:
        violations.append(f"too many sentences ({sentences} > {MAX_SENTENCES})")
    if _URL.search(text):
        violations.append("contains a link")
    known = _source_numbers(source)
    for token in _NUMBER.findall(text):
        if not any(_supported(v, known) for v in _readings(token)):
            violations.append(f"number {token} not in the source")
    note_shingles = _shingles(text)
    for comment in source.get("recent_edit_summaries", []):
        if note_shingles & _shingles(str(comment)):
            violations.append("copies an edit summary verbatim")
            break
    return GuardrailResult(violations)
