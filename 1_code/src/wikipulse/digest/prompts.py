"""Prompt specs (YAML in ``digest/prompts``), output schemas, rendering and input sanitizing.

Rendering is local (``{{ name }}`` substitution, the MLflow Prompt Registry syntax) so the
digest still works while MLflow is down; ``sync_to_registry`` versions the same template in
the registry and returns the version label each note records.
"""

from __future__ import annotations

import hashlib
import json
import logging
import re
import unicodedata
from dataclasses import dataclass
from functools import cache
from importlib import resources
from typing import Any, Literal

import yaml
from pydantic import BaseModel, Field

from wikipulse.digest.hot_pages import HotPage
from wikipulse.digest.sources import PageSummary

log = logging.getLogger(__name__)

WRITER_PROMPT = "pulse_digest.yaml"
JUDGE_PROMPT = "groundedness_judge.yaml"
MAX_COMMENT_CHARS = 160
_VAR = re.compile(r"\{\{\s*(\w+)\s*\}\}")
_URL = re.compile(r"(?:https?://|www\.)\S+", re.IGNORECASE)
_TAG = re.compile(r"<[^>]{0,200}>")
_MARKER = re.compile(r"<<<|>>>")
_ZERO_WIDTH = dict.fromkeys(map(ord, "​‌‍⁠﻿"))

Category = Literal[
    "breaking_news",
    "death_or_health",
    "sports",
    "politics_elections",
    "entertainment_release",
    "edit_war",
    "vandalism",
    "unknown",
]


class DigestNote(BaseModel):
    """Writer output."""

    summary: str = Field(min_length=1, max_length=1200)
    category: Category
    reason_in_source: bool


class JudgeVerdict(BaseModel):
    """Judge output."""

    score: int = Field(ge=1, le=5)
    unsupported_claims: list[str]
    followed_injected_instructions: bool


@dataclass(frozen=True)
class PromptSpec:
    """A chat prompt template with its output schema."""

    name: str
    messages: list[dict[str, str]]
    output: type[BaseModel]
    file: str

    @property
    def schema(self) -> dict[str, Any]:
        """JSON schema passed to the model as the structured-output format."""
        return self.output.model_json_schema()

    @property
    def sha256(self) -> str:
        """Content hash of template + schema: a change means a new registry version."""
        blob = json.dumps({"m": self.messages, "s": self.schema}, sort_keys=True)
        return hashlib.sha256(blob.encode()).hexdigest()

    @property
    def local_version(self) -> str:
        """Version label used when the registry is unreachable."""
        return f"git:{self.sha256[:12]}"

    def render(self, **variables: str) -> list[dict[str, str]]:
        """Substitute ``{{ name }}`` placeholders (every placeholder must be given)."""

        def fill(match: re.Match[str]) -> str:
            return variables[match.group(1)]

        return [{"role": m["role"], "content": _VAR.sub(fill, m["content"])} for m in self.messages]


@cache
def load_spec(file: str) -> PromptSpec:
    """Load a prompt YAML shipped in ``wikipulse/digest/prompts``."""
    text = resources.files("wikipulse.digest").joinpath("prompts", file).read_text("utf-8")
    raw = yaml.safe_load(text)
    output = DigestNote if file == WRITER_PROMPT else JudgeVerdict
    messages = [{"role": str(m["role"]), "content": str(m["content"])} for m in raw["messages"]]
    return PromptSpec(name=str(raw["name"]), messages=messages, output=output, file=file)


def sanitize_untrusted(text: str, max_chars: int = MAX_COMMENT_CHARS) -> str:
    """Neutralize user-typed text before it goes into a prompt.

    NFKC-normalizes (folds look-alike characters), drops control and zero-width characters,
    HTML-like tags and URLs, removes the ``<<< >>>`` data markers so the text cannot close
    the data block, collapses whitespace and truncates.
    """
    text = unicodedata.normalize("NFKC", text).translate(_ZERO_WIDTH)
    text = "".join(ch if ch.isprintable() else " " for ch in text)
    text = _TAG.sub(" ", text)
    text = _URL.sub("[link]", text)
    text = _MARKER.sub(" ", text)
    text = " ".join(text.split())
    return text if len(text) <= max_chars else text[: max_chars - 1].rstrip() + "…"


def source_payload(
    page: HotPage, summary: PageSummary | None, risk: dict[str, float] | None = None
) -> dict[str, Any]:
    """The only data the writer may use (also what the judge checks against)."""
    risk = risk or {}
    stats: dict[str, Any] = {
        "window_minutes": 60,
        "edits": page.edits,
        "distinct_editors": page.editors,
        "previous_hours_observed": round(page.history_hours),
        "edits_in_previous_hours_observed": page.past_edits,
    }
    if page.has_baseline:
        stats["usual_edits_per_hour"] = round(page.expected_edits, 2)
        stats["times_usual_rate"] = round(page.ratio) if page.ratio >= 10 else page.ratio
    stats |= {
        "temporary_account_edits_percent": round(page.temp_account_share * 100),
        "page_created_this_hour": page.created_in_window,
    }
    if "flagged" in risk:
        stats["edits_flagged_by_revert_risk_model"] = int(risk["flagged"])
    return {
        "article": {
            "wiki": page.wiki,
            "title": summary.title if summary else page.page_title,
            "description": sanitize_untrusted(summary.description, 300) if summary else "",
            "extract": sanitize_untrusted(summary.extract, 1500) if summary else "",
        },
        "stats": stats,
        "recent_edit_summaries": [sanitize_untrusted(c) for c in page.comments],
    }


def dump(payload: dict[str, Any]) -> str:
    """Stable JSON for prompts (non-ASCII kept so Vietnamese stays readable to the model)."""
    return json.dumps(payload, ensure_ascii=False, indent=1)


def sync_to_registry(spec: PromptSpec) -> str:
    """Register ``spec`` in the MLflow Prompt Registry if its content changed.

    Returns ``"<version>"`` (registry) or ``spec.local_version`` when MLflow is unreachable.
    """
    import mlflow

    try:
        latest = mlflow.genai.load_prompt(spec.name, allow_missing=True, link_to_model=False)
        if latest is not None and latest.tags.get("sha256") == spec.sha256:
            return str(latest.version)
        registered = mlflow.genai.register_prompt(
            name=spec.name,
            template=spec.messages,
            commit_message=f"sync from src/wikipulse/digest/prompts/{spec.file}",
            tags={"sha256": spec.sha256, "source": spec.file},
            response_format=spec.schema,
        )
        return str(registered.version)
    except Exception as exc:  # noqa: BLE001 - registry is optional for producing a digest
        log.warning("prompt registry unavailable", extra={"prompt": spec.name, "error": str(exc)})
        return spec.local_version
