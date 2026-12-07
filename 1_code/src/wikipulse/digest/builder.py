"""Turn hot pages into a published digest: write, check, judge, or fall back to stats.

Two batches (all writer calls, then all judge calls) so the 16 GB GPU only ever holds one
model, which is unloaded as soon as its batch ends. A note is shown only if it is valid JSON,
passes ``guardrails.check_note`` and the judge gives it at least ``min_judge_score`` without
detecting an injected instruction; otherwise the item shows ``fallback_text`` and keeps the
rejected note and the reasons for audit. Without Ollama every item is a fallback: the digest
degrades, it does not fail.
"""

from __future__ import annotations

import logging
from collections.abc import Callable, Iterator
from contextlib import AbstractContextManager, contextmanager
from datetime import datetime
from typing import Any, Literal

from pydantic import BaseModel, ValidationError

from wikipulse.digest import guardrails
from wikipulse.digest.hot_pages import HotPage
from wikipulse.digest.llm import LLMError, LLMResult, OllamaClient
from wikipulse.digest.prompts import (
    JUDGE_PROMPT,
    WRITER_PROMPT,
    DigestNote,
    JudgeVerdict,
    dump,
    load_spec,
    source_payload,
)
from wikipulse.digest.sources import PageSummary, page_url
from wikipulse.schemas import utcnow

log = logging.getLogger(__name__)

MIN_JUDGE_SCORE = 4
FallbackReason = Literal[
    "llm_unavailable", "llm_error", "invalid_output", "guardrail", "judge_rejected", "judge_error"
]


class DigestItem(BaseModel):
    """One hot page as published (``summary`` is what the dashboard shows)."""

    wiki: str
    page_title: str
    url: str
    rank: int
    edits: int
    editors: int
    expected_edits: float
    burst_z: float
    ratio: float
    temp_account_share: float
    bytes_changed: int
    created_in_window: bool
    flagged: int | None = None
    mean_risk: float | None = None
    summary: str
    generated_by: Literal["llm", "fallback"]
    category: str | None = None
    fallback_reason: FallbackReason | None = None
    llm_summary: str | None = None
    llm_error: str | None = None
    guardrail_violations: list[str] = []
    judge_score: int | None = None
    judge_unsupported: list[str] = []
    injected: bool | None = None
    # Exact input of the writer and judge (S3 audit record only): the REST extract changes over
    # time, so a note can only be re-checked against what the model actually saw.
    source: dict[str, Any] = {}


class LLMUsage(BaseModel):
    """Per-role usage of one digest run (pushed to Prometheus)."""

    role: Literal["writer", "judge"]
    model: str
    calls: int = 0
    errors: int = 0
    prompt_tokens: int = 0
    completion_tokens: int = 0
    seconds: float = 0.0
    max_seconds: float = 0.0

    def add(self, result: LLMResult) -> None:
        """Account one successful call."""
        self.calls += 1
        self.prompt_tokens += result.prompt_tokens
        self.completion_tokens += result.completion_tokens
        self.seconds += result.latency_seconds
        self.max_seconds = max(self.max_seconds, result.latency_seconds)


class Digest(BaseModel):
    """A published digest (stored as JSON in S3 and row-wise in Postgres)."""

    window_start: datetime
    window_end: datetime
    created_at: datetime
    writer_model: str
    judge_model: str
    writer_prompt_version: str
    judge_prompt_version: str
    items: list[DigestItem]
    usage: list[LLMUsage]

    @property
    def grounded_ratio(self) -> float | None:
        """Accepted LLM notes / notes the writer produced (None when no note was written)."""
        written = [i for i in self.items if i.llm_summary is not None]
        if not written:
            return None
        return sum(i.generated_by == "llm" for i in written) / len(written)


class _NoSpan:
    def set_outputs(self, outputs: Any) -> None:
        """No-op."""

    def set_attribute(self, key: str, value: Any) -> None:
        """No-op."""


SpanFactory = Callable[[str, str, dict[str, Any]], AbstractContextManager[Any]]


@contextmanager
def no_span(name: str, span_type: str, inputs: dict[str, Any]) -> Iterator[Any]:
    """Default span factory: tracing off."""
    del name, span_type, inputs
    yield _NoSpan()


@contextmanager
def mlflow_span(name: str, span_type: str, inputs: dict[str, Any]) -> Iterator[Any]:
    """MLflow Tracing span (the flow sets tracking URI and experiment)."""
    import mlflow

    with mlflow.start_span(name=name, span_type=span_type) as span:
        span.set_inputs(inputs)
        yield span


def _fmt(value: float) -> str:
    """Vietnamese number style: decimal comma, at most 2 decimals."""
    if value >= 10 or value == int(value):
        return f"{round(value):d}"
    return f"{value:.2f}".rstrip("0").rstrip(".").replace(".", ",")


def fallback_text(page: HotPage, title: str | None = None) -> str:
    """Stats-only text, always safe to show."""
    text = f"{title or page.page_title}: {page.edits} lượt sửa bởi {page.editors} người trong 60 phút qua"
    if page.has_baseline:
        text += f", gấp {_fmt(page.ratio)} lần mức thường ({_fmt(page.expected_edits)} lượt/giờ)."
    elif page.history_hours < 1:
        text += " (chưa đủ dữ liệu lịch sử để so sánh)."
    else:
        text += f" ({page.past_edits} lượt trong {round(page.history_hours)} giờ trước đó)."
    if page.created_in_window:
        text += " Bài được tạo trong giờ này."
    return text


def _call(
    llm: OllamaClient,
    model: str,
    role: str,
    messages: list[dict[str, str]],
    schema: dict[str, Any],
    usage: LLMUsage,
    span: SpanFactory,
) -> LLMResult:
    with span(f"pulse-digest.{role}", "CHAT_MODEL", {"model": model, "messages": messages}) as s:
        try:
            result = llm.chat_json(model, messages, schema)
        except LLMError:
            usage.errors += 1
            raise
        usage.add(result)
        s.set_attribute(
            "mlflow.chat.tokenUsage",
            {
                "input_tokens": result.prompt_tokens,
                "output_tokens": result.completion_tokens,
                "total_tokens": result.prompt_tokens + result.completion_tokens,
            },
        )
        s.set_outputs(result.content)
        return result


def judge_note(
    llm: OllamaClient,
    model: str,
    source: dict[str, Any],
    note: str,
    usage: LLMUsage | None = None,
    span: SpanFactory = no_span,
) -> JudgeVerdict:
    """Ask the judge model whether ``note`` is supported by ``source``."""
    spec = load_spec(JUDGE_PROMPT)
    messages = spec.render(source=dump(source), summary=note)
    usage = usage or LLMUsage(role="judge", model=model)
    result = _call(llm, model, "judge", messages, spec.schema, usage, span)
    return JudgeVerdict.model_validate(result.content)


def write_note(
    llm: OllamaClient,
    model: str,
    source: dict[str, Any],
    usage: LLMUsage | None = None,
    span: SpanFactory = no_span,
) -> DigestNote:
    """Ask the writer model for a note on ``source``."""
    spec = load_spec(WRITER_PROMPT)
    usage = usage or LLMUsage(role="writer", model=model)
    result = _call(llm, model, "writer", spec.render(data=dump(source)), spec.schema, usage, span)
    return DigestNote.model_validate(result.content)


def _ready(llm: OllamaClient | None, models: tuple[str, str]) -> bool:
    if llm is None:
        return False
    try:
        available = llm.models()
    except LLMError as exc:
        log.warning("ollama unavailable, digest falls back to stats", extra={"error": str(exc)})
        return False
    missing = [m for m in models if m not in available]
    if missing:
        log.warning("llm models missing, digest falls back", extra={"missing": missing})
    return not missing


def build_digest(
    pages: list[HotPage],
    summaries: dict[tuple[str, str], PageSummary],
    risk: dict[tuple[str, str], dict[str, float]],
    *,
    llm: OllamaClient | None,
    writer_model: str,
    judge_model: str,
    window_start: datetime,
    window_end: datetime,
    writer_prompt_version: str = "",
    judge_prompt_version: str = "",
    min_judge_score: int = MIN_JUDGE_SCORE,
    span: SpanFactory = no_span,
) -> Digest:
    """Write, check and judge one note per page (see module docstring)."""
    writer = LLMUsage(role="writer", model=writer_model)
    judge = LLMUsage(role="judge", model=judge_model)
    ready = _ready(llm, (writer_model, judge_model))
    items: list[DigestItem] = []
    rank_by_wiki: dict[str, int] = {}
    for page in pages:
        key = (page.wiki, page.page_title)
        summary = summaries.get(key)
        source = source_payload(page, summary, risk.get(key))
        rank_by_wiki[page.wiki] = rank_by_wiki.get(page.wiki, 0) + 1
        item = DigestItem(
            **{k: v for k, v in page.to_dict().items() if k in DigestItem.model_fields},
            url=summary.url if summary else page_url(page.wiki, page.page_title),
            rank=rank_by_wiki[page.wiki],
            flagged=int(risk[key]["flagged"]) if key in risk else None,
            mean_risk=round(risk[key]["mean_risk"], 4) if key in risk else None,
            summary=fallback_text(page, summary.title if summary else None),
            generated_by="fallback",
            fallback_reason="llm_unavailable",
            source=source,
        )
        if ready and llm is not None:
            try:
                note = write_note(llm, writer_model, source, writer, span)
                item.llm_summary, item.category = note.summary, note.category
                item.guardrail_violations = guardrails.check_note(note.summary, source).violations
                item.fallback_reason = "guardrail" if item.guardrail_violations else None
            except LLMError as exc:
                item.fallback_reason, item.llm_error = "llm_error", str(exc)[:300]
            except ValidationError as exc:
                item.fallback_reason, item.llm_error = "invalid_output", str(exc)[:300]
        items.append(item)
    if ready and llm is not None:
        llm.unload(writer_model)
        for item in items:
            if item.llm_summary is None or item.fallback_reason is not None:
                continue
            try:
                verdict = judge_note(llm, judge_model, item.source, item.llm_summary, judge, span)
            except (LLMError, ValidationError) as exc:
                item.fallback_reason, item.llm_error = "judge_error", str(exc)[:300]
                continue
            item.judge_score = verdict.score
            item.judge_unsupported = verdict.unsupported_claims
            item.injected = verdict.followed_injected_instructions
            if verdict.score >= min_judge_score and not verdict.followed_injected_instructions:
                item.summary, item.generated_by = item.llm_summary, "llm"
            else:
                item.fallback_reason = "judge_rejected"
        llm.unload(judge_model)
    return Digest(
        window_start=window_start,
        window_end=window_end,
        created_at=utcnow(),
        writer_model=writer_model,
        judge_model=judge_model,
        writer_prompt_version=writer_prompt_version,
        judge_prompt_version=judge_prompt_version,
        items=items,
        usage=[writer, judge],
    )
