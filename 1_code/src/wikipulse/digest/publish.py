"""Store a digest (S3 JSON with the full audit trail, Postgres rows for Grafana) and push metrics."""

from __future__ import annotations

import time
from typing import Any

import pyarrow.fs as pafs

from wikipulse.digest.builder import Digest
from wikipulse.storage import postgres, s3


def item_rows(digest: Digest) -> list[dict[str, Any]]:
    """Postgres rows of ``digest_items`` (spec section 11)."""
    return [
        {
            "window_end": digest.window_end,
            "wiki": i.wiki,
            "rank": i.rank,
            "page_title": i.page_title,
            "url": i.url,
            "edits": i.edits,
            "editors": i.editors,
            "ratio": i.ratio,
            "flagged": i.flagged,
            "mean_risk": i.mean_risk,
            "summary": i.summary,
            "generated_by": i.generated_by,
            "category": i.category if i.generated_by == "llm" else None,
            "fallback_reason": i.fallback_reason,
            "judge_score": i.judge_score,
            "writer_model": digest.writer_model,
            "writer_prompt_version": digest.writer_prompt_version,
            "created_at": digest.created_at,
        }
        for i in digest.items
    ]


def save_digest(fs: pafs.FileSystem, bucket: str, conn: Any, digest: Digest) -> str:
    """Write the JSON to S3, replace the window's Postgres rows; return the S3 path."""
    path = s3.digest_path(bucket, digest.window_end)
    s3.write_json(fs, path, digest.model_dump(mode="json"))
    postgres.replace_digest_items(conn, digest.window_end, item_rows(digest))
    return path


def push_digest_metrics(gateway: str, digest: Digest) -> None:
    """Push ``wikipulse_digest_*`` gauges (job ``pulse_digest``, spec section 13)."""
    from prometheus_client import CollectorRegistry, Gauge, push_to_gateway

    reg = CollectorRegistry()
    items = Gauge(
        "wikipulse_digest_items",
        "Digest items of the last run",
        ["wiki", "generated_by"],
        registry=reg,
    )
    for wiki in sorted({i.wiki for i in digest.items}):
        for kind in ("llm", "fallback"):
            items.labels(wiki, kind).set(
                sum(i.wiki == wiki and i.generated_by == kind for i in digest.items)
            )
    reasons = Gauge(
        "wikipulse_digest_fallbacks", "Fallback items by reason", ["reason"], registry=reg
    )
    for item in digest.items:
        if item.fallback_reason:
            reasons.labels(item.fallback_reason).inc()
    calls = Gauge("wikipulse_digest_llm_calls", "LLM calls", ["role", "model"], registry=reg)
    errors = Gauge("wikipulse_digest_llm_errors", "Failed calls", ["role", "model"], registry=reg)
    tokens = Gauge(
        "wikipulse_digest_llm_tokens", "Tokens used", ["role", "model", "kind"], registry=reg
    )
    seconds = Gauge(
        "wikipulse_digest_llm_seconds",
        "GPU time of the run (local model: the cost proxy, API cost is 0)",
        ["role", "model"],
        registry=reg,
    )
    slowest = Gauge(
        "wikipulse_digest_llm_max_seconds", "Slowest call", ["role", "model"], registry=reg
    )
    for u in digest.usage:
        calls.labels(u.role, u.model).set(u.calls)
        errors.labels(u.role, u.model).set(u.errors)
        tokens.labels(u.role, u.model, "prompt").set(u.prompt_tokens)
        tokens.labels(u.role, u.model, "completion").set(u.completion_tokens)
        seconds.labels(u.role, u.model).set(round(u.seconds, 3))
        slowest.labels(u.role, u.model).set(round(u.max_seconds, 3))
    ratio = digest.grounded_ratio
    if ratio is not None:
        Gauge(
            "wikipulse_digest_grounded_ratio",
            "LLM notes accepted by guardrails + judge / notes written",
            registry=reg,
        ).set(ratio)
    Gauge("wikipulse_digest_last_success_unixtime", "Last digest run", registry=reg).set(
        time.time()
    )
    push_to_gateway(gateway, job="pulse_digest", registry=reg)
