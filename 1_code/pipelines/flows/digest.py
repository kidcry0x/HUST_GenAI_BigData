"""Flow ``pulse-digest``: hourly LLM notes on the pages with unusual edit bursts (spec section 18).

Batch and off the scoring path: if Ollama, MLflow or the summary API fail, the run still
publishes a stats-only digest. Window = the last full hour before ``end`` (default: now).
"""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from typing import Any

import pandas as pd
from prefect import flow, get_run_logger, task
from prefect.cache_policies import NO_CACHE

from wikipulse.config import get_settings
from wikipulse.digest import prompts
from wikipulse.digest.builder import build_digest, mlflow_span
from wikipulse.digest.hot_pages import HotPage, detect_hot_pages
from wikipulse.digest.llm import OllamaClient
from wikipulse.digest.publish import push_digest_metrics, save_digest
from wikipulse.digest.sources import PageSummary, fetch_summaries
from wikipulse.modeling import registry
from wikipulse.storage import postgres, s3

EXPERIMENT = "wikipulse-pulse-digest"
HISTORY = timedelta(hours=24)


def window_end(end: str | None = None) -> datetime:
    """``end`` (ISO) or now, floored to the hour."""
    when = datetime.fromisoformat(end) if end else datetime.now(UTC)
    if when.tzinfo is None:
        when = when.replace(tzinfo=UTC)
    return when.astimezone(UTC).replace(minute=0, second=0, microsecond=0)


@task(name="load-edits", retries=2, retry_delay_seconds=30, cache_policy=NO_CACHE)
def load_edits_task(end: datetime) -> pd.DataFrame:
    """Archived clean edits of the window plus 24 h of history."""
    settings = get_settings()
    fs = s3.filesystem_from_settings(settings)
    start = end - timedelta(hours=1) - HISTORY
    return s3.read_archive(fs, settings.s3_bucket, start.date(), end.date(), settings.wikis)


@task(name="fetch-summaries", cache_policy=NO_CACHE)
def summaries_task(pages: list[HotPage]) -> dict[tuple[str, str], PageSummary]:
    """Wikipedia REST summaries of the hot pages (paced, failures skipped)."""
    settings = get_settings()
    return fetch_summaries(
        [(p.wiki, p.page_title) for p in pages],
        settings.user_agent,
        settings.api_requests_per_minute,
    )


@task(name="page-risk", retries=2, retry_delay_seconds=15, cache_policy=NO_CACHE)
def risk_task(start: datetime, end: datetime) -> dict[tuple[str, str], dict[str, float]]:
    """Revert-risk scores of the window's edits, per page."""
    conn = postgres.connect(get_settings().postgres_dsn)
    try:
        return postgres.fetch_page_risk(conn, start, end)
    finally:
        conn.close()


@task(name="sync-prompts", cache_policy=NO_CACHE)
def sync_prompts_task() -> tuple[str, str]:
    """Register changed prompt files in the MLflow Prompt Registry (best effort)."""
    registry.configure_mlflow(get_settings())
    return (
        prompts.sync_to_registry(prompts.load_spec(prompts.WRITER_PROMPT)),
        prompts.sync_to_registry(prompts.load_spec(prompts.JUDGE_PROMPT)),
    )


@task(name="write-and-judge", cache_policy=NO_CACHE)
def digest_task(
    pages: list[HotPage],
    summaries: dict[tuple[str, str], PageSummary],
    risk: dict[tuple[str, str], dict[str, float]],
    start: datetime,
    end: datetime,
    versions: tuple[str, str],
) -> dict[str, Any]:
    """Build the digest inside one MLflow trace, then store it and push metrics."""
    import mlflow

    settings = get_settings()
    registry.configure_mlflow(settings)
    llm = OllamaClient(settings.ollama_url, timeout=settings.llm_timeout_seconds)
    span = mlflow_span
    try:
        mlflow.set_experiment(EXPERIMENT)
    except Exception:  # noqa: BLE001 - MLflow down: still publish, just without traces
        span = None
    kwargs: dict[str, Any] = {
        "llm": llm,
        "writer_model": settings.llm_model,
        "judge_model": settings.llm_judge_model,
        "window_start": start,
        "window_end": end,
        "writer_prompt_version": versions[0],
        "judge_prompt_version": versions[1],
    }
    if span is None:
        digest = build_digest(pages, summaries, risk, **kwargs)
    else:
        with mlflow.start_span(name="pulse-digest", span_type="CHAIN") as root:
            root.set_inputs({"window_end": end.isoformat(), "pages": len(pages)})
            digest = build_digest(pages, summaries, risk, span=span, **kwargs)
            root.set_outputs({"grounded_ratio": digest.grounded_ratio})
    conn = postgres.connect(settings.postgres_dsn)
    try:
        postgres.init_schema(conn)
        path = save_digest(s3.filesystem_from_settings(settings), settings.s3_bucket, conn, digest)
    finally:
        conn.close()
    push_digest_metrics(settings.pushgateway_url, digest)
    return {
        "window_end": end.isoformat(),
        "path": path,
        "items": len(digest.items),
        "llm_items": sum(i.generated_by == "llm" for i in digest.items),
        "grounded_ratio": digest.grounded_ratio,
        "fallback_reasons": sorted({i.fallback_reason for i in digest.items if i.fallback_reason}),
    }


@flow(name="pulse-digest", log_prints=True)
def pulse_digest_flow(end: str | None = None, top_n: int | None = None) -> dict[str, Any]:
    """Digest of the last full hour before ``end`` (ISO time, default now)."""
    logger = get_run_logger()
    settings = get_settings()
    stop = window_end(end)
    start = stop - timedelta(hours=1)
    edits = load_edits_task(stop)
    pages = detect_hot_pages(edits, stop, top_n=top_n or settings.digest_top_n)
    logger.info("hot pages: %s", [(p.wiki, p.page_title, p.edits, p.burst_z) for p in pages])
    summary = digest_task(
        pages,
        summaries_task(pages),
        risk_task(start, stop),
        start,
        stop,
        sync_prompts_task(),
    )
    logger.info("pulse digest: %s", summary)
    return summary


if __name__ == "__main__":
    pulse_digest_flow()
