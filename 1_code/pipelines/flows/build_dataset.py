"""Flow ``build-dataset``: bootstrap (RC API) or archive (S3 + Postgres labels) -> S3 dataset."""

from __future__ import annotations

from prefect import flow, get_run_logger, task
from prefect.cache_policies import NO_CACHE

from wikipulse.config import get_settings
from wikipulse.storage import postgres, s3
from wikipulse.training.dataset import (
    DatasetBundle,
    build_from_archive,
    build_from_rc_api,
    save_dataset,
)


# No task-level retries: a retry would refetch everything from the start; throttling (429)
# is already retried request by request inside the fetcher.
@task(name="build-from-rc-api", retries=0, cache_policy=NO_CACHE)
def rc_api_task(wikis: list[str], days: float, max_rows_per_wiki: int) -> DatasetBundle:
    """Fetch the bootstrap dataset from the MediaWiki RC API."""
    settings = get_settings()
    return build_from_rc_api(
        wikis,
        days=days,
        max_rows_per_wiki=max_rows_per_wiki,
        user_agent=settings.user_agent,
        salt=settings.user_hash_salt,
        label_window_hours=settings.label_window_hours,
        requests_per_minute=settings.api_requests_per_minute,
    )


@task(name="build-from-archive", retries=1, retry_delay_seconds=60, cache_policy=NO_CACHE)
def archive_task(wikis: list[str], days: float) -> DatasetBundle:
    """Build a dataset from archived clean edits and stream labels."""
    settings = get_settings()
    conn = postgres.connect(settings.postgres_dsn)
    try:
        return build_from_archive(
            s3.filesystem_from_settings(settings),
            settings.s3_bucket,
            conn,
            wikis,
            days=days,
            label_window_hours=settings.label_window_hours,
        )
    finally:
        conn.close()


@task(name="save-dataset", cache_policy=NO_CACHE)
def save_task(bundle: DatasetBundle) -> dict[str, str]:
    """Persist the dataset to S3."""
    settings = get_settings()
    return save_dataset(bundle, s3.filesystem_from_settings(settings), settings.s3_bucket)


@flow(name="build-dataset", log_prints=True)
def build_dataset_flow(
    source: str = "rc_api",
    days: float = 14.0,
    max_rows_per_wiki: int = 50_000,
    wikis: list[str] | None = None,
) -> str:
    """Build and save a training dataset; returns its ``dataset_id``."""
    logger = get_run_logger()
    targets = wikis or get_settings().wikis
    if source == "rc_api":
        bundle = rc_api_task(targets, days, max_rows_per_wiki)
    elif source == "archive":
        bundle = archive_task(targets, days)
    else:
        raise ValueError(f"unknown source {source!r} (expected 'rc_api' or 'archive')")
    paths = save_task(bundle)
    logger.info("dataset %s saved: %s (%s)", bundle.dataset_id, paths, bundle.manifest.get("rows"))
    return bundle.dataset_id


if __name__ == "__main__":
    build_dataset_flow()
