"""Experiment: rebuild the bootstrap dataset D1 from the RC API with full enwiki coverage.

The first D1 (dataset f9e3588b) was fetched at 8 requests/min, and ``max_rows_per_wiki=50 000``
cut enwiki to about 15 hours. With a User-Agent that carries contact info, Wikimedia allows 200
requests/min (the project uses 150). One deep ``list=recentchanges`` request on enwiki takes
about 6 s, so a single serial fetcher stays far below that budget: the range is cut into
one-day slices fetched by a few workers, each serial and paced at ``rate / workers``, so the
total stays under the rate. 27 days keeps the oldest edit inside the 30-day RC retention
(newest edit = now minus the 48-hour label window). The production code does the rest:
``fetch_edits`` (normalization, anonymization, labels), ``build_dataset``, ``save_dataset``.

    python scripts/experiments/build_d1.py --days 27 --workers 8
"""

from __future__ import annotations

import argparse
import json
import math
import sys
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import timedelta
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
from hostenv import RESULTS, load_host_env  # noqa: E402

load_host_env()

from wikipulse.config import get_settings  # noqa: E402
from wikipulse.schemas import CleanEdit, utcnow  # noqa: E402
from wikipulse.storage import s3  # noqa: E402
from wikipulse.training.dataset import build_dataset, save_dataset  # noqa: E402
from wikipulse.training.rc_api import FetchConfig, fetch_edits  # noqa: E402


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--days", type=float, default=27.0)
    parser.add_argument("--slice-days", type=float, default=1.0)
    parser.add_argument("--workers", type=int, default=8)
    args = parser.parse_args()
    settings = get_settings()
    started = time.perf_counter()
    fetched_at = utcnow()
    per_worker_rate = settings.api_requests_per_minute / args.workers
    jobs: list[tuple[str, int, float]] = []
    for wiki in settings.wikis:
        # small wikis in one slice, enwiki in one-day slices
        slices = math.ceil(args.days / args.slice_days) if wiki == "enwiki" else 1
        width = args.days / slices
        jobs += [(wiki, i, width) for i in range(slices)]

    def run(job: tuple[str, int, float]) -> tuple[str, int, list[CleanEdit], dict]:
        wiki, i, width = job
        cfg = FetchConfig(
            wiki=wiki,
            days=width,
            max_rows=10_000_000,
            label_window_hours=settings.label_window_hours,
            requests_per_minute=per_worker_rate,
        )
        now = fetched_at - timedelta(days=i * width)  # slice i: [newest - width, newest]
        edits, labels = fetch_edits(cfg, settings.user_agent, settings.user_hash_salt, now=now)
        return wiki, i, edits, labels

    edits: dict[tuple[str, int], CleanEdit] = {}
    labels: dict[tuple[str, int], int] = {}
    with ThreadPoolExecutor(max_workers=args.workers) as pool:
        futures = [pool.submit(run, job) for job in jobs]
        for done, future in enumerate(as_completed(futures), 1):
            wiki, i, slice_edits, slice_labels = future.result()
            for edit in slice_edits:  # slice borders are inclusive: de-duplicate
                edits[(edit.wiki, edit.rev_id)] = edit
            labels.update(slice_labels)
            elapsed = time.perf_counter() - started
            print(
                f"[{done}/{len(jobs)}] {wiki} slice {i}: {len(slice_edits)} edits "
                f"(total {len(edits)}, {elapsed / 60:.1f} min)",
                flush=True,
            )
    fetch_seconds = time.perf_counter() - started
    bundle = build_dataset(
        list(edits.values()),
        labels,
        source="rc_api",
        warmup_hours=1.0,
        extra={
            "label_definition": "rc_api: mw-reverted tag present at fetch time (edits older than "
            f"{settings.label_window_hours} h)",
            "days": args.days,
            "fetched_at": fetched_at.isoformat(),
            "fetch": {"workers": args.workers, "rate_per_minute": settings.api_requests_per_minute},
        },
    )
    paths = save_dataset(bundle, s3.filesystem_from_settings(settings), settings.s3_bucket)
    elapsed = time.perf_counter() - started
    out = RESULTS / "d1.json"
    out.write_text(
        json.dumps(
            {
                "dataset_id": bundle.dataset_id,
                "days": args.days,
                "fetch_seconds": round(fetch_seconds, 1),
                "seconds": round(elapsed, 1),
                "rows": bundle.manifest.get("rows"),
                "paths": paths,
            },
            indent=2,
        ),
        encoding="utf-8",
    )
    print(f"dataset {bundle.dataset_id} built in {elapsed / 60:.1f} min -> {out}")


if __name__ == "__main__":
    main()
