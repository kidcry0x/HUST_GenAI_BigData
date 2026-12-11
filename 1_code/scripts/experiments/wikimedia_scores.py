"""Experiment: Wikimedia's revert-risk scores for past edits, replayed from EventStreams.

The benchmark of Experiment 1 is Wikimedia's own model on the same validation edits. Its scores
are published on ``mediawiki.page_revert_risk_prediction_change.v1``; EventStreams can replay a
stream from ``?since=<ISO time>`` within its Kafka retention (about 7 days), so no Lift Wing call
is needed. Keeps enwiki and viwiki, stops at ``--until``.

    python scripts/experiments/wikimedia_scores.py --since 2026-12-07T12:00:00Z \
        --until 2026-12-12T14:00:00Z
"""

from __future__ import annotations

import argparse
import json
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
from hostenv import RESULTS, load_host_env  # noqa: E402

load_host_env()

import pandas as pd  # noqa: E402

from wikipulse.config import get_settings  # noqa: E402
from wikipulse.schemas import utcnow  # noqa: E402
from wikipulse.services.benchmark_ingestor import STREAM, score_from_event  # noqa: E402
from wikipulse.sse import MemoryCursorStore, SSEClient  # noqa: E402

WIKIS = frozenset({"enwiki", "viwiki"})


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--since", required=True)
    parser.add_argument("--until", required=True)
    parser.add_argument("--out", default=str(RESULTS / "wikimedia_scores.parquet"))
    args = parser.parse_args()
    until = pd.Timestamp(args.until)
    settings = get_settings()
    client = SSEClient(STREAM, settings.user_agent, MemoryCursorStore(), backfill_since=args.since)
    rows: list[dict[str, object]] = []
    seen = 0
    first_dt: str | None = None
    started = time.perf_counter()
    for event in client.events():
        try:
            data = json.loads(event.data)
        except ValueError:
            continue
        # The stream merges several topics (one per datacenter, plus test and canary events), so
        # times are ordered per topic, not globally: stop on the dense enwiki events only.
        if data.get("wiki_id") not in WIKIS:
            continue
        dt = (data.get("revision") or {}).get("rev_dt") or (data.get("meta") or {}).get("dt")
        if not dt:
            continue
        first_dt = first_dt or dt
        seen += 1
        if data.get("wiki_id") == "enwiki" and pd.Timestamp(dt) > until:
            break
        score = score_from_event(data, WIKIS, utcnow())
        if score is not None:
            rows.append(
                {
                    "wiki": score.wiki,
                    "rev_id": score.rev_id,
                    "wikimedia_score": score.probability,
                    "model_version": score.model_version,
                    "dt": dt,
                }
            )
        if seen % 100_000 == 0:
            rate = seen / (time.perf_counter() - started)
            print(f"{seen} en/vi events ({rate:.0f}/s), now at {dt}, kept {len(rows)}", flush=True)
    frame = pd.DataFrame(rows).drop_duplicates(["wiki", "rev_id"], keep="last")
    frame.to_parquet(args.out, index=False)
    meta = {
        "since_requested": args.since,
        "first_event_dt": first_dt,
        "until": args.until,
        "events_read": seen,
        "scores_kept": len(frame),
        "per_wiki": frame.groupby("wiki").size().to_dict() if len(frame) else {},
        "seconds": round(time.perf_counter() - started, 1),
    }
    Path(args.out).with_suffix(".json").write_text(json.dumps(meta, indent=2), encoding="utf-8")
    print(json.dumps(meta, indent=2))


if __name__ == "__main__":
    main()
