"""Availability of the scoring stream (success criterion "≥ 99 %"), from ``predictions``.

A minute counts as *up* when at least one prediction was written in it (``scored_at``). With about
one in-scope edit per second, every minute of normal operation has predictions, so a minute
without any is downtime. Planned windows (a stop asked for by the team, chaos runs that cut the
network on purpose) are listed with ``--exclude`` and left out of the denominator; every gap
longer than ``--min-gap`` minutes is listed so it can be checked against them.

    python scripts/experiments/availability.py --start "2026-12-13 14:05" \
        --exclude "2026-12-15 00:35/2026-12-15 11:06" --out ../2_results/experiments/availability.json
"""

from __future__ import annotations

import argparse
import json
import sys
from datetime import UTC, datetime, timedelta
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
from hostenv import RESULTS, load_host_env  # noqa: E402

load_host_env()

from wikipulse.config import get_settings  # noqa: E402

QUERY = """
select distinct date_trunc('minute', scored_at) as t
from predictions
where scored_at >= %(start)s and scored_at < %(end)s
"""


def parse(value: str) -> datetime:
    return datetime.fromisoformat(value).replace(tzinfo=UTC)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--start", required=True, help="UTC, e.g. '2026-12-13 14:05'")
    parser.add_argument("--end", help="UTC; default: the current minute")
    parser.add_argument("--exclude", action="append", default=[], help="planned window START/END (UTC)")
    parser.add_argument("--min-gap", type=int, default=2, help="list gaps longer than this (minutes)")
    parser.add_argument("--out", default=str(RESULTS / "availability.json"))
    args = parser.parse_args()

    import psycopg

    start = parse(args.start)
    end = parse(args.end) if args.end else datetime.now(UTC).replace(second=0, microsecond=0)
    with psycopg.connect(get_settings().postgres_dsn) as conn:
        up = {row[0].astimezone(UTC) for row in conn.execute(QUERY, {"start": start, "end": end})}

    windows = [tuple(parse(x) for x in w.split("/")) for w in args.exclude]
    minutes, t = [], start
    while t < end:
        minutes.append(t)
        t += timedelta(minutes=1)
    planned = {m for m in minutes if any(a <= m < b for a, b in windows)}
    counted = [m for m in minutes if m not in planned]
    up_counted = sum(1 for m in counted if m in up)

    gaps, run = [], []
    for m in minutes + [end]:
        if m < end and m not in up:
            run.append(m)
            continue
        if len(run) > args.min_gap:
            gaps.append({
                "from": run[0].isoformat(), "to": (run[-1] + timedelta(minutes=1)).isoformat(),
                "minutes": len(run), "planned_minutes": sum(1 for x in run if x in planned),
            })  # fmt: skip
        run = []

    result = {
        "start": start.isoformat(), "end": end.isoformat(),
        "minutes_total": len(minutes), "minutes_planned": len(planned),
        "minutes_counted": len(counted), "minutes_up": up_counted,
        "availability": up_counted / len(counted) if counted else None,
        "excluded_windows": args.exclude, "gaps": gaps,
    }  # fmt: skip
    Path(args.out).write_text(json.dumps(result, indent=2), encoding="utf-8")
    print(json.dumps({k: v for k, v in result.items() if k != "gaps"}, indent=2))
    for g in gaps:
        print(f"gap {g['from']} -> {g['to']}: {g['minutes']} min ({g['planned_minutes']} planned)")


if __name__ == "__main__":
    main()
