"""Experiment 5: lost and duplicate events of the chaos runs (``chaos_compose.sh``).

Independent recorder: after the session, the ``recentchange`` stream is replayed from
EventStreams (``?since=``), outside the stack, and filtered with the validator's scope rules
(enwiki/viwiki, type edit/new, namespace 0, not bot). An in-scope edit is *lost* if it has no row
in ``predictions``. Each lost edit is attributed to the run whose window [start - 30 s, end]
contains its event time; the rest is the baseline. *Duplicates* are second and later copies of
the same (wiki, rev_id) in ``wiki.edits.clean`` (read from Kafka), i.e. copies the dedup let
through; the copies dropped by the validator come from Prometheus
(``wikipulse_validator_events_total{outcome="duplicate"}``). For C4 the recovery is also measured
from ``predictions``: first fallback score after the kill and first model score after that.

    python scripts/experiments/chaos_loss.py
    # kind (TARGET=k8s runs; cluster Postgres port-forwarded to 25432):
    python scripts/experiments/chaos_loss.py --runs ../2_results/experiments/chaos_k8s/runs.jsonl \
        --out ../2_results/experiments/chaos_k8s/summary.json --prometheus http://localhost:30090 \
        --dsn postgresql://USER:PASSWORD@localhost:25432/wikipulse \
        --kafka-pod keda-replay --kafka wikipulse-kafka-bootstrap:9092
"""

from __future__ import annotations

import argparse
import json
import sys
import time
from collections import Counter, defaultdict
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

sys.path.insert(0, str(Path(__file__).resolve().parent))
from hostenv import RESULTS, load_host_env  # noqa: E402

load_host_env()

import httpx  # noqa: E402
import numpy as np  # noqa: E402

from wikipulse.config import get_settings  # noqa: E402
from wikipulse.sse import MemoryCursorStore, SSEClient  # noqa: E402

STREAM = "recentchange"  # SSEClient prepends https://stream.wikimedia.org/v2/stream/
CHAOS = RESULTS / "chaos"
WIKIS = frozenset({"enwiki", "viwiki"})


def iso(ms: float) -> str:
    return datetime.fromtimestamp(ms / 1000, UTC).strftime("%Y-%m-%dT%H:%M:%SZ")


def record_stream(
    since_ms: float, until_ms: float, user_agent: str
) -> dict[tuple[str, int], float]:
    """In-scope edits of the stream between the two times: (wiki, rev_id) -> event time (ms)."""
    errors = 0

    def on_connect() -> None:
        nonlocal errors
        errors = 0  # count consecutive failures only
        print("connected to EventStreams", flush=True)

    def on_disconnect(error: Exception | None) -> None:
        nonlocal errors
        errors += 1
        if errors > 20:
            raise RuntimeError(f"EventStreams replay keeps failing: {error}")

    client = SSEClient(
        STREAM,
        user_agent,
        MemoryCursorStore(),
        backfill_since=iso(since_ms),
        on_connect=on_connect,
        on_disconnect=on_disconnect,
    )
    edits: dict[tuple[str, int], float] = {}
    past_end = 0
    seen = 0
    for event in client.events():
        try:
            data = json.loads(event.data)
        except ValueError:
            continue
        meta = data.get("meta") or {}
        dt = meta.get("dt")
        if not dt or meta.get("domain") == "canary":
            continue
        ms = datetime.fromisoformat(dt.replace("Z", "+00:00")).timestamp() * 1000
        seen += 1
        if seen % 200_000 == 0:
            print(f"  replayed {seen} events, up to {dt}, {len(edits)} in scope", flush=True)
        if data.get("wiki") == "enwiki" and ms > until_ms:
            past_end += 1  # topics are merged, so allow a few late events of other partitions
            if past_end > 2000:
                break
            continue
        if ms < since_ms or ms > until_ms or data.get("wiki") not in WIKIS:
            continue
        if data.get("type") not in ("edit", "new") or data.get("namespace") != 0 or data.get("bot"):
            continue
        rev = (data.get("revision") or {}).get("new")
        if rev:
            edits[(data["wiki"], int(rev))] = ms
    return edits


def scored(keys: list[tuple[str, int]], dsn: str) -> set[tuple[str, int]]:
    import psycopg

    found: set[tuple[str, int]] = set()
    with psycopg.connect(dsn) as conn:
        for wiki in WIKIS:
            ids = [rev for w, rev in keys if w == wiki]
            for i in range(0, len(ids), 5000):
                rows = conn.execute(
                    "select rev_id from predictions where wiki = %s and rev_id = any(%s)",
                    (wiki, ids[i : i + 5000]),
                ).fetchall()
                found.update((wiki, int(r[0])) for r in rows)
    return found


def clean_duplicates(
    since_ms: float, until_ms: float, bootstrap: str
) -> list[tuple[float, str, int]]:
    """(timestamp ms, wiki, rev_id) of every second+ copy of a key in wiki.edits.clean."""
    from confluent_kafka import Consumer, TopicPartition

    consumer = Consumer(
        {
            "bootstrap.servers": bootstrap,
            "group.id": f"chaos-audit-{int(time.time())}",
            "enable.auto.commit": False,
            "auto.offset.reset": "earliest",
        }
    )
    topic = "wiki.edits.clean"
    partitions = consumer.list_topics(topic, timeout=10).topics[topic].partitions
    starts = consumer.offsets_for_times(
        [TopicPartition(topic, p, int(since_ms)) for p in partitions], timeout=10
    )
    consumer.assign([tp for tp in starts if tp.offset >= 0])
    seen: Counter[tuple[str, int]] = Counter()
    dupes: list[tuple[float, str, int]] = []
    idle = 0
    while idle < 5:
        msg = consumer.poll(1.0)
        if msg is None:
            idle += 1
            continue
        idle = 0
        if msg.error():
            continue
        ts = float(msg.timestamp()[1])
        if ts > until_ms:
            continue
        try:
            value = json.loads(msg.value())
        except ValueError:
            continue
        key = (str(value.get("wiki")), int(value.get("rev_id") or 0))
        seen[key] += 1
        if seen[key] > 1:
            dupes.append((ts, *key))
    consumer.close()
    return dupes


def clean_duplicates_in_pod(
    since_ms: float, until_ms: float, pod: str, namespace: str, bootstrap: str
) -> list[tuple[float, str, int]]:
    """clean_duplicates run inside a pod of the kind cluster (its Kafka is not exposed)."""
    import inspect
    import subprocess

    code = "\n".join(
        [
            "import json, sys, time",
            "from collections import Counter",
            inspect.getsource(clean_duplicates),
            "print(json.dumps(clean_duplicates(float(sys.argv[1]), float(sys.argv[2]), sys.argv[3])))",
        ]
    )
    out = subprocess.run(
        ["kubectl", "-n", namespace, "exec", "-i", pod, "--", "python", "-",
         str(since_ms), str(until_ms), bootstrap],
        input=code.encode(), capture_output=True, check=True, timeout=3600,
    ).stdout  # fmt: skip
    return [(float(t), str(w), int(r)) for t, w, r in json.loads(out)]


def _prom_value(query: str, at_ms: float, prom: str) -> float | None:
    """Instant query at a time; ``None`` when the result is empty."""
    r = httpx.get(f"{prom}/api/v1/query", params={"query": query, "time": at_ms / 1000})
    result = r.json()["data"]["result"]
    return float(result[0]["value"][1]) if result else None


def prom_increase(promql_counter: str, start_ms: float, end_ms: float, prom: str) -> float | None:
    """Increase of a counter over the run window.

    A labelled counter only exists after its first increment, and ``increase()`` does not count a
    series' first sample: when the series is born inside the window, its value at the end is the
    increase (a freshly restarted validator on kind had no ``duplicate`` series yet).
    """
    seconds = max(int((end_ms - start_ms) / 1000), 30)
    try:
        if _prom_value(f"sum({promql_counter})", start_ms, prom) is None:
            return _prom_value(f"sum({promql_counter})", end_ms, prom) or 0.0
        increase = _prom_value(f"sum(increase({promql_counter}[{seconds}s]))", end_ms, prom)
        return increase or 0.0
    except Exception:
        return None


def c4_recovery(run: dict[str, Any], dsn: str) -> dict[str, Any]:
    import psycopg

    t0 = datetime.fromtimestamp(run["start_ms"] / 1000, UTC)
    t1 = datetime.fromtimestamp(run["end_ms"] / 1000, UTC)
    with psycopg.connect(dsn) as conn:
        first_fb = conn.execute(
            "select min(scored_at) from predictions where source <> 'model' and scored_at between %s and %s",
            (t0, t1),
        ).fetchone()[0]
        back = None
        if first_fb is not None:
            back = conn.execute(
                "select min(scored_at) from predictions where source = 'model' and scored_at > %s",
                (first_fb,),
            ).fetchone()[0]
        by_source = dict(
            conn.execute(
                "select source, count(*) from predictions where scored_at between %s and %s group by source",
                (t0, back or t1),
            ).fetchall()
        )
    return {
        "first_fallback_s": (first_fb - t0).total_seconds() if first_fb else None,
        "back_on_model_s": (back - t0).total_seconds() if back else None,
        "scored_by_source_during_outage": by_source,
    }


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--runs", default=str(CHAOS / "runs.jsonl"))
    parser.add_argument("--out", default=str(CHAOS / "summary.json"))
    parser.add_argument("--prometheus", default="http://localhost:9090")
    parser.add_argument("--kafka", default="localhost:9094")
    parser.add_argument("--dsn", help="Postgres DSN (default: the Compose stack's, from .env)")
    parser.add_argument(
        "--kafka-pod",
        help="kind: read wiki.edits.clean from inside this pod (app image); --kafka is then the "
        "in-cluster bootstrap, e.g. wikipulse-kafka-bootstrap:9092",
    )
    parser.add_argument("--namespace", default="wikipulse")
    parser.add_argument(
        "--extra-window",
        action="append",
        default=[],
        help="ID,START,END (ISO UTC) of an outage that was not run by chaos_compose.sh",
    )
    args = parser.parse_args()
    runs = [json.loads(line) for line in Path(args.runs).read_text().splitlines() if line.strip()]
    for spec in args.extra_window:
        sid, start, end = spec.split(",")
        runs.append(
            {
                "id": sid,
                "run": 1,
                "rc": 0,
                "start_ms": datetime.fromisoformat(start.replace("Z", "+00:00")).timestamp() * 1000,
                "end_ms": datetime.fromisoformat(end.replace("Z", "+00:00")).timestamp() * 1000,
                "mttr_s": None,
            }
        )
    settings = get_settings()
    since = min(r["start_ms"] for r in runs) - 120_000
    until = max(r["end_ms"] for r in runs)
    print(f"session {iso(since)} .. {iso(until)}, {len(runs)} runs", flush=True)

    edits = record_stream(since, until, settings.user_agent)
    dsn = args.dsn or settings.postgres_dsn
    found = scored(list(edits), dsn)
    lost = {k: t for k, t in edits.items() if k not in found}
    if args.kafka_pod:
        dupes = clean_duplicates_in_pod(since, until, args.kafka_pod, args.namespace, args.kafka)
    else:
        dupes = clean_duplicates(since, until, args.kafka)
    print(
        f"recorded {len(edits)} in-scope edits, {len(lost)} without prediction, "
        f"{len(dupes)} duplicate copies in wiki.edits.clean",
        flush=True,
    )

    def owner(ms: float) -> int | None:
        for i, r in enumerate(runs):
            if r["start_ms"] - 30_000 <= ms <= r["end_ms"]:
                return i
        return None

    lost_by_run: Counter[int | None] = Counter(owner(t) for t in lost.values())
    dup_by_run: Counter[int | None] = Counter(owner(t) for t, _, _ in dupes)
    in_runs = sum(1 for t in edits.values() if owner(t) is not None)
    baseline_edits = len(edits) - in_runs
    per_run = []
    for i, r in enumerate(runs):
        window = sum(1 for t in edits.values() if owner(t) == i)
        row = {
            **r,
            "edits_in_window": window,
            "lost": lost_by_run.get(i, 0),
            "duplicates_in_clean": dup_by_run.get(i, 0),
            "duplicates_dropped_by_validator": prom_increase(
                'wikipulse_validator_events_total{outcome="duplicate"}',
                r["start_ms"],
                r["end_ms"],
                args.prometheus,
            ),
        }
        if r["id"] == "C4":
            row.update(c4_recovery(r, dsn))
        per_run.append(row)

    scenarios: dict[str, dict[str, Any]] = defaultdict(dict)
    for sid in sorted({r["id"] for r in runs}):
        rows = [r for r in per_run if r["id"] == sid]
        mttr = [r["mttr_s"] for r in rows if r.get("mttr_s") is not None and r["rc"] == 0]
        if sid == "C4":
            precise = [r["back_on_model_s"] for r in rows if r.get("back_on_model_s") is not None]
            scenarios[sid]["back_on_model_s"] = precise
        scenarios[sid].update(
            {
                "runs": len(rows),
                "succeeded": sum(r["rc"] == 0 for r in rows),
                "mttr_mean_s": float(np.mean(mttr)) if mttr else None,
                "mttr_median_s": float(np.median(mttr)) if mttr else None,
                "mttr_max_s": float(np.max(mttr)) if mttr else None,
                "mttr_s": mttr,
                "edits_in_windows": sum(r["edits_in_window"] for r in rows),
                "lost": sum(r["lost"] for r in rows),
                "duplicates_in_clean": sum(r["duplicates_in_clean"] for r in rows),
                "duplicates_dropped_by_validator": sum(
                    r["duplicates_dropped_by_validator"] or 0 for r in rows
                ),
            }
        )
    summary = {
        "session": [iso(since), iso(until)],
        "recorded_in_scope_edits": len(edits),
        "baseline": {
            "edits": baseline_edits,
            "lost": lost_by_run.get(None, 0),
            "duplicates_in_clean": dup_by_run.get(None, 0),
        },
        "scenarios": scenarios,
        "runs": per_run,
        "lost_examples": [
            {"wiki": w, "rev_id": rev, "event_time": iso(t)}
            for (w, rev), t in list(lost.items())[:30]
        ],
    }
    Path(args.out).write_text(json.dumps(summary, indent=2, default=str), encoding="utf-8")
    print(
        json.dumps(
            {k: v for k, v in summary.items() if k not in ("runs", "lost_examples")},
            indent=2,
            default=str,
        )
    )


if __name__ == "__main__":
    main()
