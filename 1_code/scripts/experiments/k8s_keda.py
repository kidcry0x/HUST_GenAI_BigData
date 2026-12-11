"""Experiment 4 (KEDA) on the kind cluster: replay at x10/x50/x100 the real rate, watch scaling.

Host-side orchestrator. Steps:
  1. dump the latest real clean edits from the Compose Kafka (localhost:9094) to a JSONL file,
  2. start a throw-away pod ``keda-replay`` on the app image and copy the file and
     ``k8s_replay.py`` into it,
  3. for each rate: wait until ``stream-scorer`` is back to 1 replica, replay for ``--duration``
     seconds from inside the pod (which prints the consumer lag every 2 s) while this script polls
     the Deployment's replicas every 2 s,
  4. summarise per rate: peak lag, peak replicas, reaction time (first lag sample above the KEDA
     lagThreshold -> first scale-up), drain time (end of replay -> lag back to <= 5), and the
     event-to-score p95 of the replayed rows from the cluster's ``predictions`` table.

Writes ``2_results/experiments/k8s_keda.json`` (summary + raw time series).

    python scripts/experiments/k8s_keda.py --real-rate 1.0 --factors 10,50,100 --duration 300
"""

from __future__ import annotations

import argparse
import json
import subprocess
import sys
import threading
import time
from pathlib import Path
from typing import Any

sys.path.insert(0, str(Path(__file__).resolve().parent))
from hostenv import RESULTS, load_host_env  # noqa: E402

load_host_env()

NS = "wikipulse"
POD = "keda-replay"
HERE = Path(__file__).resolve().parent
REV_OFFSET = 9_000_000_000  # same as k8s_replay.py
LAG_THRESHOLD = 50  # deploy/k8s/base/apps/stream-scorer-scaledobject.yaml


def kubectl(*args: str, stdin: bytes | None = None, check: bool = True) -> str:
    res = subprocess.run(  # noqa: S603 - fixed argv
        ["kubectl", "-n", NS, *args], input=stdin, capture_output=True, check=False
    )
    if check and res.returncode != 0:
        raise RuntimeError(f"kubectl {' '.join(args)}: {res.stderr.decode(errors='replace')}")
    return res.stdout.decode("utf-8", errors="replace")


def dump_edits(path: Path, count: int, bootstrap: str) -> int:
    """Copy the last ``count`` messages of the Compose wiki.edits.clean to ``path``."""
    from confluent_kafka import Consumer, TopicPartition

    consumer = Consumer(
        {"bootstrap.servers": bootstrap, "group.id": "keda-dump", "enable.auto.commit": False}
    )
    topic = "wiki.edits.clean"
    parts = sorted(consumer.list_topics(topic, timeout=10).topics[topic].partitions)
    per = max(count // len(parts), 1)
    assign = []
    for p in parts:
        low, high = consumer.get_watermark_offsets(TopicPartition(topic, p), timeout=10)
        assign.append(TopicPartition(topic, p, max(low, high - per)))
    consumer.assign(assign)
    rows, idle = [], 0
    while len(rows) < per * len(parts) and idle < 5:
        msg = consumer.poll(1.0)
        if msg is None:
            idle += 1
            continue
        if msg.error():
            continue
        idle = 0
        key = msg.key().decode("utf-8") if msg.key() else None
        rows.append({"key": key, "value": json.loads(msg.value())})
    consumer.close()
    path.write_text("\n".join(json.dumps(r) for r in rows) + "\n", "utf-8")
    return len(rows)


def ensure_pod(image: str) -> None:
    if POD in kubectl("get", "pods", "-o", "name", check=False):
        return
    kubectl(
        "run", POD, f"--image={image}", "--image-pull-policy=Never", "--restart=Never",
        "--labels=app.kubernetes.io/name=keda-replay", "--command", "--", "sleep", "86400",
    )  # fmt: skip
    kubectl("wait", "--for=condition=Ready", f"pod/{POD}", "--timeout=180s")


def copy_in(local: Path, remote: str) -> None:
    kubectl("exec", "-i", POD, "--", "sh", "-c", f"cat > {remote}", stdin=local.read_bytes())


def replicas() -> tuple[int, int]:
    out = kubectl(
        "get", "deploy", "stream-scorer", "-o",
        "jsonpath={.status.replicas},{.status.readyReplicas}",
    )  # fmt: skip
    total, ready = (out.split(",") + ["0"])[:2]
    return int(total or 0), int(ready or 0)


def clock_skew() -> float:
    """pod clock - host clock (s), measured around one exec."""
    t1 = time.time()
    pod = float(kubectl("exec", POD, "--", "python", "-c", "import time;print(time.time())"))
    t2 = time.time()
    return pod - (t1 + t2) / 2


def wait_one_replica(timeout: float) -> None:
    deadline = time.time() + timeout
    while time.time() < deadline:
        total, ready = replicas()
        if total == 1 and ready == 1:
            return
        time.sleep(5)
    print("  warning: stream-scorer did not scale back to 1 replica in time")


def run_level(rate: float, duration: float, start_seq: int, skew: float) -> dict[str, Any]:
    reps: list[dict[str, Any]] = []
    stop = threading.Event()

    def poll() -> None:
        while not stop.is_set():
            try:
                total, ready = replicas()
                reps.append({"t": time.time(), "replicas": total, "ready": ready})
            except RuntimeError:
                pass
            stop.wait(2.0)

    threading.Thread(target=poll, daemon=True).start()
    cmd = [
        "kubectl", "-n", NS, "exec", POD, "--", "python", "/tmp/k8s_replay.py",
        "--file", "/tmp/edits.jsonl", "--rate", str(rate), "--duration", str(duration),
        "--start-seq", str(start_seq),
    ]  # fmt: skip
    events: list[dict[str, Any]] = []
    with subprocess.Popen(cmd, stdout=subprocess.PIPE, text=True) as proc:  # noqa: S603
        assert proc.stdout is not None
        for line in proc.stdout:
            try:
                ev = json.loads(line)
            except json.JSONDecodeError:
                continue
            ev["t"] -= skew  # pod clock -> host clock
            events.append(ev)
            if ev["kind"] == "phase":
                print(f"  {time.strftime('%H:%M:%S')} {ev['phase']}")
    time.sleep(10)  # a few more replica samples after the drain
    stop.set()
    return {"rate": rate, "events": events, "replicas": reps}


def summarise(level: dict[str, Any]) -> dict[str, Any]:
    ev, reps = level["events"], level["replicas"]
    phase = {e["phase"]: e for e in ev if e["kind"] == "phase"}
    lags = [e for e in ev if e["kind"] == "lag"]
    start = phase["produce_start"]["t"]
    end = phase["produce_end"]["t"]
    over = next((e["t"] for e in lags if e["t"] >= start and e["lag"] > LAG_THRESHOLD), None)
    scaled = next((r["t"] for r in reps if r["t"] >= start and r["replicas"] > 1), None)
    ready2 = next((r["t"] for r in reps if r["t"] >= start and r["ready"] > 1), None)
    drained = phase.get("drained", {}).get("t")
    return {
        "rate": level["rate"],
        "messages": phase["produce_start"]["messages"],
        "first_seq": phase["produce_start"]["first_seq"],
        "last_seq": phase["produce_end"]["last_seq"],
        "produce_seconds": round(end - start, 1),
        "peak_lag": max((e["lag"] for e in lags if e["t"] >= start), default=0),
        "peak_replicas": max((r["replicas"] for r in reps if r["t"] >= start), default=0),
        "lag_over_threshold_s": round(over - start, 1) if over else None,
        "reaction_s": round(scaled - over, 1) if scaled and over else None,
        "second_pod_ready_s": round(ready2 - over, 1) if ready2 and over else None,
        "drain_s": round(drained - end, 1) if drained else None,
        "start": start,
        "end": end,
    }


def psql(sql: str) -> str:
    return kubectl(
        "exec", "postgres-0", "--", "sh", "-c",
        f'psql -U "$POSTGRES_USER" -d wikipulse -tA -F, -c "{sql}"',
    ).strip()  # fmt: skip


def next_free_seq() -> int:
    """First sequence number whose rev_id no earlier replay used.

    ``predictions`` keeps the first row per (wiki, rev_id) (ON CONFLICT DO NOTHING): reusing a
    rev_id of an earlier (or aborted) run would make event_to_score read that run's rows.
    """
    out = psql(f"SELECT max(rev_id) FROM predictions WHERE rev_id >= {REV_OFFSET}")
    return int(out) - REV_OFFSET + 1 if out else 0


def event_to_score(first_seq: int, last_seq: int) -> dict[str, Any]:
    lo, hi = REV_OFFSET + first_seq, REV_OFFSET + last_seq
    sql = (
        "SELECT count(*), "
        "percentile_cont(0.5) WITHIN GROUP (ORDER BY extract(epoch FROM scored_at - event_time)),"
        "percentile_cont(0.95) WITHIN GROUP (ORDER BY extract(epoch FROM scored_at - event_time)),"
        "max(extract(epoch FROM scored_at - event_time)), "
        "count(*) FILTER (WHERE source <> 'model') "
        f"FROM predictions WHERE rev_id BETWEEN {lo} AND {hi}"
    )
    out = psql(sql)
    n, p50, p95, mx, fallback = (out.split(",") + [""] * 5)[:5]
    f = lambda v: round(float(v), 2) if v else None  # noqa: E731
    return {"scored": int(n or 0), "p50_s": f(p50), "p95_s": f(p95), "max_s": f(mx),
            "not_model": int(fallback or 0)}  # fmt: skip


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--real-rate", type=float, default=1.0, help="real clean edits per second")
    ap.add_argument("--factors", default="10,50,100")
    ap.add_argument("--duration", type=float, default=300.0)
    ap.add_argument("--dump", type=int, default=30000)
    ap.add_argument("--compose-kafka", default="localhost:9094")
    ap.add_argument("--image", default="wikipulse-app:dev")
    ap.add_argument("--settle", type=float, default=900.0, help="max wait for 1 replica")
    ap.add_argument("--out", default=str(RESULTS / "k8s_keda.json"))
    args = ap.parse_args()

    data = RESULTS / "keda_edits.jsonl"
    if not data.exists():
        print(f"dumped {dump_edits(data, args.dump, args.compose_kafka)} edits -> {data}")
    ensure_pod(args.image)
    copy_in(data, "/tmp/edits.jsonl")
    copy_in(HERE / "k8s_replay.py", "/tmp/k8s_replay.py")
    skew = clock_skew()
    print(f"pod clock - host clock = {skew:+.3f} s")

    seq = next_free_seq()
    print(f"replay rev_ids start at {REV_OFFSET + seq}")
    levels = []
    for factor in [float(f) for f in args.factors.split(",")]:
        rate = factor * args.real_rate
        print(f"x{factor:g}: {rate:g} msg/s for {args.duration:g} s (waiting for 1 replica)")
        wait_one_replica(args.settle)
        level = run_level(rate, args.duration, seq, skew)
        summary = summarise(level)
        time.sleep(5)
        summary.update(event_to_score(summary["first_seq"], summary["last_seq"]))
        summary["factor"] = factor
        print("  " + json.dumps(summary))
        levels.append({"summary": summary, **level})
        seq = summary["last_seq"] + 1
        Path(args.out).write_text(json.dumps({"skew_s": skew, "levels": levels}, indent=1), "utf-8")
    print(f"-> {args.out}")


if __name__ == "__main__":
    main()
