"""Summarise Experiment 6 on the kind cluster (rows of the report's canary table).

Inputs:
  2_results/experiments/k8s_canary.jsonl            one record per run (scripts/chaos/deploy-bad-model.sh)
  2_results/experiments/canary_models.json          fault -> version (canary_models.py)
  2_results/experiments/k8s_rollout_watch.tsv       Rollout status polled every 2 s (step index, abort)
  2_results/experiments/k8s_events/*.json           Rollout events saved during the runs (fallback only:
                                                 Kubernetes keeps events one hour and the event
                                                 recorder drops repeated step events)
Per run:
  - the canary weight in force when the rollout was aborted (last ``setWeight`` step completed),
  - which analysis metric failed (from the abort message),
  - edits scored by the faulty version / all edits scored between deploy and recovery
    (cluster ``predictions`` table),
and, once, whether the ``champion`` alias still points at the original version.

    python scripts/experiments/k8s_canary_summary.py [--jsonl ...]
"""

from __future__ import annotations

import argparse
import json
import re
import subprocess
import sys
import urllib.request
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

sys.path.insert(0, str(Path(__file__).resolve().parent))
from hostenv import RESULTS  # noqa: E402


def ts(value: str) -> datetime:
    return datetime.fromisoformat(value.replace("Z", "+00:00")).astimezone(UTC)


def load_events(folder: Path) -> list[dict[str, Any]]:
    seen: dict[str, dict[str, Any]] = {}
    for path in sorted(folder.glob("*.json")):
        try:
            items = json.loads(path.read_text("utf-8")).get("items", [])
        except (json.JSONDecodeError, OSError):
            continue
        for ev in items:
            when = (
                ev.get("lastTimestamp")
                or ev.get("eventTime")
                or ev["metadata"]["creationTimestamp"]
            )
            key = f"{ev['reason']}|{when}|{ev.get('message', '')}"
            seen[key] = {"reason": ev["reason"], "t": ts(when), "message": ev.get("message", "")}
    return sorted(seen.values(), key=lambda e: e["t"])


def weight_at(events: list[dict[str, Any]], start: datetime, end: datetime) -> int | None:
    weight = None
    for ev in events:
        if start <= ev["t"] <= end and ev["reason"] == "RolloutStepCompleted":
            m = re.search(r"setWeight: (\d+)", ev["message"])
            if m:
                weight = int(m.group(1))
    return weight


STEP_WEIGHT = {0: 20, 1: 20, 2: 50, 3: 50, 4: 100}  # canary steps of the model-server Rollout


def weight_from_watch(path: Path, start: datetime, end: datetime) -> int | None:
    """Weight of the last step in progress before the abort, from the 2-second status log."""
    last = None
    if not path.exists():
        return None
    for line in path.read_text("utf-8").splitlines()[1:]:
        cols = line.split("\t")
        if len(cols) < 4 or not cols[1]:
            continue
        try:
            when = ts(cols[0])
        except ValueError:
            continue
        if start <= when <= end and cols[3] != "true":
            last = int(cols[1])
    return STEP_WEIGHT.get(last) if last is not None else None


def psql(sql: str) -> str:
    cmd = [
        "kubectl", "-n", "wikipulse", "exec", "postgres-0", "--", "sh", "-c",
        f'psql -U "$POSTGRES_USER" -d wikipulse -tA -F, -c "{sql}"',
    ]  # fmt: skip
    return subprocess.run(cmd, capture_output=True, text=True, check=True).stdout.strip()  # noqa: S603


def scored_share(version: str, start: datetime, end: datetime) -> dict[str, Any]:
    out = psql(
        "SELECT count(*), count(*) FILTER (WHERE model_version = '" + version + "' "
        "AND source = 'model'), count(*) FILTER (WHERE source <> 'model') FROM predictions "
        f"WHERE scored_at BETWEEN '{start.isoformat()}' AND '{end.isoformat()}'"
    )
    total, bad, fallback = (int(x or 0) for x in out.split(","))
    return {"edits": total, "by_faulty": bad, "fallback": fallback,
            "share_faulty": round(bad / total, 4) if total else None}  # fmt: skip


def champion(tracking: str, name: str) -> str | None:
    url = f"{tracking}/api/2.0/mlflow/registered-models/alias?name={name}&alias=champion"
    with urllib.request.urlopen(url, timeout=10) as resp:  # noqa: S310 - local cluster URL
        return json.load(resp)["model_version"]["version"]


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--jsonl", default=str(RESULTS / "k8s_canary.jsonl"))
    ap.add_argument("--events", default=str(RESULTS / "k8s_events"))
    ap.add_argument("--watch", default=str(RESULTS / "k8s_rollout_watch.tsv"))
    ap.add_argument("--models", default=str(RESULTS / "canary_models.json"))
    ap.add_argument("--tracking-uri", default="http://localhost:30500")
    ap.add_argument("--out", default=str(RESULTS / "k8s_canary_summary.json"))
    args = ap.parse_args()

    models = json.loads(Path(args.models).read_text("utf-8"))
    records = [json.loads(x) for x in Path(args.jsonl).read_text("utf-8").splitlines() if x]
    events = load_events(Path(args.events))
    rows = []
    for rec in records:
        start, end = ts(rec["t0"]), ts(rec["t_end"])
        recovered = start + timedelta(seconds=float(rec["s_stable"]))
        failed = re.search(r'Metric "([^"]+)" assessed Failed', rec.get("message", ""))
        msg = rec.get("message", "").lower()
        deadline = any(k in msg for k in ("progressdeadlineexceeded", "timed out progressing"))
        row = {
            "fault": rec.get("fault"),
            "label": models.get("faults", {})
            .get(rec.get("fault"), {})
            .get("label", "phiên bản không tồn tại"),
            "version": rec["bad_version"],
            "outcome": rec["outcome"],
            "weight_at_end": weight_from_watch(Path(args.watch), start, end)
            or weight_at(events, start, end),
            "failed_metric": failed.group(1)
            if failed
            else ("progress_deadline" if deadline else None),
            "s_to_abort": rec["s_end"] if rec["outcome"] == "aborted" else None,
            "s_to_full_stable": rec["s_stable"],
            "message": rec.get("message"),
            # aborted: deploy -> stable back at full capacity; not caught: deploy -> 100 % (after
            # that the faulty version would serve everything until someone notices)
            **scored_share(rec["bad_version"], start, max(recovered, end)),
        }
        rows.append(row)
        print(json.dumps(row, ensure_ascii=False))
    alias = champion(args.tracking_uri, "wikipulse-revert-risk")
    result = {"champion_after": alias, "champion_before": models.get("champion_version"),
              "rows": rows}  # fmt: skip
    print(f"champion alias: before v{result['champion_before']}, after v{alias}")
    Path(args.out).write_text(json.dumps(result, indent=2, ensure_ascii=False), "utf-8")
    print(f"-> {args.out}")


if __name__ == "__main__":
    main()
