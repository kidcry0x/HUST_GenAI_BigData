#!/usr/bin/env bash
# Experiment 5: run each chaos scenario REPEAT times, SETTLE seconds apart (Docker Compose by
# default; TARGET=k8s for the kind cluster, where C2 needs Chaos Mesh, see network-partition.sh).
# Logs: 2_results/experiments/chaos/<id>-<run>.log, one JSON line per run in runs.jsonl
# (start/end in ms, exit code, MTTR parsed from the script's report). Lost and duplicate events
# are counted afterwards by chaos_loss.py from the run windows.
#   bash scripts/experiments/chaos_compose.sh                 SCENARIOS="C1 C4" REPEAT=3 bash ...
#   TARGET=k8s SCENARIOS="C1 C3 C4 C5 C6" REPEAT=3 bash scripts/experiments/chaos_compose.sh
set -uo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
export TARGET="${TARGET:-compose}"
if [[ "$TARGET" == "k8s" ]]; then DEFAULT_OUT="$ROOT/../2_results/experiments/chaos_k8s"; else DEFAULT_OUT="$ROOT/../2_results/experiments/chaos"; fi
OUT="${OUT:-$DEFAULT_OUT}"
CHAOS="$ROOT/scripts/chaos"
REPEAT="${REPEAT:-5}"
FIRST="${FIRST:-1}"  # first run number, to add runs to an existing session
SETTLE="${SETTLE:-60}"
SCENARIOS="${SCENARIOS:-C1 C3 C4 C5 C6 C2}"
mkdir -p "$OUT"

scenario() {  # scenario ID -> command
  case "$1" in
    C1) echo "bash $CHAOS/delete-ingestor-pod.sh" ;;
    C2) echo "env DURATION=${PARTITION_SECONDS:-300} bash $CHAOS/network-partition.sh" ;;
    C3) echo "env COUNT=1000 bash $CHAOS/inject-malformed-events.sh" ;;
    C4) echo "bash $CHAOS/kill-model-server.sh" ;;
    C5) echo "env SERVICE=kafka bash $CHAOS/restart-stateful.sh" ;;
    C6) echo "env SERVICE=redis bash $CHAOS/restart-stateful.sh" ;;
    *) echo "unknown scenario $1" >&2; return 1 ;;
  esac
}

for id in $SCENARIOS; do
  cmd="$(scenario "$id")" || exit 1
  for (( i = FIRST; i < FIRST + REPEAT; i++ )); do
    log="$OUT/$id-$i.log"
    start="$(date +%s%3N)"
    $cmd >"$log" 2>&1
    rc=$?
    end="$(date +%s%3N)"
    mttr="$(sed -nE 's/.*MTTR \(failure -> recovered\) +([0-9.]+) s.*/\1/p' "$log" | tail -1)"
    printf '{"id": "%s", "run": %d, "rc": %d, "start_ms": %s, "end_ms": %s, "mttr_s": %s}\n' \
      "$id" "$i" "$rc" "$start" "$end" "${mttr:-null}" >>"$OUT/runs.jsonl"
    echo "[$(date +%H:%M:%S)] $id run $i: exit $rc, MTTR ${mttr:-?} s"
    sleep "$SETTLE"
  done
done
