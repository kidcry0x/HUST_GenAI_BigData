#!/usr/bin/env bash
# Experiment 6 on the kind cluster: one canary per faulty model version, one after the other.
# Versions come from 2_results/experiments/canary_models.json (scripts/experiments/canary_models.py);
# B7 = a version that does not exist. Each run appends one JSON record to
# 2_results/experiments/k8s_canary.jsonl (scripts/chaos/deploy-bad-model.sh).
#
#   bash scripts/experiments/k8s_canary.sh                # B1..B7
#   ONLY="B4 B5" bash scripts/experiments/k8s_canary.sh
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
source "$ROOT/.tools/env.sh"
export PATH="$ROOT/../.conda/wikipulse:$PATH"   # python for scripts/chaos/_lib.sh
OUT="${OUT:-$ROOT/../2_results/experiments/k8s_canary.jsonl}"
MODELS="$ROOT/../2_results/experiments/canary_models.json"
PY="${PY:-$ROOT/../.conda/wikipulse/python.exe}"
ONLY="${ONLY:-B1 B2 B3 B4 B5 B6 B7}"
export TIMEOUT="${TIMEOUT:-1500}" RESULTS_FILE="$OUT" PYTHONUTF8=1

version_of() {
  [[ "$1" == "B7" ]] && { echo 999999; return; }
  "$PY" -c 'import json,sys; print(json.load(open(sys.argv[1], encoding="utf-8"))["faults"][sys.argv[2]]["version"])' "$MODELS" "$1"
}

for fault in $ONLY; do
  v="$(version_of "$fault")"
  echo "=== $fault -> version $v ($(date -u +%H:%M:%S) UTC)"
  # start from a healthy rollout with the stable pods at full capacity
  kubectl argo rollouts status model-server -n wikipulse --timeout 600s >/dev/null || true
  sleep 60
  FAULT="$fault" BAD_VERSION="$v" bash "$ROOT/scripts/chaos/deploy-bad-model.sh" || echo "  ($fault: script exited non-zero)"
  # tag the record with the fault name
  "$PY" - "$OUT" "$fault" <<'EOF'
import json, sys
path, fault = sys.argv[1], sys.argv[2]
lines = open(path, encoding="utf-8").read().splitlines()
if lines:
    rec = json.loads(lines[-1])
    if "fault" not in rec:
        rec["fault"] = fault
        lines[-1] = json.dumps(rec, ensure_ascii=False)
        open(path, "w", encoding="utf-8").write("\n".join(lines) + "\n")
EOF
done
echo "done -> $OUT"
