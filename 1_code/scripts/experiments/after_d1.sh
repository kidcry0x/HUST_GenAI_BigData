#!/usr/bin/env bash
# Runs the experiments that need D1 once build_d1.py has written 2_results/experiments/d1.json:
#   1. the pipeline's `train` flow (registers the challenger, gate against the champion re-scored
#      on the same validation split, promotes when the gate passes) - timed by Prefect;
#   2. offline_compare.py (Exp. 1) and retrain_window.py (Exp. 7), in parallel.
# The train flow runs on the host with the production code: the Compose `flows` container is
# limited to 1.5 GB, too little for the 27-day D1.
set -uo pipefail
ROOT="$(cd "$(dirname "$0")/../.." && pwd)"
OUT="$ROOT/../2_results/experiments"
cd "$ROOT"
source .cache/env.sh >/dev/null 2>&1
export PYTHONPATH=. PYTHONUTF8=1 PYTHONIOENCODING=utf-8  # MLflow prints emoji; Windows consoles default to cp1252
DATASET="$("$PY" -c "import json; print(json.load(open('$OUT/d1.json'))['dataset_id'])")"
echo "$(date -u +%T) dataset $DATASET"

"$PY" - "$DATASET" >"$OUT/train_flow.log" 2>&1 <<'EOF' &
import json, sys, time
sys.path.insert(0, "scripts/experiments")
from hostenv import RESULTS, load_host_env
load_host_env()
from pipelines.flows.train import train_flow
start = time.perf_counter()
summary = train_flow(dataset_id=sys.argv[1], auto_promote=True)
summary["seconds"] = round(time.perf_counter() - start, 1)
(RESULTS / "train_flow.json").write_text(json.dumps(summary, indent=2, default=str))
print(json.dumps(summary, indent=2, default=str))
EOF
TRAIN=$!
"$PY" scripts/experiments/offline_compare.py --dataset-id "$DATASET" >"$OUT/offline.log" 2>&1 &
OFFLINE=$!
"$PY" scripts/experiments/retrain_window.py --dataset-id "$DATASET" >"$OUT/retrain_window.log" 2>&1 &
WINDOW=$!
wait $TRAIN; echo "$(date -u +%T) train flow exit $?"
wait $OFFLINE; echo "$(date -u +%T) offline_compare exit $?"
wait $WINDOW; echo "$(date -u +%T) retrain_window exit $?"
"$PY" scripts/experiments/feedback.py >"$OUT/feedback.log" 2>&1; echo "$(date -u +%T) feedback exit $?"
