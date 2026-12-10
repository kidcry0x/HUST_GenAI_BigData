#!/usr/bin/env bash
# Experiment 4: Locust load test of model-server (Compose: 1 replica, 1 CPU, 1 uvicorn worker).
# Each level: ramp up, reset the statistics (--reset-stats), then hold for the rest of the run.
# HTTP errors only count as failures (SLA set very high); latency percentiles are reported apart.
#   bash scripts/experiments/load_test.sh            # levels 10 50 100 200, 5 min each
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/../.." && pwd)"
OUT="$ROOT/../2_results/experiments/locust"
HOST="${HOST:-http://localhost:18000}"
DURATION="${DURATION:-5m30s}"
LEVELS="${LEVELS:-10 50 100 200}"
PY="${PY:-python}"
mkdir -p "$OUT"
for users in $LEVELS; do
  rate=$(( users < 20 ? users : 20 ))
  echo "$(date -u +%FT%TZ) level $users users (spawn $rate/s, $DURATION)"
  WIKIPULSE_LOAD_SLA_MS=60000 "$PY" -m locust -f "$ROOT/tests/load/locustfile.py" --host "$HOST" \
    --headless -u "$users" -r "$rate" -t "$DURATION" --reset-stats --only-summary \
    --csv "$OUT/u$users" > "$OUT/u$users.log" 2>&1 || true
  sleep 20
done
echo "$(date -u +%FT%TZ) done"
