#!/usr/bin/env bash
# Shared helpers of the chaos experiments (sourced, not executed).
#   TARGET=k8s (default, kind cluster) | compose (Docker Compose stack)
#   PROM_URL   Prometheus base URL (default: kind NodePort 30090 / Compose port 9090)
#   TIMEOUT    seconds before an experiment gives up (default 600)
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
TARGET="${TARGET:-k8s}"
NS="${NS:-wikipulse}"
TIMEOUT="${TIMEOUT:-600}"
if [[ "$TARGET" == "k8s" ]]; then
  PROM_URL="${PROM_URL:-http://localhost:30090}"
else
  PROM_URL="${PROM_URL:-http://localhost:${PROMETHEUS_HOST_PORT:-9090}}"
fi

# A working Python (on Windows `python3` may be the Store stub that only prints a message).
PY=""
for candidate in python3 python; do
  if "$candidate" -c "import sys" >/dev/null 2>&1; then PY="$candidate"; break; fi
done
[[ -n "$PY" ]] || { echo "python is required" >&2; exit 1; }

now_ms() { "$PY" -c "import time; print(int(time.time() * 1000))"; }
log() { printf '[%s] %s\n' "$(date +%H:%M:%S)" "$*"; }
die() { log "ERROR: $*" >&2; exit 1; }

# Git Bash rewrites arguments that look like POSIX paths (/opt/kafka/...) into Windows paths;
# container paths must reach `docker compose exec` unchanged (no effect on Linux/macOS).
export MSYS2_ARG_CONV_EXCL="${MSYS2_ARG_CONV_EXCL:-/opt/}"
compose() { docker compose -f "$ROOT/docker-compose.yml" "$@"; }

# prom_query PROMQL -> first sample value of an instant query ("" if empty / unreachable)
prom_query() {
  curl -fsS --max-time 10 --get --data-urlencode "query=$1" "$PROM_URL/api/v1/query" 2>/dev/null \
    | "$PY" -c 'import json,sys
try:
    r = json.load(sys.stdin)["data"]["result"]
    print(r[0]["value"][1] if r else "")
except Exception:
    print("")' || true
}

# direct_metric SERVICE PORT NAME [FILTER] [sum|max] -> sum (default) or max of the samples of
# metric NAME whose labels contain FILTER, read from the service's own /metrics endpoint
# (Compose container, or one pod of the Deployment on kind), without waiting for a Prometheus
# scrape ("" while the process is down).
direct_metric() {
  local run
  if [[ "$TARGET" == "k8s" ]]; then run=(kubectl -n "$NS" exec "deploy/$1" --); else run=(compose exec -T "$1"); fi
  "${run[@]}" python -c '
import sys, urllib.request
port, name, filt, agg = sys.argv[1], sys.argv[2], sys.argv[3], sys.argv[4]
text = urllib.request.urlopen(f"http://localhost:{port}/metrics", timeout=3).read().decode()
values = [
    float(line.rsplit(" ", 1)[1])
    for line in text.splitlines()
    if (line.startswith(name + "{") or line.startswith(name + " ")) and filt in line
]
if values:
    print(max(values) if agg == "max" else sum(values))
' "$2" "$3" "${4:-}" "${5:-sum}" 2>/dev/null || true
}

# float comparison: num_ge A B  ->  exit 0 if A >= B
num_ge() { "$PY" -c "import sys; a, b = sys.argv[1:3]; sys.exit(0 if a not in ('', 'NaN') and float(a) >= float(b) else 1)" "$1" "$2"; }

# wait_until DESCRIPTION COMMAND... : polls COMMAND every 2 s until it succeeds or TIMEOUT
wait_until() {
  local what="$1"; shift
  local deadline=$(( $(date +%s) + TIMEOUT ))
  until "$@" >/dev/null 2>&1; do
    (( $(date +%s) < deadline )) || die "timeout (${TIMEOUT}s) while waiting for: $what"
    sleep 2
  done
}

# Simulate a crash in Compose: SIGKILL the service's main Python process (PID 1 is tini because of
# `init: true`), so the container exits non-zero and the `unless-stopped` policy restarts it.
# (`docker kill` would count as a manual stop and would NOT be restarted.)
compose_crash() {
  local service="$1"
  compose exec -T "$service" python -c '
import os, signal
for pid in os.listdir("/proc"):
    if pid.isdigit() and int(pid) > 1:
        try:
            cmd = open(f"/proc/{pid}/cmdline", "rb").read()
        except OSError:
            continue
        if b"wikipulse" in cmd:
            os.kill(int(pid), signal.SIGKILL)
' || true
}

# report NAME T0_MS [label T_MS]... : prints the timeline and the MTTR (last timestamp - T0)
report() {
  local name="$1" t0="$2"; shift 2
  echo
  echo "=== Chaos experiment: $name (target: $TARGET) ==="
  local last="$t0"
  while (( $# >= 2 )); do
    printf '  %-42s +%7.1f s\n' "$1" "$("$PY" -c "print(($2 - $t0) / 1000)")"
    last="$2"; shift 2
  done
  printf '  %-42s  %7.1f s\n' "MTTR (failure -> recovered)" "$("$PY" -c "print(($last - $t0) / 1000)")"
  echo
}
