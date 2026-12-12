#!/usr/bin/env bash
# Chaos 1 - kill the edit-ingestor (infrastructure self-healing + data self-healing).
#   K8s:     delete the pod -> the Deployment creates a new one; it resumes the SSE stream from the
#            Last-Event-ID stored in Redis (no gap, no duplicates).
#   Compose: SIGKILL the process -> restart policy `unless-stopped` restarts the container.
# MTTR = failure -> the new process has re-read the stream up to the failure (it processed an
# event newer than the failure time), i.e. the gap is backfilled and data is fresh again.
#   scripts/chaos/delete-ingestor-pod.sh            TARGET=compose scripts/chaos/delete-ingestor-pod.sh
source "$(dirname "${BASH_SOURCE[0]}")/_lib.sh"

SERVICE="${SERVICE:-edit-ingestor}"
FRESH_SECONDS="${FRESH_SECONDS:-60}"
FRESHNESS='time() - max(wikipulse_sse_last_event_unixtime{stream="recentchange"})'

fresh() { local v; v="$(prom_query "$FRESHNESS")"; [[ -n "$v" ]] && ! num_ge "$v" "$FRESH_SECONDS"; }

log "Prometheus: $PROM_URL - freshness now: $(prom_query "$FRESHNESS") s"
fresh || log "warning: ingestion is not fresh before the experiment"

if [[ "$TARGET" == "k8s" ]]; then
  OLD_POD="$(kubectl -n "$NS" get pod -l "app.kubernetes.io/name=$SERVICE" -o jsonpath='{.items[0].metadata.name}')"
  [[ -n "$OLD_POD" ]] || die "no pod for $SERVICE"
  log "Deleting pod $OLD_POD"
  T0="$(now_ms)"
  kubectl -n "$NS" delete pod "$OLD_POD" --wait=false >/dev/null
  new_pod_ready() {
    kubectl -n "$NS" get pod -l "app.kubernetes.io/name=$SERVICE" \
      -o jsonpath='{range .items[*]}{.metadata.name}{" "}{.status.conditions[?(@.type=="Ready")].status}{"\n"}{end}' \
      | awk -v old="$OLD_POD" '$1 != old && $2 == "True" {ok=1} END {exit !ok}'
  }
  wait_until "new $SERVICE pod Ready" new_pod_ready
  T_READY="$(now_ms)"; log "new pod Ready"
else
  log "Crashing the $SERVICE process (Compose)"
  T0="$(now_ms)"
  compose_crash "$SERVICE"
  sleep 3
  running() { [[ "$(docker inspect -f '{{.State.Running}}' "$(compose ps -q "$SERVICE")")" == "true" ]]; }
  wait_until "$SERVICE container running again" running
  T_READY="$(now_ms)"; log "container running again (restarts: $(docker inspect -f '{{.RestartCount}}' "$(compose ps -q "$SERVICE")"))"
fi

# caught up = the replacement processed an event newer than the failure (backfill done)
T0_S="$("$PY" -c "print($T0 / 1000)")"
if [[ "$TARGET" == "k8s" ]]; then
  # Prometheus (15 s scrape); exclude the old pod, whose series stays visible while stale
  caught_up() {
    local v; v="$(prom_query "max(wikipulse_sse_last_event_unixtime{stream=\"recentchange\", pod!=\"$OLD_POD\"})")"
    [[ -n "$v" ]] && num_ge "$v" "$T0_S"
  }
else
  # the container's own /metrics endpoint, polled every 2 s (no scrape delay)
  caught_up() {
    local v; v="$(direct_metric "$SERVICE" "${METRICS_PORT:-9101}" wikipulse_sse_last_event_unixtime 'stream="recentchange"' max)"
    [[ -n "$v" ]] && num_ge "$v" "$T0_S"
  }
fi
wait_until "stream re-read up to the failure" caught_up
T_FRESH="$(now_ms)"

report "delete $SERVICE" "$T0" "replacement Ready / running" "$T_READY" "caught up (event newer than the failure)" "$T_FRESH"
