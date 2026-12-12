#!/usr/bin/env bash
# Chaos 5 / 6 - restart a stateful dependency: SERVICE=kafka (C5) or SERVICE=redis (C6).
#   Compose: `docker compose restart SERVICE` (stop + start; Redis keeps its AOF volume).
#   K8s:     delete the pod (kafka: Strimzi pod wikipulse-dual-role-0, redis: the redis pod).
# Expected: producers buffer and retry, consumer groups resume from their committed offsets,
# scoring continues; with Redis the SSE cursors, dedup keys and window state survive (AOF).
# MTTR = restart -> scoring again AND consumer lag of stream-scorer < LAG_OK AND fresh ingestion.
#   TARGET=compose SERVICE=kafka scripts/chaos/restart-stateful.sh
source "$(dirname "${BASH_SOURCE[0]}")/_lib.sh"

SERVICE="${SERVICE:-kafka}"
LAG_OK="${LAG_OK:-200}"
FRESH_SECONDS="${FRESH_SECONDS:-60}"
SCORED='sum(wikipulse_scored_total)'
LAG='sum(kafka_consumergroup_lag{consumergroup="stream-scorer"})'
FRESHNESS='time() - max(wikipulse_sse_last_event_unixtime{stream="recentchange"})'
DUPES='sum(wikipulse_validator_events_total{outcome="duplicate"}) or vector(0)'

BEFORE="$(prom_query "$SCORED")"; BEFORE="${BEFORE:-0}"
DUP_BEFORE="$(prom_query "$DUPES")"
log "scored so far: $BEFORE, duplicates dropped so far: $DUP_BEFORE - restarting $SERVICE"
T0="$(now_ms)"
if [[ "$TARGET" == "k8s" ]]; then
  case "$SERVICE" in
    kafka) kubectl -n "$NS" delete pod "${KAFKA_POD:-wikipulse-dual-role-0}" --wait=false >/dev/null ;;
    *) kubectl -n "$NS" delete pod -l "app.kubernetes.io/name=$SERVICE" --wait=false >/dev/null ;;
  esac
  sleep 5
  ready() { kubectl -n "$NS" wait --for=condition=Ready pod -l "app.kubernetes.io/name=$SERVICE" --timeout=5s >/dev/null 2>&1; }
else
  compose restart "$SERVICE" >/dev/null
  ready() { [[ "$(docker inspect -f '{{.State.Health.Status}}' "$(compose ps -q "$SERVICE")")" == "healthy" ]]; }
fi
wait_until "$SERVICE ready" ready
T_READY="$(now_ms)"; log "$SERVICE ready"

scoring() { local v; v="$(prom_query "$SCORED")"; [[ -n "$v" ]] && num_ge "$v" "$("$PY" -c "print(float('$BEFORE') + 1)")"; }
lag_ok() { local v; v="$(prom_query "$LAG")"; [[ -n "$v" ]] && ! num_ge "$v" "$LAG_OK"; }
fresh() { local v; v="$(prom_query "$FRESHNESS")"; [[ -n "$v" ]] && ! num_ge "$v" "$FRESH_SECONDS"; }
wait_until "scoring again" scoring
T_SCORING="$(now_ms)"
recovered() { lag_ok && fresh; }
wait_until "stream-scorer lag < $LAG_OK and ingestion fresh" recovered
T_OK="$(now_ms)"
sleep 20  # one more scrape for the duplicate counter
log "duplicates dropped during the run: $("$PY" -c "print(float('$(prom_query "$DUPES")' or 0) - float('$DUP_BEFORE' or 0))")"

report "restart $SERVICE" "$T0" "$SERVICE ready" "$T_READY" "scoring again" "$T_SCORING" "lag < $LAG_OK, ingestion fresh" "$T_OK"
