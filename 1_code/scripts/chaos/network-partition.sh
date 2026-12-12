#!/usr/bin/env bash
# Chaos 2 - network partition of the edit-ingestor for DURATION seconds (data self-healing).
#   Compose: `docker network disconnect` the edit-ingestor container from the project network.
#            This cuts its link to stream.wikimedia.org AND to Kafka/Redis, which is harsher than
#            the K8s scenario: events produced before the cut may sit in the producer buffer.
#   K8s:     use a Chaos Mesh NetworkChaos on the edit-ingestor pod (Chaos Mesh is not part of
#            scripts/kind_up.sh), so this script only supports TARGET=compose.
# Expected: the SSE client reconnects with Last-Event-ID (cursor persisted only after a Kafka
# flush), backfills the gap; no event lost, duplicates dropped by the validator.
# MTTR here = reconnect -> data freshness < FRESH_SECONDS again (the outage length is chosen).
#   TARGET=compose DURATION=300 scripts/chaos/network-partition.sh
source "$(dirname "${BASH_SOURCE[0]}")/_lib.sh"

SERVICE="${SERVICE:-edit-ingestor}"
DURATION="${DURATION:-300}"
FRESH_SECONDS="${FRESH_SECONDS:-60}"
FRESHNESS='time() - max(wikipulse_sse_last_event_unixtime{stream="recentchange"})'
[[ "$TARGET" == "compose" ]] || die "TARGET=k8s: apply a Chaos Mesh NetworkChaos instead (see the header)"

CID="$(compose ps -q "$SERVICE")"
NET="$(docker inspect -f '{{range $k, $v := .NetworkSettings.Networks}}{{$k}} {{end}}' "$CID" | awk '{print $1}')"
[[ -n "$NET" ]] || die "no network for $SERVICE"
fresh() { local v; v="$(prom_query "$FRESHNESS")"; [[ -n "$v" ]] && ! num_ge "$v" "$FRESH_SECONDS"; }
reconnect() { docker network connect --alias "$SERVICE" "$NET" "$CID" >/dev/null 2>&1 || true; }
trap reconnect EXIT

log "freshness now: $(prom_query "$FRESHNESS") s - disconnecting $SERVICE from $NET for ${DURATION}s"
T0="$(now_ms)"
docker network disconnect "$NET" "$CID"
sleep "$DURATION"
reconnect
T_BACK="$(now_ms)"; log "reconnected"
wait_until "data freshness < ${FRESH_SECONDS}s" fresh
T_FRESH="$(now_ms)"
log "restarts: $(docker inspect -f '{{.RestartCount}}' "$CID"), reconnects: $(prom_query 'sum(wikipulse_sse_reconnects_total{stream="recentchange"})')"

report "network partition of $SERVICE (${DURATION}s)" "$T_BACK" "freshness < ${FRESH_SECONDS}s after reconnect" "$T_FRESH"
printf '  %-42s +%7.1f s\n\n' "(outage, from disconnect)" "$("$PY" -c "print(($T_BACK - $T0) / 1000)")"
