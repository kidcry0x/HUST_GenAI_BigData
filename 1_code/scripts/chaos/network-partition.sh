#!/usr/bin/env bash
# Chaos 2 - network partition of the edit-ingestor for DURATION seconds (data self-healing).
#   Compose: `docker network disconnect` the edit-ingestor container from the project network.
#            This cuts its link to stream.wikimedia.org AND to Kafka/Redis, which is harsher than
#            the K8s scenario: events produced before the cut may sit in the producer buffer.
#   K8s:     a Chaos Mesh NetworkChaos (action partition, direction to, externalTargets
#            stream.wikimedia.org) on the edit-ingestor pod: only the link to EventStreams is cut,
#            Kafka and Redis stay reachable. Chaos Mesh is not part of scripts/kind_up.sh; install
#            it first (helm chart chaos-mesh 2.8.9, chaosDaemon.runtime=containerd,
#            chaosDaemon.socketPath=/run/containerd/containerd.sock; in Git Bash export
#            MSYS2_ARG_CONV_EXCL='*' so the socket path is not rewritten).
# Expected: the SSE client reconnects with Last-Event-ID (cursor persisted only after a Kafka
# flush), backfills the gap; no event lost, duplicates dropped by the validator.
# MTTR here = reconnect -> data freshness < FRESH_SECONDS again (the outage length is chosen).
#   TARGET=compose DURATION=300 scripts/chaos/network-partition.sh
#   TARGET=k8s DURATION=300 scripts/chaos/network-partition.sh
source "$(dirname "${BASH_SOURCE[0]}")/_lib.sh"

SERVICE="${SERVICE:-edit-ingestor}"
DURATION="${DURATION:-300}"
FRESH_SECONDS="${FRESH_SECONDS:-60}"
FRESHNESS='time() - max(wikipulse_sse_last_event_unixtime{stream="recentchange"})'
EXTERNAL="${EXTERNAL:-stream.wikimedia.org}"
fresh() { local v; v="$(prom_query "$FRESHNESS")"; [[ -n "$v" ]] && ! num_ge "$v" "$FRESH_SECONDS"; }

if [[ "$TARGET" == "k8s" ]]; then
  kubectl get crd networkchaos.chaos-mesh.org >/dev/null 2>&1 || die "Chaos Mesh is not installed (see the header)"
  CHAOS_NAME="c2-partition-$(date +%s)"
  POD="$(kubectl -n "$NS" get pod -l "app.kubernetes.io/name=$SERVICE" -o jsonpath='{.items[0].metadata.name}')"
  restarts() { kubectl -n "$NS" get pod -l "app.kubernetes.io/name=$SERVICE" -o jsonpath='{.items[0].status.containerStatuses[0].restartCount}'; }
  heal() { kubectl -n "$NS" delete networkchaos "$CHAOS_NAME" --ignore-not-found --wait=true >/dev/null 2>&1 || true; }
  trap heal EXIT
  injected() {
    kubectl -n "$NS" get networkchaos "$CHAOS_NAME" \
      -o jsonpath='{.status.conditions[?(@.type=="AllInjected")].status}' | grep -q True
  }
  R0="$(restarts)"
  log "freshness now: $(prom_query "$FRESHNESS") s - partition $POD -> $EXTERNAL for ${DURATION}s"
  T0="$(now_ms)"
  kubectl apply -f - >/dev/null <<YAML
apiVersion: chaos-mesh.org/v1alpha1
kind: NetworkChaos
metadata:
  name: $CHAOS_NAME
  namespace: $NS
spec:
  action: partition
  mode: all
  selector:
    namespaces: [$NS]
    labelSelectors:
      app.kubernetes.io/name: $SERVICE
  direction: to
  externalTargets: [$EXTERNAL]
YAML
  wait_until "NetworkChaos injected" injected
  log "injected after $("$PY" -c "print(($(now_ms) - $T0) / 1000)") s"
  sleep "$DURATION"
  log "freshness before healing: $(prom_query "$FRESHNESS") s"
  heal
  T_BACK="$(now_ms)"; log "partition removed"
  wait_until "data freshness < ${FRESH_SECONDS}s" fresh
  T_FRESH="$(now_ms)"
  log "pod restarts during the run: $(( $(restarts) - R0 )), reconnects: $(prom_query 'sum(wikipulse_sse_reconnects_total{stream="recentchange"})')"
else
  CID="$(compose ps -q "$SERVICE")"
  NET="$(docker inspect -f '{{range $k, $v := .NetworkSettings.Networks}}{{$k}} {{end}}' "$CID" | awk '{print $1}')"
  [[ -n "$NET" ]] || die "no network for $SERVICE"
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
fi

report "network partition of $SERVICE (${DURATION}s)" "$T_BACK" "freshness < ${FRESH_SECONDS}s after reconnect" "$T_FRESH"
printf '  %-42s +%7.1f s\n\n' "(outage, from disconnect)" "$("$PY" -c "print(($T_BACK - $T0) / 1000)")"
