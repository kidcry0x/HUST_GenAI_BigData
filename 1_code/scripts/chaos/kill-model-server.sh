#!/usr/bin/env bash
# Chaos 4 - kill the model-server (model-layer self-healing).
#   K8s:     force-delete ALL model-server pods at once -> Rollout/ReplicaSet recreates them.
#   Compose: SIGKILL the uvicorn process -> container restarted by `unless-stopped`.
# While it is down stream-scorer's circuit breaker opens and scoring falls back to Lift Wing ->
# M0 rules, so the pipeline keeps producing predictions.
# MTTR = kill -> model-server Ready again AND stream-scorer back on source="model".
#   scripts/chaos/kill-model-server.sh              TARGET=compose scripts/chaos/kill-model-server.sh
source "$(dirname "${BASH_SOURCE[0]}")/_lib.sh"

MODEL_RATE='sum(rate(wikipulse_scored_total{source="model"}[1m]))'
FALLBACK_RATE='sum(rate(wikipulse_scored_total{source!="model"}[1m]))'
BREAKER='max(wikipulse_circuit_breaker_open)'

log "scoring rate by model before: $(prom_query "$MODEL_RATE") /s"

T0="$(now_ms)"
if [[ "$TARGET" == "k8s" ]]; then
  WANT="$(kubectl -n "$NS" get rollout model-server -o jsonpath='{.spec.replicas}')"
  log "Force-deleting all $WANT model-server pods"
  kubectl -n "$NS" delete pod -l app.kubernetes.io/name=model-server --grace-period=0 --force --wait=false >/dev/null 2>&1
  sleep 2
  all_ready() {
    local ready; ready="$(kubectl -n "$NS" get rollout model-server -o jsonpath='{.status.readyReplicas}')"
    [[ "${ready:-0}" -ge "$WANT" ]]
  }
  any_ready() {
    local ready; ready="$(kubectl -n "$NS" get rollout model-server -o jsonpath='{.status.readyReplicas}')"
    [[ "${ready:-0}" -ge 1 ]]
  }
  wait_until "first model-server pod Ready" any_ready
  T_FIRST="$(now_ms)"; log "first pod Ready"
  wait_until "all $WANT model-server pods Ready" all_ready
  T_READY="$(now_ms)"; log "all pods Ready"
else
  log "Crashing the model-server process (Compose)"
  compose_crash model-server
  sleep 1
  # /ready answers 200 once the champion is loaded (Docker's healthcheck runs only every 15 s)
  ready() { curl -fsS --max-time 2 "http://localhost:${MODEL_SERVER_HOST_PORT:-18000}/ready" >/dev/null; }
  wait_until "model-server ready" ready
  T_FIRST="$(now_ms)"; T_READY="$T_FIRST"; log "model-server ready again"
fi

log "breaker open: $(prom_query "$BREAKER") - fallback rate: $(prom_query "$FALLBACK_RATE") /s"
# stream-scorer's own counter, read after the server is back: any increase is a new model score.
# (A Prometheus rate over 1 min still holds the samples from before the kill and would report the
# recovery too early: on kind it said 9.8 s while predictions showed 36 s, the open breaker.)
MODEL_AT_READY="$(direct_metric stream-scorer "${SCORER_METRICS_PORT:-9105}" wikipulse_scored_total 'source="model"')"
back_on_model() {
  local v; v="$(direct_metric stream-scorer "${SCORER_METRICS_PORT:-9105}" wikipulse_scored_total 'source="model"')"
  [[ -n "$v" ]] && num_ge "$v" "$("$PY" -c "print(float('${MODEL_AT_READY:-0}') + 1)")"
}
wait_until "stream-scorer scoring with the model again" back_on_model
T_MODEL="$(now_ms)"

report "kill model-server" "$T0" "first replica Ready" "$T_FIRST" "all replicas Ready" "$T_READY" "stream-scorer back on source=model" "$T_MODEL"
