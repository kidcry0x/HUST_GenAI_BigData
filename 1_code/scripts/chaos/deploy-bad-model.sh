#!/usr/bin/env bash
# Chaos 3 - deploy a bad model version (canary + automatic rollback, Kubernetes only).
# Pins WIKIPULSE_MODEL_VERSION on the model-server Rollout to BAD_VERSION. Argo Rollouts starts a
# canary (20 % of the pods). Two ways it fails:
#   - the version cannot be loaded -> canary pods never Ready -> progressDeadlineAbort (300 s)
#   - it loads but misbehaves (5xx, slow, absurd scores) -> AnalysisRun fails -> abort
# Either way the Rollout is aborted and the stable version keeps / regains all the traffic.
# MTTR = bad deploy -> aborted AND stable ReplicaSet back at full capacity.
# A faulty version the analysis does NOT catch finishes the canary (100 %): the script reports
# "not caught", then restores the previous version with a full promote (no canary steps).
# The last line is one JSON record (appended to RESULTS_FILE when set) for the report.
#
#   BAD_VERSION=999999 scripts/chaos/deploy-bad-model.sh       (default: a version that does not exist)
#   BAD_VERSION=7      scripts/chaos/deploy-bad-model.sh       (a registered but bad model version)
#
# If Argo CD manages the app, its auto-sync is paused during the experiment (otherwise selfHeal
# would revert the change immediately) and re-enabled at the end.
source "$(dirname "${BASH_SOURCE[0]}")/_lib.sh"

[[ "$TARGET" == "k8s" ]] || die "this experiment needs Argo Rollouts (TARGET=k8s)"
BAD_VERSION="${BAD_VERSION:-999999}"
ARGO_APP="${ARGO_APP:-wikipulse-dev}"
ro() { kubectl -n "$NS" get rollout model-server -o jsonpath="$1"; }

# index of the WIKIPULSE_MODEL_VERSION env entry of container 0 (JSON patch needs an index)
ENV_NAMES="$(ro '{.spec.template.spec.containers[0].env[*].name}')"
IDX=-1; i=0
for n in $ENV_NAMES; do [[ "$n" == "WIKIPULSE_MODEL_VERSION" ]] && IDX=$i; i=$((i + 1)); done
(( IDX >= 0 )) || die "WIKIPULSE_MODEL_VERSION not found in the Rollout"
OLD_VERSION="$(ro "{.spec.template.spec.containers[0].env[$IDX].value}")"
WANT="$(ro '{.spec.replicas}')"
STABLE_HASH="$(ro '{.status.stableRS}')"
log "stable ReplicaSet hash $STABLE_HASH, WIKIPULSE_MODEL_VERSION='${OLD_VERSION}'"

ARGO_PAUSED=0
if kubectl -n argocd get application "$ARGO_APP" >/dev/null 2>&1; then
  log "Pausing Argo CD auto-sync of $ARGO_APP"
  kubectl -n argocd patch application "$ARGO_APP" --type merge -p '{"spec":{"syncPolicy":{"automated":null}}}' >/dev/null
  ARGO_PAUSED=1
fi

set_version() {
  kubectl -n "$NS" patch rollout model-server --type json \
    -p "[{\"op\":\"replace\",\"path\":\"/spec/template/spec/containers/0/env/$IDX/value\",\"value\":\"$1\"}]" >/dev/null
}

OUTCOME=""
cleanup() {
  log "Restoring WIKIPULSE_MODEL_VERSION='${OLD_VERSION}' (template = stable again -> Healthy)"
  set_version "$OLD_VERSION" || true
  if [[ "$OUTCOME" == "not_caught" ]]; then
    # the faulty version became stable: go back without another 10-minute canary
    sleep 5
    kubectl argo rollouts promote model-server -n "$NS" --full >/dev/null 2>&1 || true
    kubectl argo rollouts status model-server -n "$NS" --timeout 300s >/dev/null 2>&1 || true
  fi
  if [[ "$ARGO_PAUSED" == "1" ]]; then
    kubectl -n argocd patch application "$ARGO_APP" --type merge \
      -p '{"spec":{"syncPolicy":{"automated":{"prune":true,"selfHeal":true}}}}' >/dev/null || true
    log "Argo CD auto-sync re-enabled"
  fi
}
trap cleanup EXIT

log "Deploying bad model version $BAD_VERSION"
T0="$(now_ms)"
set_version "$BAD_VERSION"

aborted() { [[ "$(ro '{.status.abort}')" == "true" || "$(ro '{.status.phase}')" == "Degraded" ]]; }
completed() {
  local stable; stable="$(ro '{.status.stableRS}')"
  [[ -n "$stable" && "$stable" != "$STABLE_HASH" && "$(ro '{.status.phase}')" == "Healthy" ]]
}
finished() { aborted || completed; }
canary_started() { [[ "$(ro '{.status.currentPodHash}')" != "$STABLE_HASH" ]]; }
T0_ISO="$(date -u +%Y-%m-%dT%H:%M:%SZ)"
wait_until "canary started" canary_started
T_CANARY="$(now_ms)"; CANARY_HASH="$(ro '{.status.currentPodHash}')"
log "canary ReplicaSet $CANARY_HASH created"
wait_until "rollout aborted (analysis failure / progress deadline) or completed" finished
T_END="$(now_ms)"
STEP="$(ro '{.status.currentStepIndex}')"
if aborted; then
  OUTCOME="aborted"
  MESSAGE="$(ro '{.status.message}')"
  log "rollout aborted at step index $STEP: $MESSAGE"
else
  OUTCOME="not_caught"
  MESSAGE="canary completed: faulty version $BAD_VERSION received 100 % of the traffic"
  log "NOT CAUGHT: $MESSAGE"
fi
T_END_ISO="$(date -u +%Y-%m-%dT%H:%M:%SZ)"
AR="$(kubectl -n "$NS" get analysisrun -l "rollouts-pod-template-hash=$CANARY_HASH" \
  -o jsonpath='{range .items[*]}{.status.phase}{" "}{range .status.metricResults[*]}{.name}={.phase}{","}{end}{end}' 2>/dev/null || true)"
log "analysis: ${AR:-none}"

T_STABLE="$T_END"
if [[ "$OUTCOME" == "aborted" ]]; then
  stable_full() {
    [[ "$(ro '{.status.stableRS}')" == "$STABLE_HASH" ]] || return 1
    local avail; avail="$(kubectl -n "$NS" get rs -l "rollouts-pod-template-hash=$STABLE_HASH" -o jsonpath='{.items[0].status.readyReplicas}')"
    [[ "${avail:-0}" -ge "$WANT" ]]
  }
  wait_until "stable version back at $WANT ready replicas" stable_full
  T_STABLE="$(now_ms)"
fi

report "deploy bad model version $BAD_VERSION ($OUTCOME)" "$T0" "canary created" "$T_CANARY" \
  "aborted / completed" "$T_END" "stable at full capacity" "$T_STABLE"
RECORD="$("$PY" -c 'import json,sys; a=sys.argv; print(json.dumps({"bad_version": a[1], "outcome": a[2], "step_index": a[3], "message": a[4], "analysis": a[5], "t0": a[6], "t_end": a[7], "s_canary": (int(a[9])-int(a[8]))/1000, "s_end": (int(a[10])-int(a[8]))/1000, "s_stable": (int(a[11])-int(a[8]))/1000, "canary_hash": a[12]}))' \
  "$BAD_VERSION" "$OUTCOME" "${STEP:-}" "$MESSAGE" "${AR:-}" "$T0_ISO" "$T_END_ISO" "$T0" "$T_CANARY" "$T_END" "$T_STABLE" "$CANARY_HASH")"
echo "$RECORD"
if [[ -n "${RESULTS_FILE:-}" ]]; then echo "$RECORD" >> "$RESULTS_FILE"; fi
