#!/usr/bin/env bash
# Undo what a demo scenario stopped half-way may leave behind (idempotent, safe to run anytime):
#   - Compose: edit-ingestor reconnected to the project network (C2 disconnects it);
#   - kind: leftover NetworkChaos deleted (C2), model-server Rollout back on the champion alias
#     (WIKIPULSE_MODEL_VERSION=RESTORE_MODEL_VERSION, default empty), the KEDA replay pod deleted.
#   scripts/chaos/restore-demo.sh            (the panel's "Dừng và khôi phục" button runs it)
source "$(dirname "${BASH_SOURCE[0]}")/_lib.sh"

COMPOSE_NET="${COMPOSE_NET:-wikipulse}"
RESTORE_MODEL_VERSION="${RESTORE_MODEL_VERSION:-}"

CID="$(compose ps -q edit-ingestor 2>/dev/null || true)"
if [[ -n "$CID" ]]; then
  if docker inspect -f '{{range $k, $v := .NetworkSettings.Networks}}{{$k}} {{end}}' "$CID" | grep -qw "$COMPOSE_NET"; then
    log "Compose: edit-ingestor is on $COMPOSE_NET"
  else
    docker network connect --alias edit-ingestor "$COMPOSE_NET" "$CID"
    log "Compose: edit-ingestor reconnected to $COMPOSE_NET"
  fi
fi

if kubectl version --request-timeout=5s >/dev/null 2>&1; then
  if kubectl get crd networkchaos.chaos-mesh.org >/dev/null 2>&1; then
    kubectl -n "$NS" delete networkchaos --all --wait=true 2>&1 | sed 's/^/  /' || true
  fi
  ENV_NAMES="$(kubectl -n "$NS" get rollout model-server -o jsonpath='{.spec.template.spec.containers[0].env[*].name}' 2>/dev/null || true)"
  IDX=-1; i=0
  for n in $ENV_NAMES; do [[ "$n" == "WIKIPULSE_MODEL_VERSION" ]] && IDX=$i; i=$((i + 1)); done
  if (( IDX >= 0 )); then
    NOW_VERSION="$(kubectl -n "$NS" get rollout model-server -o jsonpath="{.spec.template.spec.containers[0].env[$IDX].value}")"
    if [[ "$NOW_VERSION" != "$RESTORE_MODEL_VERSION" ]]; then
      kubectl -n "$NS" patch rollout model-server --type json \
        -p "[{\"op\":\"replace\",\"path\":\"/spec/template/spec/containers/0/env/$IDX/value\",\"value\":\"$RESTORE_MODEL_VERSION\"}]" >/dev/null
      log "kind: model-server Rollout back to WIKIPULSE_MODEL_VERSION='$RESTORE_MODEL_VERSION' (was '$NOW_VERSION')"
    else
      log "kind: model-server Rollout already on WIKIPULSE_MODEL_VERSION='$RESTORE_MODEL_VERSION'"
    fi
    log "kind: rollout phase $(kubectl -n "$NS" get rollout model-server -o jsonpath='{.status.phase}')"
  fi
  ARGO_APP="${ARGO_APP:-wikipulse-dev}"
  if kubectl -n argocd get application "$ARGO_APP" >/dev/null 2>&1; then
    kubectl -n argocd patch application "$ARGO_APP" --type merge \
      -p '{"spec":{"syncPolicy":{"automated":{"prune":true,"selfHeal":true}}}}' >/dev/null || true
    log "kind: Argo CD auto-sync of $ARGO_APP on"
  fi
  kubectl -n "$NS" delete pod keda-replay --ignore-not-found --wait=false 2>&1 | sed 's/^/  /' || true
else
  log "kind: cluster not reachable, skipped"
fi
log "restore done"
