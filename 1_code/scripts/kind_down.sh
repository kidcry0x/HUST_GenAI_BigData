#!/usr/bin/env bash
# Delete the local kind cluster (all Kubernetes data of WikiPulse is lost; Compose volumes are
# not touched).   scripts/kind_down.sh            |   PURGE=1 scripts/kind_down.sh (also .cache/k8s-local)
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
CLUSTER="${CLUSTER:-wikipulse}"

if kind get clusters 2>/dev/null | grep -qx "$CLUSTER"; then
  echo "Deleting kind cluster '$CLUSTER'"
  kind delete cluster --name "$CLUSTER"
else
  echo "kind cluster '$CLUSTER' does not exist"
fi

if [[ "${PURGE:-0}" == "1" ]]; then
  rm -rf "$ROOT/.cache/k8s-local"
  echo "Removed .cache/k8s-local"
fi
