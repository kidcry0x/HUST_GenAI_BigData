#!/usr/bin/env bash
# Register / update the Prefect deployments (build-dataset/manual, train/manual, retrain/auto,
# drift-check/hourly) on the Kubernetes work pool k8s-pool, using IMAGE for the flow-run Jobs.
# Runs `python -m pipelines.deploy_k8s` in a one-off pod (the Prefect API is cluster-internal).
# Under Argo CD the PostSync hook Job prefect-register-deployments does the same automatically.
#   IMAGE=wikipulse-app:dev scripts/k8s_register_flows.sh
set -euo pipefail

IMAGE="${IMAGE:-wikipulse-app:dev}"
NS="${NS:-wikipulse}"

kubectl -n "$NS" get service prefect-server >/dev/null 2>&1 \
  || { echo "prefect-server is not installed yet - skipping flow registration"; exit 0; }
kubectl -n "$NS" rollout status deployment/prefect-server --timeout=300s >/dev/null

echo "Registering Prefect deployments on k8s-pool with image $IMAGE"
kubectl -n "$NS" delete pod prefect-register --ignore-not-found >/dev/null
kubectl -n "$NS" run prefect-register --rm -i --restart=Never --quiet \
  --image="$IMAGE" --image-pull-policy=IfNotPresent \
  --env=PREFECT_API_URL="http://prefect-server:4200/api" --env=WIKIPULSE_IMAGE="$IMAGE" \
  --command -- python -m pipelines.deploy_k8s
