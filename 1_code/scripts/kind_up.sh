#!/usr/bin/env bash
# Bring up the WikiPulse Kubernetes phase on a local kind cluster (one node, Docker Desktop).
# Order: cluster -> namespaces/secrets -> monitoring CRDs -> operators -> storage/logging ->
#        app (Kustomize, local images) -> Prefect server/worker -> flow deployments -> Argo CD.
#
#   scripts/kind_up.sh                       # everything (~10-15 min the first time)
#   INSTALL_ARGOCD=0 scripts/kind_up.sh      # skip Argo CD
#   INSTALL_LOGGING=0 scripts/kind_up.sh     # skip Loki + Alloy (saves ~600 MB)
#   SKIP_APP=1 scripts/kind_up.sh            # platform only, deploy the app later
#
# Needs: docker, kind v0.33+, kubectl, helm v4 (see docs/setup.md "Phần mềm cần cài thêm").
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
CLUSTER="${CLUSTER:-wikipulse}"
VALUES="$ROOT/deploy/k8s/helm-values"
INSTALL_ARGOCD="${INSTALL_ARGOCD:-1}"
INSTALL_LOGGING="${INSTALL_LOGGING:-1}"
SKIP_APP="${SKIP_APP:-0}"
IMAGE="${IMAGE:-wikipulse-app:dev}"
export IMAGE

# Pinned chart versions (deploy/k8s/README.md lists the app versions they ship)
KPS_VERSION=96.2.1
STRIMZI_VERSION=1.3.1
KEDA_VERSION=2.21.1
ROLLOUTS_VERSION=2.44.0
ARGOCD_VERSION=10.20.9
LOKI_VERSION=22.0.1
TEMPO_VERSION=3.2.2
ALLOY_VERSION=1.16.1
SEAWEEDFS_VERSION=4.57.0
PREFECT_VERSION=2026.12.10214655

log() { printf '\n==> %s\n' "$*"; }
need() { command -v "$1" >/dev/null 2>&1 || { echo "missing tool: $1 (see docs/setup.md)" >&2; exit 1; }; }
for tool in docker kind kubectl helm; do need "$tool"; done

# helm_install RELEASE CHART VERSION NAMESPACE VALUES_FILE [extra helm args...]
helm_install() {
  local release="$1" chart="$2" version="$3" ns="$4" values="$5"; shift 5
  log "helm: $release ($chart $version) -> namespace $ns"
  helm upgrade --install "$release" "$chart" --version "$version" \
    --namespace "$ns" --create-namespace -f "$values" --wait --timeout 15m "$@"
}

# ---------------------------------------------------------------- 1. cluster
if kind get clusters 2>/dev/null | grep -qx "$CLUSTER"; then
  log "kind cluster '$CLUSTER' already exists"
else
  log "Creating kind cluster '$CLUSTER'"
  kind create cluster --name "$CLUSTER" --config "$ROOT/deploy/k8s/kind/cluster.yaml" --wait 120s
fi
kubectl config use-context "kind-$CLUSTER" >/dev/null
# kind starts its node with --restart=on-failure:1; unless-stopped brings the cluster back after any
# Docker Desktop restart or reboot, like the Compose services (a `docker stop` is still respected).
docker update --restart=unless-stopped "$CLUSTER-control-plane" >/dev/null

# ---------------------------------------------------------------- 2. namespaces + secrets
log "Namespaces and secrets"
for ns in wikipulse monitoring strimzi keda argo-rollouts argocd; do
  kubectl create namespace "$ns" --dry-run=client -o yaml | kubectl apply -f - >/dev/null
done
"$ROOT/scripts/k8s_secrets.sh"

# ---------------------------------------------------------------- 3. helm repositories
log "Helm repositories"
helm repo add prometheus-community https://prometheus-community.github.io/helm-charts --force-update >/dev/null
helm repo add grafana https://grafana.github.io/helm-charts --force-update >/dev/null
helm repo add grafana-community https://grafana-community.github.io/helm-charts --force-update >/dev/null
helm repo add strimzi https://strimzi.io/charts --force-update >/dev/null
helm repo add kedacore https://kedacore.github.io/charts --force-update >/dev/null
helm repo add argo https://argoproj.github.io/argo-helm --force-update >/dev/null
helm repo add seaweedfs https://seaweedfs.github.io/seaweedfs/helm --force-update >/dev/null
helm repo add prefect https://prefecthq.github.io/prefect-helm --force-update >/dev/null
helm repo update >/dev/null

# ---------------------------------------------------------------- 4. monitoring first (CRDs: PodMonitor, ServiceMonitor, PrometheusRule, AlertmanagerConfig)
helm_install kps prometheus-community/kube-prometheus-stack "$KPS_VERSION" monitoring "$VALUES/kube-prometheus-stack.yaml"
helm_install tempo grafana-community/tempo "$TEMPO_VERSION" monitoring "$VALUES/tempo.yaml"
if [[ "$INSTALL_LOGGING" == "1" ]]; then
  helm_install loki grafana-community/loki "$LOKI_VERSION" monitoring "$VALUES/loki.yaml"
  helm_install alloy grafana/alloy "$ALLOY_VERSION" monitoring "$VALUES/alloy.yaml"
fi

# ---------------------------------------------------------------- 5. operators
helm_install strimzi strimzi/strimzi-kafka-operator "$STRIMZI_VERSION" strimzi "$VALUES/strimzi.yaml"
helm_install keda kedacore/keda "$KEDA_VERSION" keda "$VALUES/keda.yaml"
helm_install argo-rollouts argo/argo-rollouts "$ROLLOUTS_VERSION" argo-rollouts "$VALUES/argo-rollouts.yaml"

# ---------------------------------------------------------------- 6. object storage
helm_install seaweedfs seaweedfs/seaweedfs "$SEAWEEDFS_VERSION" wikipulse "$VALUES/seaweedfs.yaml"

# ---------------------------------------------------------------- 7. application (Kafka CRs, Postgres, Redis, MLflow, workers, model-server)
if [[ "$SKIP_APP" != "1" ]]; then
  log "Deploying the WikiPulse app (scripts/k8s_deploy.sh)"
  "$ROOT/scripts/k8s_deploy.sh"

  # ---------------------------------------------------------------- 8. Prefect (needs Postgres from step 7)
  helm_install prefect-server prefect/prefect-server "$PREFECT_VERSION" wikipulse "$VALUES/prefect-server.yaml"
  helm_install prefect-worker prefect/prefect-worker "$PREFECT_VERSION" wikipulse "$VALUES/prefect-worker.yaml"

  log "Registering the flow deployments on work pool k8s-pool"
  "$ROOT/scripts/k8s_register_flows.sh"
fi

# ---------------------------------------------------------------- 9. GitOps
if [[ "$INSTALL_ARGOCD" == "1" ]]; then
  helm_install argocd argo/argo-cd "$ARGOCD_VERSION" argocd "$VALUES/argo-cd.yaml"
  echo "  GitOps: push to github.com/kidcry0x/wikipulse_mlops, then"
  echo "    kubectl apply -n argocd -f deploy/k8s/argocd/root-app.yaml"
fi

cat <<EOF

WikiPulse on kind is up.
  Grafana        http://localhost:30300   (admin / GRAFANA_ADMIN_PASSWORD from .env)
  Prometheus     http://localhost:30090
  Alertmanager   http://localhost:30903
  model-server   http://localhost:30800/docs
  MLflow         http://localhost:30500
  Prefect UI     http://localhost:30420
  Argo CD        http://localhost:30080   (admin / kubectl -n argocd get secret argocd-initial-admin-secret -o jsonpath='{.data.password}' | base64 -d)
First model:   kubectl -n wikipulse exec deploy/prefect-worker -- prefect deployment run build-dataset/manual --param source=rc_api
               then: prefect deployment run train/manual   (see deploy/k8s/README.md)
EOF
