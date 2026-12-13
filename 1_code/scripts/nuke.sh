#!/usr/bin/env bash
# Removes everything WikiPulse put into Docker, so that deleting the project folder afterwards leaves
# nothing behind (docs/demo.md, "Gỡ bỏ sau môn học"):
#   - every Compose container of every profile (core, full, llm, demo), its named volumes
#     (Kafka, Postgres, SeaweedFS, Prometheus, Grafana, Ollama models, ...) and the images it used;
#   - the other local wikipulse-* image tags;
#   - the kind cluster `wikipulse` (node container and its volume), the `kind` network and node image.
# Other Docker projects are not touched: no global prune, no build cache removal.
#
#   bash scripts/nuke.sh          # shows what goes, asks before deleting
#   bash scripts/nuke.sh --yes    # no question
set -uo pipefail
cd "$(dirname "$0")/.."

CLUSTER=wikipulse
PROFILES=(--profile core --profile full --profile llm --profile demo)

echo "This deletes, with no undo:"
echo "  containers: $(docker ps -a --filter label=com.docker.compose.project=wikipulse -q | wc -l) Compose containers + kind node '$CLUSTER-control-plane'"
echo "  volumes:    $(docker volume ls -q --filter label=com.docker.compose.project=wikipulse | tr '\n' ' ')"
echo "  images:     the Compose images, $(docker images --format '{{.Repository}}:{{.Tag}}' | grep -E '^wikipulse-' | tr '\n' ' ')kindest/node"
if [[ "${1:-}" != "--yes" ]]; then
  read -r -p "Type DELETE to continue: " answer
  [[ $answer == DELETE ]] || { echo "nothing deleted"; exit 1; }
fi

echo "==> Compose: containers, volumes, images"
docker compose "${PROFILES[@]}" down --volumes --remove-orphans --rmi all

echo "==> other wikipulse-* image tags"
docker images --format '{{.Repository}}:{{.Tag}}' | grep -E '^wikipulse-' | xargs -r docker rmi -f

echo "==> kind cluster"
if [[ -x .tools/bin/kind || -x .tools/bin/kind.exe ]]; then
  PATH="$PWD/.tools/bin:$PATH" kind delete cluster --name "$CLUSTER"
else
  docker rm -f -v "$CLUSTER-control-plane" 2>/dev/null
fi
if docker network inspect kind >/dev/null 2>&1; then
  if [[ -z "$(docker network inspect kind --format '{{range .Containers}}{{.Name}} {{end}}')" ]]; then
    docker network rm kind
  else
    echo "network 'kind' still used by other containers: kept"
  fi
fi
docker images --format '{{.Repository}}:{{.Tag}} {{.ID}}' | awk '$1 ~ /^kindest\/node/ {print $2}' | xargs -r docker rmi -f

echo "==> remaining WikiPulse items in Docker (should be empty):"
docker ps -a --format '{{.Names}}' | grep -E '^wikipulse' || true
docker volume ls -q | grep -E '^wikipulse' || true

cat <<'EOF'

Done. What is left is outside Docker:
  1. the project folder itself (it holds .conda/, 1_code/.tools/, 1_code/.cache/ and 1_code/.env): delete it;
  2. C:\Users\<you>\.wslconfig: the [wsl2] memory/swap lines added for this project, then
     `wsl --shutdown` and delete E:\Docker\wsl-swap.vhdx;
  3. optional: Docker Desktop > Troubleshoot > "Clean / Purge data", or its disk-image compaction,
     to give the freed space back to the drive.
EOF
