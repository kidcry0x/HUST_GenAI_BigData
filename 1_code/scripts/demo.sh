#!/usr/bin/env bash
# Public demo of WikiPulse over Cloudflare quick tunnels (docs/demo.md).
#
#   bash scripts/demo.sh init    # create the login in .env if missing (DEMO_USER, DEMO_PASSWORD)
#   bash scripts/demo.sh up      # init, then start gateway + tunnels and print the links
#   bash scripts/demo.sh urls    # print the current public links (they change after a restart)
#   bash scripts/demo.sh down    # stop and remove the demo containers (the stack keeps running)
#
# Everything runs in Docker (profile `demo` of docker-compose.yml); nothing is installed on the host.
set -euo pipefail
cd "$(dirname "$0")/.."

ENV_FILE=.env
PORTAL="http://127.0.0.1:${DEMO_PORTAL_HOST_PORT:-18080}"
TUNNELS=(portal grafana mlflow prefect prometheus alertmanager api k8s-grafana k8s-rollouts)

env_get() { grep -E "^$1=" "$ENV_FILE" | tail -1 | cut -d= -f2- || true; }

ensure_login() {
  [[ -f $ENV_FILE ]] || cp .env.example "$ENV_FILE"
  if [[ -z "$(env_get DEMO_PASSWORD)" ]]; then
    local pw
    pw=$(head -c 32 /dev/urandom | sha256sum | cut -c1-20) # no SIGPIPE under pipefail
    if grep -qE '^DEMO_PASSWORD=' "$ENV_FILE"; then # empty line copied from .env.example
      sed -i "s/^DEMO_PASSWORD=.*/DEMO_PASSWORD=$pw/" "$ENV_FILE"
    else
      printf '\n# Public demo (Cloudflare quick tunnels): one login for every UI (docs/demo.md)\nDEMO_USER=wikipulse\nDEMO_PASSWORD=%s\n' \
        "$pw" >>"$ENV_FILE"
    fi
    echo "created the demo login in $ENV_FILE"
  fi
}

key() { printf '%s' "wikipulse-demo:$(env_get DEMO_PASSWORD)" | sha256sum | cut -c1-32; }

host_of() {
  curl -fsS --max-time 5 -u "$(env_get DEMO_USER):$(env_get DEMO_PASSWORD)" "$PORTAL/qt/$1" 2>/dev/null |
    sed -n 's/.*"hostname":"\([^"]*\)".*/\1/p'
}

urls() {
  local k h
  k=$(key)
  h=$(host_of portal)
  if [[ -z $h ]]; then
    echo "the portal tunnel has no hostname yet (starting, or the demo is down): retry in a few seconds" >&2
    return 1
  fi
  echo "Portal (open this one; it lists every other link):"
  echo "  https://$h/?k=$k"
  echo
  echo "Login if a page asks: $(env_get DEMO_USER) / $(env_get DEMO_PASSWORD)"
  echo
  for t in "${TUNNELS[@]:1}"; do
    printf '  %-13s https://%s\n' "$t" "$(host_of "$t")"
  done
}

case "${1:-}" in
  up)
    ensure_login
    if ! docker network inspect kind >/dev/null 2>&1; then
      echo "Docker network 'kind' is missing: create the cluster first (make k8s-up)" >&2
      exit 1
    fi
    docker compose --profile demo up -d demo-gateway demo-announce "${TUNNELS[@]/#/tunnel-}"
    echo "waiting for the tunnels..."
    for _ in $(seq 1 30); do
      urls >/dev/null 2>&1 && break
      sleep 2
    done
    urls
    ;;
  init) ensure_login ;;
  urls) urls ;;
  down)
    docker compose --profile demo rm -sf demo-gateway demo-announce "${TUNNELS[@]/#/tunnel-}"
    ;;
  *)
    sed -n '2,9p' "$0"
    exit 2
    ;;
esac
