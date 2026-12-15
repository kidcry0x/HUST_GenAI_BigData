#!/usr/bin/env bash
# Public demo of WikiPulse over Cloudflare quick tunnels (docs/demo.md).
#
#   bash scripts/demo.sh init    # create the login in .env if missing (DEMO_USER, DEMO_PASSWORD)
#   bash scripts/demo.sh up      # init, then start gateway + tunnels and print the links
#   bash scripts/demo.sh urls    # print the current public links (they change after a restart)
#   bash scripts/demo.sh down    # stop and remove the demo containers (the stack keeps running)
#   bash scripts/demo.sh domain  # serve the portal on the team's own domain through a named tunnel
#                                # (DEMO_DOMAIN, DEMO_TUNNEL, CLOUDFLARED_DIR in .env; docs/demo.md)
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

# Named tunnel on DEMO_DOMAIN. CLOUDFLARED_DIR must hold cert.pem (`cloudflared tunnel login`) and
# the credentials JSON of DEMO_TUNNEL (`cloudflared tunnel create`). Writes .cache/demo/cloudflared.yml,
# adds one CNAME per hostname (an existing record of the same name is left alone) and starts
# the `tunnel-domain` container. The quick tunnels are not needed for these hostnames.
# service id, subdomain, gateway port (deploy/demo/Caddyfile)
DOMAIN_HOSTS=(
  "portal wikipulse 8080"
  "grafana grafana 8081"
  "mlflow mlflow 8082"
  "prefect prefect 8083"
  "prometheus prometheus 8084"
  "alertmanager alertmanager 8085"
  "api api 8086"
  "k8s-grafana k8s-grafana 8091"
  "k8s-rollouts k8s-rollouts 8092"
)

cf() {
  MSYS2_ARG_CONV_EXCL='*' docker run --rm -v "$(env_get CLOUDFLARED_DIR):/etc/cloudflared" \
    cloudflare/cloudflared:2026.12.0 tunnel --origincert /etc/cloudflared/cert.pem "$@"
}

domain() {
  local domain tunnel dir id cfg
  domain=$(env_get DEMO_DOMAIN); tunnel=$(env_get DEMO_TUNNEL); dir=$(env_get CLOUDFLARED_DIR)
  [[ -n $domain && -n $tunnel && -n $dir ]] || { echo "set DEMO_DOMAIN, DEMO_TUNNEL, CLOUDFLARED_DIR in $ENV_FILE" >&2; exit 1; }
  [[ -f $dir/cert.pem ]] || { echo "$dir/cert.pem is missing: run cloudflared tunnel login first" >&2; exit 1; }
  id=$(cf list --name "$tunnel" -o json | sed -n 's/.*"id": *"\([0-9a-f-]\{36\}\)".*/\1/p' | head -1)
  [[ -n $id && -f $dir/$id.json ]] || { echo "tunnel $tunnel or its credentials ($dir/<id>.json) not found" >&2; exit 1; }
  mkdir -p .cache/demo
  cfg=.cache/demo/cloudflared.yml
  {
    echo "# written by scripts/demo.sh domain"
    echo "tunnel: $id"
    echo "credentials-file: /etc/cloudflared/$id.json"
    echo "metrics: 0.0.0.0:20241"
    echo "ingress:"
    for h in "${DOMAIN_HOSTS[@]}"; do
      read -r _ sub port <<<"$h"
      echo "  - hostname: $sub.$domain"
      echo "    service: http://demo-gateway:$port"
    done
    echo "  - service: http_status:404"
  } >"$cfg"
  for h in "${DOMAIN_HOSTS[@]}"; do
    read -r _ sub _ <<<"$h"
    cf route dns "$tunnel" "$sub.$domain" 2>&1 | tail -1
  done
  # The gateway reads DEMO_DOMAIN at start: recreate it, then the named tunnel. The quick tunnels
  # are stopped, so no new trycloudflare.com hostnames are requested.
  docker compose --profile demo stop "${TUNNELS[@]/#/tunnel-}" >/dev/null 2>&1 || true
  docker compose --profile demo --profile domain up -d --force-recreate demo-gateway tunnel-domain
  echo "Portal: https://wikipulse.$domain/?k=$(key)"
  for h in "${DOMAIN_HOSTS[@]:1}"; do
    read -r name sub _ <<<"$h"
    printf '  %-13s https://%s.%s\n' "$name" "$sub" "$domain"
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
  domain) domain ;;
  down)
    docker compose --profile demo rm -sf demo-gateway demo-announce "${TUNNELS[@]/#/tunnel-}"
    ;;
  *)
    sed -n '2,11p' "$0"
    exit 2
    ;;
esac
