#!/usr/bin/env bash
# Create / update the Kubernetes Secrets of the kind cluster from .env (or the .env.example
# defaults when .env does not exist). Idempotent; never prints secret values.
#   - monitoring/grafana-admin           Grafana admin user/password
#   - monitoring/grafana-db              password of the read-only Postgres role grafana_reader
#   - monitoring/alertmanager-notify     Telegram bot token + chat id, Discord webhook URL
#   - wikipulse/seaweedfs-s3-config      SeaweedFS S3 identities (same keys as Compose)
#   - wikipulse/wikipulse-secrets        DB passwords/DSNs, S3 keys, user-hash salt
# Usage: scripts/k8s_secrets.sh [ENV_FILE]
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
ENV_FILE="${1:-$ROOT/.env}"
[[ -f "$ENV_FILE" ]] || ENV_FILE="$ROOT/.env.example"

# env_get KEY DEFAULT -> value of KEY in $ENV_FILE (last wins, surrounding quotes removed)
env_get() {
  local key="$1" default="${2:-}" value
  value="$(sed -n "s/^[[:space:]]*${key}=//p" "$ENV_FILE" | tail -n 1 | tr -d '\r')"
  value="${value%\"}"; value="${value#\"}"; value="${value%\'}"; value="${value#\'}"
  printf '%s' "${value:-$default}"
}

apply_secret() {  # apply_secret NAMESPACE NAME --from-literal=... | --from-file=...
  local ns="$1" name="$2"; shift 2
  kubectl create namespace "$ns" --dry-run=client -o yaml | kubectl apply -f - >/dev/null
  kubectl -n "$ns" create secret generic "$name" "$@" --dry-run=client -o yaml \
    | kubectl apply --server-side --force-conflicts -f - >/dev/null
  echo "  secret $ns/$name applied"
}

echo "Secrets from $(basename "$ENV_FILE")"

POSTGRES_PASSWORD="$(env_get POSTGRES_PASSWORD postgres-change-me)"
DB_PASSWORD="$(env_get WIKIPULSE_DB_PASSWORD wikipulse)"
GRAFANA_DB_PASSWORD="$(env_get GRAFANA_DB_PASSWORD grafana-reader-change-me)"
AWS_KEY="$(env_get AWS_ACCESS_KEY_ID wikipulse)"
AWS_SECRET="$(env_get AWS_SECRET_ACCESS_KEY wikipulse-secret)"

apply_secret monitoring grafana-db --from-literal=GRAFANA_DB_PASSWORD="$GRAFANA_DB_PASSWORD"
apply_secret monitoring grafana-admin \
  --from-literal=admin-user="$(env_get GRAFANA_ADMIN_USER admin)" \
  --from-literal=admin-password="$(env_get GRAFANA_ADMIN_PASSWORD admin-change-me)"

apply_secret monitoring alertmanager-notify \
  --from-literal=telegram-bot-token="$(env_get TELEGRAM_BOT_TOKEN 000000000:placeholder-telegram-bot-token)" \
  --from-literal=telegram-chat-id="$(env_get TELEGRAM_CHAT_ID -1000000000000)" \
  --from-literal=discord-webhook-url="$(env_get DISCORD_WEBHOOK_URL https://discord.com/api/webhooks/000000000000000000/placeholder)"

S3_CONFIG="$(cat <<JSON
{
  "identities": [
    {
      "name": "wikipulse",
      "credentials": [{"accessKey": "${AWS_KEY}", "secretKey": "${AWS_SECRET}"}],
      "actions": ["Admin", "Read", "List", "Tagging", "Write"]
    }
  ]
}
JSON
)"
apply_secret wikipulse seaweedfs-s3-config --from-literal=seaweedfs_s3_config="$S3_CONFIG"

apply_secret wikipulse wikipulse-secrets \
  --from-literal=POSTGRES_PASSWORD="$POSTGRES_PASSWORD" \
  --from-literal=WIKIPULSE_DB_PASSWORD="$DB_PASSWORD" \
  --from-literal=GRAFANA_DB_PASSWORD="$GRAFANA_DB_PASSWORD" \
  --from-literal=WIKIPULSE_POSTGRES_DSN="postgresql://wikipulse:${DB_PASSWORD}@postgres:5432/wikipulse" \
  --from-literal=MLFLOW_BACKEND_STORE_URI="postgresql://wikipulse:${DB_PASSWORD}@postgres:5432/mlflow" \
  --from-literal=PREFECT_SERVER_DATABASE_CONNECTION_URL="postgresql+asyncpg://wikipulse:${DB_PASSWORD}@postgres:5432/prefect" \
  --from-literal=AWS_ACCESS_KEY_ID="$AWS_KEY" \
  --from-literal=AWS_SECRET_ACCESS_KEY="$AWS_SECRET" \
  --from-literal=WIKIPULSE_USER_HASH_SALT="$(env_get WIKIPULSE_USER_HASH_SALT change-me)"
