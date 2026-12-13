#!/bin/sh
# Sends the portal's public link to Telegram each time it changes: a Cloudflare quick tunnel gets a
# new hostname whenever its container starts (reboot, Docker restart). Without a valid bot token it
# only logs the hostname (`docker compose logs demo-announce`); the link with the key is printed by
# `bash scripts/demo.sh urls`.
set -u

KEY=$(printf '%s' "wikipulse-demo:${DEMO_PASSWORD:-}" | sha256sum | cut -c1-32)
BOT=$(cat /run/secrets/telegram_bot_token 2>/dev/null || true)
CHAT=$(cat /run/secrets/telegram_chat_id 2>/dev/null || true)
sent=""
retry_at=0

while :; do
  host=$(curl -fsS --max-time 5 http://tunnel-portal:20241/quicktunnel 2>/dev/null |
    sed -n 's/.*"hostname":"\([^"]*\)".*/\1/p')
  now=$(date +%s)
  if [ -n "$host" ] && [ "$host" != "$sent" ] && [ "$now" -ge "$retry_at" ]; then
    if [ -z "$BOT" ] || [ -z "$CHAT" ]; then
      echo "portal: https://$host (no Telegram bot configured)"
      sent=$host
    elif curl -fsS --max-time 15 -o /dev/null "https://api.telegram.org/bot$BOT/sendMessage" \
        --data-urlencode "chat_id=$CHAT" \
        --data-urlencode "text=WikiPulse demo (link mới): https://$host/?k=$KEY" 2>/dev/null; then
      echo "portal: https://$host (sent to Telegram)"
      sent=$host
    else
      echo "portal: https://$host (Telegram refused the message; retry in 10 min)"
      retry_at=$((now + 600))
    fi
  fi
  sleep 30
done
