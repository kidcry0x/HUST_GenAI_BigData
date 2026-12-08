#!/usr/bin/env bash
# Chaos 2 - poison messages in wiki.edits.raw (data self-healing).
# Produces COUNT malformed records (broken JSON, missing fields, wrong types) straight into Kafka.
# Expected: validator routes every one of them to wiki.edits.dlq, keeps processing valid edits,
# never crashes; WikiPulseDLQRateHigh may fire (invalid ratio > 0.1 % for 15 min).
# MTTR = injection -> all COUNT records counted as invalid (quarantined) and valid edits flowing.
#   scripts/chaos/inject-malformed-events.sh        COUNT=200 TARGET=compose scripts/chaos/inject-malformed-events.sh
source "$(dirname "${BASH_SOURCE[0]}")/_lib.sh"

COUNT="${COUNT:-100}"
TOPIC="${TOPIC:-wiki.edits.raw}"
INVALID='sum(wikipulse_validator_events_total{outcome="invalid"})'
VALID='sum(wikipulse_validator_events_total{outcome="valid"})'

payloads() {  # COUNT lines, one malformed record per line (key|value, parse.key=true)
  local i
  for (( i = 0; i < COUNT; i++ )); do
    case $(( i % 5 )) in
      0) echo "chaos|this is not json ${i}" ;;
      1) echo "chaos|{\"meta\": {\"id\": \"chaos-${i}\"}, \"payload\": " ;;
      2) echo "chaos|{\"stream\": \"recentchange\", \"payload\": {\"type\": \"edit\"}}" ;;
      3) echo "chaos|{\"stream\": \"recentchange\", \"payload\": {\"wiki\": 42, \"rev_id\": \"abc\", \"timestamp\": \"yesterday\"}}" ;;
      4) echo "chaos|[1, 2, 3, ${i}]" ;;
    esac
  done
}

PRODUCER_ARGS=(--bootstrap-server localhost:9092 --topic "$TOPIC" --property parse.key=true --property "key.separator=|")

BEFORE_INVALID="$(prom_query "$INVALID")"; BEFORE_INVALID="${BEFORE_INVALID:-0}"
BEFORE_VALID="$(prom_query "$VALID")"; BEFORE_VALID="${BEFORE_VALID:-0}"
log "invalid so far: $BEFORE_INVALID - injecting $COUNT malformed records into $TOPIC"

T0="$(now_ms)"
if [[ "$TARGET" == "k8s" ]]; then
  POD="${KAFKA_POD:-wikipulse-dual-role-0}"
  payloads | kubectl -n "$NS" exec -i "$POD" -c kafka -- \
    env KAFKA_HEAP_OPTS=-Xmx64m /opt/kafka/bin/kafka-console-producer.sh "${PRODUCER_ARGS[@]}"
else
  payloads | compose exec -T -e KAFKA_HEAP_OPTS=-Xmx64m kafka \
    /opt/kafka/bin/kafka-console-producer.sh "${PRODUCER_ARGS[@]}"
fi
T_SENT="$(now_ms)"; log "records produced"

TARGET_INVALID="$("$PY" -c "print(float('$BEFORE_INVALID') + $COUNT)")"
quarantined() { local v; v="$(prom_query "$INVALID")"; [[ -n "$v" ]] && num_ge "$v" "$TARGET_INVALID"; }
valid_flowing() { local v; v="$(prom_query "$VALID")"; [[ -n "$v" ]] && num_ge "$v" "$("$PY" -c "print(float('$BEFORE_VALID') + 1)")"; }

wait_until "$COUNT records counted as invalid (DLQ)" quarantined
T_DLQ="$(now_ms)"; log "all malformed records quarantined in wiki.edits.dlq"
wait_until "valid edits still flowing" valid_flowing
T_OK="$(now_ms)"

if [[ "$TARGET" == "k8s" ]]; then
  restarts="$(kubectl -n "$NS" get pod -l app.kubernetes.io/name=validator -o jsonpath='{.items[*].status.containerStatuses[0].restartCount}')"
  log "validator restarts: ${restarts:-?} (expected: unchanged)"
fi
log "DLQ ratio (15m): $(prom_query 'sum(rate(wikipulse_validator_events_total{outcome="invalid"}[15m])) / sum(rate(wikipulse_validator_events_total[15m]))')"

report "inject $COUNT malformed events" "$T0" "records produced" "$T_SENT" "all quarantined in DLQ" "$T_DLQ" "valid edits flowing" "$T_OK"
