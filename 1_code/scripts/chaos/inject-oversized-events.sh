#!/usr/bin/env bash
# Chaos 3b - oversized records in wiki.edits.raw (data self-healing).
# Produces UNDER records of UNDER_BYTES (default 900 KB, just below Kafka's 1 MB message limit)
# and OVER records of OVER_BYTES (default 2 MB, above it) straight into Kafka. The filler is
# quotes, the worst case for the DLQ copy: JSON escaping doubles its size.
# Expected:
#   - under the limit: the validator marks them invalid (`too_large`, above 64 KB) without parsing
#     them and sends a 2 KB preview to wiki.edits.dlq; valid edits keep flowing; no restart.
#   - over the limit: Kafka refuses them at the producer (RecordTooLargeException), nothing enters.
# Real records are about 1.4 KB (largest of 30,427 sampled on 16/12/2026: 2.8 KB). Before the fix of
# that day, a record of the first kind made the DLQ copy too large to produce (MSG_SIZE_TOO_LARGE):
# the batch failed, the validator exited and Kafka redelivered the same batch (a poison pill).
# MTTR = injection -> all UNDER records counted as too_large and valid edits flowing.
#   TARGET=compose scripts/chaos/inject-oversized-events.sh
source "$(dirname "${BASH_SOURCE[0]}")/_lib.sh"

UNDER="${UNDER:-3}"
UNDER_BYTES="${UNDER_BYTES:-900000}"
OVER="${OVER:-1}"
OVER_BYTES="${OVER_BYTES:-2000000}"
TOPIC="${TOPIC:-wiki.edits.raw}"
TOO_LARGE='sum(wikipulse_validator_invalid_total{error_type="too_large"})'
VALID='sum(wikipulse_validator_events_total{outcome="valid"})'

payloads() {  # one record per line (key|value, parse.key=true): UNDER small-enough, then OVER
  "$PY" - "$UNDER" "$UNDER_BYTES" "$OVER" "$OVER_BYTES" <<'EOF'
import sys
under, under_bytes, over, over_bytes = map(int, sys.argv[1:5])
for i, size in enumerate([under_bytes] * under + [over_bytes] * over):
    head = '{"oversize-test": %d, "filler": "' % i
    sys.stdout.write("oversize|" + head + '"' * (size - len(head) - 2) + '"}\n')
EOF
}

restarts() {
  if [[ "$TARGET" == "k8s" ]]; then
    kubectl -n "$NS" get pod -l app.kubernetes.io/name=validator \
      -o jsonpath='{.items[*].status.containerStatuses[0].restartCount}'
  else
    docker inspect -f '{{.RestartCount}} {{.State.StartedAt}}' "$(compose ps -q validator)"
  fi
}

PRODUCER_ARGS=(--bootstrap-server localhost:9092 --topic "$TOPIC" --property parse.key=true --property "key.separator=|")
ERRORS="$(mktemp)"
trap 'rm -f "$ERRORS"' EXIT

BEFORE="$(prom_query "$TOO_LARGE")"; BEFORE="${BEFORE:-0}"
BEFORE_VALID="$(prom_query "$VALID")"; BEFORE_VALID="${BEFORE_VALID:-0}"
R0="$(restarts)"
log "too_large so far: $BEFORE - injecting $UNDER x $UNDER_BYTES B and $OVER x $OVER_BYTES B into $TOPIC"

T0="$(now_ms)"
if [[ "$TARGET" == "k8s" ]]; then
  POD="${KAFKA_POD:-wikipulse-dual-role-0}"
  payloads | kubectl -n "$NS" exec -i "$POD" -c kafka -- \
    env KAFKA_HEAP_OPTS=-Xmx128m /opt/kafka/bin/kafka-console-producer.sh "${PRODUCER_ARGS[@]}" 2>"$ERRORS" || true
else
  payloads | compose exec -T -e KAFKA_HEAP_OPTS=-Xmx128m kafka \
    /opt/kafka/bin/kafka-console-producer.sh "${PRODUCER_ARGS[@]}" 2>"$ERRORS" || true
fi
T_SENT="$(now_ms)"
REJECTED="$(grep -c "RecordTooLargeException" "$ERRORS" || true)"
log "records produced; refused by Kafka at the producer: ${REJECTED:-0} of $OVER (expected: all)"
grep -m 1 "RecordTooLargeException" "$ERRORS" | cut -c1-220 || true

TARGET_N="$("$PY" -c "print(float('$BEFORE') + $UNDER)")"
quarantined() { local v; v="$(prom_query "$TOO_LARGE")"; [[ -n "$v" ]] && num_ge "$v" "$TARGET_N"; }
valid_flowing() { local v; v="$(prom_query "$VALID")"; [[ -n "$v" ]] && num_ge "$v" "$("$PY" -c "print(float('$BEFORE_VALID') + 1)")"; }

wait_until "$UNDER oversized records counted as too_large (DLQ)" quarantined
T_DLQ="$(now_ms)"; log "all $UNDER records under the Kafka limit quarantined in wiki.edits.dlq (too_large)"
wait_until "valid edits still flowing" valid_flowing
T_OK="$(now_ms)"
R1="$(restarts)"
log "validator restarts / start time before: $R0, after: $R1 (expected: unchanged)"

report "inject oversized records ($UNDER x $UNDER_BYTES B, $OVER x $OVER_BYTES B)" "$T0" \
  "records produced" "$T_SENT" "all under-limit records in DLQ" "$T_DLQ" "valid edits flowing" "$T_OK"
