#!/usr/bin/env bash
# Time postpaid rating from the first poll after the worker resumes.
#
# Two throughputs are reported, both starting at the first poll of the resumed worker:
#
#   RATING THROUGHPUT  ends when the last poll returned. A poll returns after the Redis
#                      debit, the charge journal enqueue and the balance publish are done
#                      and its Kafka offsets are committed. The poll that sees the rating
#                      consumer group at lag 0 is the signal that this is over.
#   TOTAL THROUGHPUT   ends when the rated events are saved: after lag 0 a second poll
#                      waits until the Redis charge journal (pending and claimed batches)
#                      is empty, which means the drain job wrote the last rated event.
#
# The worker pod must already be running, one replica, with APP_RATING_LOAD_TEST_TIMING=true.
# This script freezes that pod, loads the postpaid topic, resumes it, waits until the rating
# group lag is 0, then until the journal is drained, then reads the pod log.
#
# The journal poll reads Redis directly, so Redis must be reachable from this machine
# (port-forward it if needed) using the same variables the worker uses:
# REDIS_HOST, REDIS_PORT, REDIS_PASSWORD, REDIS_SSL_ENABLED, REDIS_CLUSTER and optionally
# APP_RATING_REDIS_COUNTER_KEY_PREFIX.
#
# The freeze must be shorter than the Kafka session timeout (45s) and shorter
# than the pod liveness window (periodSeconds x failureThreshold).
#
#   WORKER_NAMESPACE=qa WORKER_POD=mpilot-worker-0 \
#   KAFKA_BOOTSTRAP_SERVERS=broker:9092 \
#   REDIS_HOST=localhost REDIS_PORT=6379 \
#   TENANT_ID=<tenant> ORGANIZATION_ID=<org> \
#   ./run-first-poll-postpaid.sh
#
# Optional: SERVICE_ID and BILLING_ACCOUNT_REF (the serviceId and billingAccountRef on every
#           generated usage record; defaults are in run-kafka-ingest-loadgen.sh),
#           JOURNALS=rated_event,wallet_line_item (default rated_event),
#           DRAIN_TIMEOUT=10m, PUBLISH_TIMEOUT=10m (rating lag wait), RPS, DURATION, WARMUP.

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

: "${WORKER_NAMESPACE:?set WORKER_NAMESPACE}"
: "${WORKER_POD:?set WORKER_POD}"
: "${KAFKA_BOOTSTRAP_SERVERS:?set KAFKA_BOOTSTRAP_SERVERS}"
: "${TENANT_ID:?set TENANT_ID}"
: "${ORGANIZATION_ID:?set ORGANIZATION_ID}"

JAVA_PID="${JAVA_PID:-1}"
WORKER_CONTAINER="${WORKER_CONTAINER:-}"
RPS="${RPS:-20000}"
DURATION="${DURATION:-20s}"
WARMUP="${WARMUP:-8s}"
PUBLISH_TIMEOUT="${PUBLISH_TIMEOUT:-10m}"
DRAIN_TIMEOUT="${DRAIN_TIMEOUT:-10m}"
JOURNALS="${JOURNALS:-rated_event}"

kubectl_exec() {
  local args=(-n "$WORKER_NAMESPACE" exec "$WORKER_POD")
  if [[ -n "$WORKER_CONTAINER" ]]; then
    args+=(-c "$WORKER_CONTAINER")
  fi
  kubectl "${args[@]}" -- "$@"
}

# Build once, before the freeze, so compiling cannot delay the polls and the real exit codes are kept.
POLLER_DIR="$(mktemp -d)"
trap 'rm -rf "$POLLER_DIR"' EXIT
POLLER="${POLLER_DIR}/first-poll-wait"
(cd "${SCRIPT_DIR}/first-poll-wait" && GOWORK=off go build -o "$POLLER" .)

echo "warmup: ${RPS} rps for ${WARMUP}, worker stays running"
KAFKA_BOOTSTRAP_SERVERS="$KAFKA_BOOTSTRAP_SERVERS" TENANT_ID="$TENANT_ID" ORGANIZATION_ID="$ORGANIZATION_ID" \
  "${SCRIPT_DIR}/run-kafka-ingest-loadgen.sh" --pipeline postpaid --rps "$RPS" --duration "$WARMUP" \
  --c 256 --publish-timeout "$PUBLISH_TIMEOUT"

# The warmup events are rated by now, but their journal entries may still be waiting to be saved.
# Let them drain so they do not count towards the measured run.
echo "waiting for the warmup journal to drain"
"$POLLER" -brokers "$KAFKA_BOOTSTRAP_SERVERS" -tenant-id "$TENANT_ID" -skip-lag \
  -journals "$JOURNALS" -drain-timeout "$DRAIN_TIMEOUT" >/dev/null

echo "freezing worker pid ${JAVA_PID}"
kubectl_exec kill -STOP "$JAVA_PID"

echo "producing ${RPS} rps for ${DURATION} while the worker is frozen"
KAFKA_BOOTSTRAP_SERVERS="$KAFKA_BOOTSTRAP_SERVERS" TENANT_ID="$TENANT_ID" ORGANIZATION_ID="$ORGANIZATION_ID" \
  "${SCRIPT_DIR}/run-kafka-ingest-loadgen.sh" --pipeline postpaid --rps "$RPS" --duration "$DURATION" \
  --c 256 --skip-publish-wait

RESUME_AT="$(python3 -c 'import datetime; print(datetime.datetime.now(datetime.timezone.utc).isoformat(timespec="milliseconds").replace("+00:00","Z"))')"
echo "resuming at ${RESUME_AT}"
kubectl_exec kill -CONT "$JAVA_PID"

echo "waiting for rating lag 0, then for the journal to drain"
POLL_OUTPUT="${POLLER_DIR}/poll.out"
poll_status=0
"$POLLER" -brokers "$KAFKA_BOOTSTRAP_SERVERS" -tenant-id "$TENANT_ID" \
  -timeout "$PUBLISH_TIMEOUT" -journals "$JOURNALS" -drain-timeout "$DRAIN_TIMEOUT" \
  2>&1 | tee "$POLL_OUTPUT" || poll_status=$?

marker_value() {
  sed -n "s/^$1=//p" "$POLL_OUTPUT" | tail -1
}
RATING_LAG_ZERO_AT="$(marker_value RATING_LAG_ZERO_AT)"
JOURNAL_DRAINED_AT="$(marker_value JOURNAL_DRAINED_AT)"

if [[ -z "$RATING_LAG_ZERO_AT" ]]; then
  echo "rating lag never reached 0 (poller status ${poll_status}); no throughput to report" >&2
  exit 1
fi
if [[ -z "$JOURNAL_DRAINED_AT" ]]; then
  echo "warning: the journal did not drain (poller status ${poll_status}); TOTAL THROUGHPUT will be n/a" >&2
fi

LOG_FILE="${LOG_FILE:-/tmp/postpaid-worker-pod.log}"
log_args=(-n "$WORKER_NAMESPACE" logs "$WORKER_POD")
if [[ -n "$WORKER_CONTAINER" ]]; then
  log_args+=(-c "$WORKER_CONTAINER")
fi
kubectl "${log_args[@]}" > "$LOG_FILE"
python3 "${SCRIPT_DIR}/first-poll-summary.py" "$LOG_FILE" "$RESUME_AT" "$RATING_LAG_ZERO_AT" "$JOURNAL_DRAINED_AT"
