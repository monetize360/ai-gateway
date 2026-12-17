#!/usr/bin/env bash
# Time usage rating for the usage-to-invoice design, with the worker running the whole time.
#
# The clock starts the moment the command that inserts the events starts (START_AT). Two throughputs
# are reported, both measured from START_AT:
#
#   RATING THROUGHPUT  ends when the last poll returned. A poll returns after the Redis debit,
#                      the charge journal enqueue and the balance publish are done and its
#                      Kafka offsets are committed. The rating consumer group reaching lag 0
#                      is the signal that this is over.
#   TOTAL THROUGHPUT   ends when the rated events are saved: after lag 0 a second poll waits
#                      until the Redis charge journal (pending and claimed batches) is empty,
#                      which means the drain job wrote the last rated event.
#
# Flow: warm up (the worker keeps running), wait for the warmup journal to drain, note START_AT,
# load the tenant usage topic {topic-prefix}_{tenantId} (default usage_events_<tenantId>) while
# the worker rates it, wait for rating group {rating-group-prefix}-{tenantId} to reach lag 0, wait
# for the journal to drain, then read RATING_TIMING from the worker log. The worker is never
# stopped or paused, so nothing here needs permission to debug or signal the worker pod.
#
# The worker must already be running with APP_RATING_LOAD_TEST_TIMING=true.
#
# The journal poll reads Redis directly, so Redis must be reachable from this machine
# (port-forward it if needed) using the variables the worker uses: REDIS_HOST, REDIS_PORT,
# REDIS_PASSWORD, REDIS_SSL_ENABLED, REDIS_CLUSTER and optionally
# APP_RATING_REDIS_COUNTER_KEY_PREFIX.
#
# The worker log is read with `kubectl logs`. If that is not allowed from here, the script prints
# START_AT, RATING_LAG_ZERO_AT and JOURNAL_DRAINED_AT and the command that finishes the summary
# from a machine that can read the log (or set LOG_FILE to a log you saved yourself).
#
#   WORKER_NAMESPACE=mpilotv2 \
#   WORKER_POD=mpilot-worker-aaa \
#   KAFKA_BOOTSTRAP_SERVERS=broker:9092 \
#   REDIS_HOST=localhost REDIS_PORT=6379 \
#   ./run-rating-test.sh
#
# Optional: TENANT_ID, ORGANIZATION_ID, SERVICE_ID, BILLING_ACCOUNT_REF (defaults are in
#           loadgen/main.go and TENANT_ID below), LOADGEN_TARGETS or LOADGEN_TARGETS_FILE
#           (for example targets.dev.txt) to round-robin several service/account pairs,
#           KAFKA_USAGE_TOPIC_PREFIX and KAFKA_USAGE_RATING_GROUP_PREFIX (the worker's
#           topic and group prefixes), JOURNALS=rated_event,wallet_line_item (default rated_event),
#           WORKER_CONTAINER (default mpilot-worker), LOG_FILE, DRAIN_TIMEOUT=10m,
#           RATING_TIMEOUT=10m (rating lag wait), RPS, DURATION, WARMUP.

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

: "${WORKER_NAMESPACE:?set WORKER_NAMESPACE}"
: "${WORKER_POD:?set WORKER_POD}"
: "${KAFKA_BOOTSTRAP_SERVERS:?set KAFKA_BOOTSTRAP_SERVERS}"

# The loadgen and the poller read these from the environment, so export them once.
export TENANT_ID="${TENANT_ID:-7dc47c63-0083-4974-9415-77c018fb3df1}"
export KAFKA_BOOTSTRAP_SERVERS

WORKER_CONTAINER="${WORKER_CONTAINER:-mpilot-worker}"
RPS="${RPS:-20000}"
DURATION="${DURATION:-20s}"
WARMUP="${WARMUP:-8s}"
RATING_TIMEOUT="${RATING_TIMEOUT:-10m}"
DRAIN_TIMEOUT="${DRAIN_TIMEOUT:-10m}"
JOURNALS="${JOURNALS:-rated_event}"

utc_now() {
  python3 -c 'import datetime; print(datetime.datetime.now(datetime.timezone.utc).isoformat(timespec="milliseconds").replace("+00:00","Z"))'
}

# Build the poller once, before the run, so compiling cannot delay the polls and the real exit codes are kept.
POLLER_DIR="$(mktemp -d)"
trap 'rm -rf "$POLLER_DIR"' EXIT
POLLER="${POLLER_DIR}/rating-wait"
(cd "${SCRIPT_DIR}/rating-wait" && GOWORK=off go build -o "$POLLER" .)

echo "warmup: ${RPS} rps for ${WARMUP}"
"${SCRIPT_DIR}/run-loadgen.sh" --rps "$RPS" --duration "$WARMUP" --c 256 --rating-timeout "$RATING_TIMEOUT"

# The warmup events are rated by now, but their journal entries may still be waiting to be saved.
# Let them drain so they do not count towards the measured run.
echo "waiting for the warmup journal to drain"
"$POLLER" -skip-lag -journals "$JOURNALS" -drain-timeout "$DRAIN_TIMEOUT" >/dev/null

# The clock starts here, as the command that inserts the events starts.
START_AT="$(utc_now)"
echo "starting at ${START_AT}: producing ${RPS} rps for ${DURATION}, the worker keeps rating while we produce"
"${SCRIPT_DIR}/run-loadgen.sh" --rps "$RPS" --duration "$DURATION" --c 256 --skip-rating-wait

echo "waiting for rating lag 0, then for the journal to drain"
POLL_OUTPUT="${POLLER_DIR}/poll.out"
poll_status=0
"$POLLER" -timeout "$RATING_TIMEOUT" -journals "$JOURNALS" -drain-timeout "$DRAIN_TIMEOUT" \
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

echo "START_AT=${START_AT}"

LOG_FILE="${LOG_FILE:-/tmp/usage-events-rating-worker.log}"
log_args=(-n "$WORKER_NAMESPACE" logs "$WORKER_POD" --since-time="$START_AT")
if [[ -n "$WORKER_CONTAINER" ]]; then
  log_args+=(-c "$WORKER_CONTAINER")
fi
if ! kubectl "${log_args[@]}" > "$LOG_FILE"; then
  echo >&2
  echo "could not read the worker log from here. Finish the summary from a machine that can:" >&2
  echo "  kubectl ${log_args[*]} > worker.log" >&2
  echo "  python3 rating-summary.py worker.log '${START_AT}' '${RATING_LAG_ZERO_AT}' '${JOURNAL_DRAINED_AT}'" >&2
  exit 3
fi
python3 "${SCRIPT_DIR}/rating-summary.py" "$LOG_FILE" "$START_AT" "$RATING_LAG_ZERO_AT" "$JOURNAL_DRAINED_AT"
