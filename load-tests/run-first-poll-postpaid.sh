#!/usr/bin/env bash
# Time postpaid rating from the first poll after the workers resume.
#
# Freezes every listed worker (SIGSTOP on the JVM), loads the postpaid topic,
# resumes them (SIGCONT), waits until the rating group lag is 0, then reads
# RATING_TIMING from all worker logs. first-poll-summary.py starts the clock
# at the earliest batch start after resume (first consumer poll), not at CONT.
#
# Workers must already be running with APP_RATING_LOAD_TEST_TIMING=true and
# CLICKHOUSE_ENABLED=true. The freeze must stay shorter than the Kafka session
# timeout (typically 45s) and shorter than any liveness window — both JVMs are
# frozen, so no consumer heartbeats run during produce.
#
#   WORKER_NAMESPACE=mpilotv2 \
#   WORKER_PODS='mpilot-worker-aaa mpilot-worker-bbb' \
#   KAFKA_BOOTSTRAP_SERVERS=broker:9092 \
#   TENANT_ID=<tenant> ORGANIZATION_ID=<org> \
#   ./run-first-poll-postpaid.sh
#
# If WORKER_PODS / WORKER_POD is unset, all Running pods matching
# WORKER_POD_SELECTOR (default app.kubernetes.io/name=mpilot-worker) are used.
# Distroless images have no kill(1); freeze/resume uses kubectl debug + busybox.

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

: "${WORKER_NAMESPACE:?set WORKER_NAMESPACE}"
: "${KAFKA_BOOTSTRAP_SERVERS:?set KAFKA_BOOTSTRAP_SERVERS}"
: "${TENANT_ID:?set TENANT_ID}"
: "${ORGANIZATION_ID:?set ORGANIZATION_ID}"

JAVA_PID="${JAVA_PID:-1}"
WORKER_CONTAINER="${WORKER_CONTAINER:-mpilot-worker}"
WORKER_POD_SELECTOR="${WORKER_POD_SELECTOR:-app.kubernetes.io/name=mpilot-worker}"
DEBUG_IMAGE="${DEBUG_IMAGE:-busybox:1.36}"
RPS="${RPS:-20000}"
DURATION="${DURATION:-20s}"
WARMUP="${WARMUP:-8s}"
PUBLISH_TIMEOUT="${PUBLISH_TIMEOUT:-10m}"
# Multi service/account pairs for Dev postpaid (round-robin). Override with
# LOADGEN_TARGETS / LOADGEN_TARGETS_FILE, or leave empty to use loadgen defaults.
TARGETS="${LOADGEN_TARGETS:-}"
TARGETS_FILE="${LOADGEN_TARGETS_FILE:-${SCRIPT_DIR}/targets.dev.txt}"
if [[ ! -f "${TARGETS_FILE}" ]]; then
  TARGETS_FILE=""
fi

loadgen_target_args=()
if [[ -n "${TARGETS}" ]]; then
  loadgen_target_args+=(--targets "${TARGETS}")
elif [[ -n "${TARGETS_FILE}" ]]; then
  loadgen_target_args+=(--targets-file "${TARGETS_FILE}")
fi

resolve_worker_pods() {
  local pods=()
  if [[ -n "${WORKER_PODS:-}" ]]; then
    # shellcheck disable=SC2206
    pods=(${WORKER_PODS})
  elif [[ -n "${WORKER_POD:-}" ]]; then
    pods=("$WORKER_POD")
  else
    mapfile -t pods < <(kubectl -n "$WORKER_NAMESPACE" get pods \
      -l "$WORKER_POD_SELECTOR" --field-selector=status.phase=Running \
      -o jsonpath='{range .items[*]}{.metadata.name}{"\n"}{end}')
  fi
  if [[ ${#pods[@]} -eq 0 ]]; then
    echo "no running worker pods found (set WORKER_PODS or WORKER_POD)" >&2
    exit 1
  fi
  printf '%s\n' "${pods[@]}"
}

mapfile -t WORKER_POD_LIST < <(resolve_worker_pods)
echo "workers (${#WORKER_POD_LIST[@]}): ${WORKER_POD_LIST[*]}"

# Distroless worker images have no kill(1). Signal the JVM via an ephemeral
# busybox that shares the target container's process namespace.
signal_jvm() {
  local pod="$1" sig="$2"
  local name="fp-$(echo "$sig" | tr '[:upper:]' '[:lower:]')-$(date +%s)-$RANDOM"
  echo "  ${pod}: kill -${sig} ${JAVA_PID}"
  kubectl -n "$WORKER_NAMESPACE" debug "$pod" \
    -c "$name" \
    --image="$DEBUG_IMAGE" \
    --target="$WORKER_CONTAINER" \
    --share-processes \
    --quiet \
    -- kill "-${sig}" "$JAVA_PID" >/dev/null
}

# Optional post-signal check (do not call between STOP and produce — burns freeze budget).
verify_jvm_states() {
  local pod name state
  for pod in "${WORKER_POD_LIST[@]}"; do
    name="fp-state-$(date +%s)-$RANDOM"
    kubectl -n "$WORKER_NAMESPACE" debug "$pod" \
      -c "$name" \
      --image="$DEBUG_IMAGE" \
      --target="$WORKER_CONTAINER" \
      --share-processes \
      --quiet \
      -- sh -c "grep ^State: /proc/${JAVA_PID}/status" >/dev/null || true
    state="$(kubectl -n "$WORKER_NAMESPACE" logs "$pod" -c "$name" 2>/dev/null | tr -d '\r' || true)"
    echo "  ${pod}: ${state:-state unknown}"
  done
}

signal_all() {
  local sig="$1" pod
  for pod in "${WORKER_POD_LIST[@]}"; do
    signal_jvm "$pod" "$sig"
  done
}

echo "warmup: ${RPS} rps for ${WARMUP}, workers stay running"
KAFKA_BOOTSTRAP_SERVERS="$KAFKA_BOOTSTRAP_SERVERS" TENANT_ID="$TENANT_ID" ORGANIZATION_ID="$ORGANIZATION_ID" \
  "${SCRIPT_DIR}/run-kafka-ingest-loadgen.sh" --pipeline postpaid --rps "$RPS" --duration "$WARMUP" \
  --c 256 --publish-timeout "$PUBLISH_TIMEOUT" "${loadgen_target_args[@]}"

echo "freezing ${#WORKER_POD_LIST[@]} worker(s) pid ${JAVA_PID}"
signal_all STOP

echo "producing ${RPS} rps for ${DURATION} while workers are frozen"
KAFKA_BOOTSTRAP_SERVERS="$KAFKA_BOOTSTRAP_SERVERS" TENANT_ID="$TENANT_ID" ORGANIZATION_ID="$ORGANIZATION_ID" \
  "${SCRIPT_DIR}/run-kafka-ingest-loadgen.sh" --pipeline postpaid --rps "$RPS" --duration "$DURATION" \
  --c 256 --skip-publish-wait "${loadgen_target_args[@]}"

RESUME_AT="$(python3 -c 'import datetime; print(datetime.datetime.now(datetime.timezone.utc).isoformat(timespec="milliseconds").replace("+00:00","Z"))')"
echo "resuming at ${RESUME_AT}"
signal_all CONT

echo "waiting for rating lag 0"
(
  cd "${SCRIPT_DIR}/first-poll-wait"
  GOWORK=off go run . -brokers "$KAFKA_BOOTSTRAP_SERVERS" -tenant-id "$TENANT_ID" -timeout "$PUBLISH_TIMEOUT"
)

LOG_FILE="${LOG_FILE:-/tmp/postpaid-worker-pod.log}"
: > "$LOG_FILE"
for pod in "${WORKER_POD_LIST[@]}"; do
  echo "===== logs ${pod} =====" >> "$LOG_FILE"
  log_args=(-n "$WORKER_NAMESPACE" logs "$pod")
  if [[ -n "$WORKER_CONTAINER" ]]; then
    log_args+=(-c "$WORKER_CONTAINER")
  fi
  kubectl "${log_args[@]}" >> "$LOG_FILE" || true
done
python3 "${SCRIPT_DIR}/first-poll-summary.py" "$LOG_FILE" "$RESUME_AT"
