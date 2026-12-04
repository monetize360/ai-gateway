#!/usr/bin/env bash
# Time postpaid rating from the first poll after the worker resumes.
#
# The worker pod must already be running, one replica, with
# APP_RATING_LOAD_TEST_TIMING=true and CLICKHOUSE_ENABLED=true.
# This script freezes that pod, loads the postpaid topic, resumes it, waits
# until the rating group lag is 0, then reads the pod log.
#
# The freeze must be shorter than the Kafka session timeout (45s) and shorter
# than the pod liveness window (periodSeconds x failureThreshold).
#
#   WORKER_NAMESPACE=qa WORKER_POD=mpilot-worker-0 \
#   KAFKA_BOOTSTRAP_SERVERS=broker:9092 \
#   TENANT_ID=<tenant> ORGANIZATION_ID=<org> \
#   ./run-first-poll-postpaid.sh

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

kubectl_exec() {
  local args=(-n "$WORKER_NAMESPACE" exec "$WORKER_POD")
  if [[ -n "$WORKER_CONTAINER" ]]; then
    args+=(-c "$WORKER_CONTAINER")
  fi
  kubectl "${args[@]}" -- "$@"
}

echo "warmup: ${RPS} rps for ${WARMUP}, worker stays running"
KAFKA_BOOTSTRAP_SERVERS="$KAFKA_BOOTSTRAP_SERVERS" TENANT_ID="$TENANT_ID" ORGANIZATION_ID="$ORGANIZATION_ID" \
  "${SCRIPT_DIR}/run-kafka-ingest-loadgen.sh" --pipeline postpaid --rps "$RPS" --duration "$WARMUP" \
  --c 256 --publish-timeout "$PUBLISH_TIMEOUT" "${loadgen_target_args[@]}"

echo "freezing worker pid ${JAVA_PID}"
kubectl_exec kill -STOP "$JAVA_PID"

echo "producing ${RPS} rps for ${DURATION} while the worker is frozen"
KAFKA_BOOTSTRAP_SERVERS="$KAFKA_BOOTSTRAP_SERVERS" TENANT_ID="$TENANT_ID" ORGANIZATION_ID="$ORGANIZATION_ID" \
  "${SCRIPT_DIR}/run-kafka-ingest-loadgen.sh" --pipeline postpaid --rps "$RPS" --duration "$DURATION" \
  --c 256 --skip-publish-wait "${loadgen_target_args[@]}"

RESUME_AT="$(python3 -c 'import datetime; print(datetime.datetime.now(datetime.timezone.utc).isoformat(timespec="milliseconds").replace("+00:00","Z"))')"
echo "resuming at ${RESUME_AT}"
kubectl_exec kill -CONT "$JAVA_PID"

echo "waiting for rating lag 0"
(
  cd "${SCRIPT_DIR}/first-poll-wait"
  GOWORK=off go run . -brokers "$KAFKA_BOOTSTRAP_SERVERS" -tenant-id "$TENANT_ID" -timeout "$PUBLISH_TIMEOUT"
)

LOG_FILE="${LOG_FILE:-/tmp/postpaid-worker-pod.log}"
log_args=(-n "$WORKER_NAMESPACE" logs "$WORKER_POD")
if [[ -n "$WORKER_CONTAINER" ]]; then
  log_args+=(-c "$WORKER_CONTAINER")
fi
kubectl "${log_args[@]}" > "$LOG_FILE"
python3 "${SCRIPT_DIR}/first-poll-summary.py" "$LOG_FILE" "$RESUME_AT"
