#!/usr/bin/env bash
# Standalone Kafka producer for the usage-to-invoice rating path. Does not start or call the AI gateway.
#
# Produces UsageEventPayload JSON to the tenant usage topic {topic-prefix}_{tenantId}
# (default usage_events_<tenantId>), keyed by externalTransactionId, then waits until the
# rating group {rating-group-prefix}-{tenantId} (default m360-usage-rating-<tenantId>) has
# lag 0. Lag 0 means every event is rated, debited in Redis, journaled and its balance
# update published. Saving the rated events from the journal is timed by run-rating-test.sh.
#
#   ./run-loadgen.sh --profile 5k --duration 60s
#   ./run-loadgen.sh --rps 1000 --duration 5s --targets-file targets.dev.txt
#   KAFKA_BOOTSTRAP_SERVERS=localhost:29092 ./run-loadgen.sh --profile 10k
#
# Only flags you pass, or the matching environment variables, override the defaults
# that live in loadgen/main.go. CPU and RSS are sampled once a second into
# usage-events-loadgen-stats.csv in the temp directory (see --stats-out in loadgen/main.go).

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
LOADGEN_DIR="${SCRIPT_DIR}/loadgen"

PROFILE="5k"
DURATION="60s"
RPS=""
BROKERS=""
TENANT_ID_ARG=""
ORG_ID_ARG=""
TARGETS="${LOADGEN_TARGETS:-}"
TARGETS_FILE="${LOADGEN_TARGETS_FILE:-}"
SERVICE_ID_ARG=""
BILLING_ACCOUNT_ARG=""
TOPIC_PREFIX_ARG=""
RATING_GROUP_PREFIX_ARG=""
WORKERS="64"
WATCH=""
RATING_TIMEOUT="10m"
SKIP_RATING_WAIT=0

usage() {
  cat <<'EOF'
Standalone Kafka usage producer (no gateway).

  ./run-loadgen.sh --profile 5k --duration 60s
  ./run-loadgen.sh --profile 10k --duration 60s
  ./run-loadgen.sh --rps 1000 --duration 5s --targets-file targets.dev.txt

Flags (defaults are in loadgen/main.go; each has an environment variable):
  --profile 5k|10k   target rate (default 5k). --rps overrides this.
  --rps N            explicit records per second
  --duration D       e.g. 60s (default 60s)
  --brokers HOSTS    env KAFKA_BOOTSTRAP_SERVERS, default localhost:29092
  --tenant-id ID     env TENANT_ID
  --org-id ID        env ORGANIZATION_ID, the organizationId on each record
  --targets LIST     env LOADGEN_TARGETS, comma-separated serviceId:billingAccountRef (round-robin)
  --targets-file F   env LOADGEN_TARGETS_FILE, one serviceId:billingAccountRef per line
  --service-id ID    env SERVICE_ID, single service (ignored when targets are set)
  --billing-account REF
                     env BILLING_ACCOUNT_REF, single billingAccountRef (ignored when targets are set)
  --topic-prefix P   env KAFKA_USAGE_TOPIC_PREFIX, default usage_events (topic is <prefix>_<tenant>)
  --rating-group-prefix P
                     env KAFKA_USAGE_RATING_GROUP_PREFIX, default m360-usage-rating
  --c N              producer goroutines (default 64)
  --watch SUBSTR     also sample matching process CPU/RSS
  --rating-timeout D wait this long after produce for rating lag 0 (default 10m)
  --skip-rating-wait print the produce summary without waiting for rating lag
EOF
}

while [[ $# -gt 0 ]]; do
  case "$1" in
    --help|-h) usage; exit 0 ;;
    --profile) PROFILE="$2"; shift 2 ;;
    --rps) RPS="$2"; shift 2 ;;
    --duration) DURATION="$2"; shift 2 ;;
    --brokers) BROKERS="$2"; shift 2 ;;
    --tenant-id) TENANT_ID_ARG="$2"; shift 2 ;;
    --org-id) ORG_ID_ARG="$2"; shift 2 ;;
    --targets) TARGETS="$2"; shift 2 ;;
    --targets-file) TARGETS_FILE="$2"; shift 2 ;;
    --service-id) SERVICE_ID_ARG="$2"; shift 2 ;;
    --billing-account) BILLING_ACCOUNT_ARG="$2"; shift 2 ;;
    --topic-prefix) TOPIC_PREFIX_ARG="$2"; shift 2 ;;
    --rating-group-prefix) RATING_GROUP_PREFIX_ARG="$2"; shift 2 ;;
    --c) WORKERS="$2"; shift 2 ;;
    --watch) WATCH="$2"; shift 2 ;;
    --rating-timeout) RATING_TIMEOUT="$2"; shift 2 ;;
    --skip-rating-wait) SKIP_RATING_WAIT=1; shift ;;
    *) echo "Unknown arg: $1" >&2; usage; exit 1 ;;
  esac
done

export GOWORK=off
cd "${LOADGEN_DIR}"

# A relative targets file is resolved against this script's directory.
if [[ -n "${TARGETS_FILE}" && "${TARGETS_FILE}" != /* ]]; then
  TARGETS_FILE="${SCRIPT_DIR}/${TARGETS_FILE}"
fi

# LOADGEN_DIMENSIONS_FILE maps each serviceId to the dimension names and values its events carry (see
# targets.dev.dimensions.json). The loadgen reads it from its own directory, so resolve a relative path here.
if [[ -n "${LOADGEN_DIMENSIONS_FILE:-}" && "${LOADGEN_DIMENSIONS_FILE}" != /* ]]; then
  export LOADGEN_DIMENSIONS_FILE="${SCRIPT_DIR}/${LOADGEN_DIMENSIONS_FILE}"
fi

args=(
  -profile "${PROFILE}"
  -duration "${DURATION}"
  -c "${WORKERS}"
  -watch "${WATCH}"
  -rating-timeout "${RATING_TIMEOUT}"
)
add_if_set() {
  local flag="$1" value="$2"
  if [[ -n "${value}" ]]; then
    args+=("${flag}" "${value}")
  fi
}
add_if_set -rps "${RPS}"
add_if_set -brokers "${BROKERS}"
add_if_set -tenant-id "${TENANT_ID_ARG}"
add_if_set -org-id "${ORG_ID_ARG}"
add_if_set -targets "${TARGETS}"
add_if_set -targets-file "${TARGETS_FILE}"
add_if_set -service-id "${SERVICE_ID_ARG}"
add_if_set -billing-account "${BILLING_ACCOUNT_ARG}"
add_if_set -topic-prefix "${TOPIC_PREFIX_ARG}"
add_if_set -rating-group-prefix "${RATING_GROUP_PREFIX_ARG}"
if [[ "${SKIP_RATING_WAIT}" == 1 ]]; then
  args+=(-skip-rating-wait)
fi

exec go run . "${args[@]}"
