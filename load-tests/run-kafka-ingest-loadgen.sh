#!/usr/bin/env bash
# Standalone Kafka producer. Does not start or call the AI gateway.
#
# Topic and key match POST /v1/ingest/usage for the Lotus ingest loadgen:
#   topic = inference-usage_<tenant>
#   key   = loadgen-txn-<n>  (same value as externalTransactionId)
#   partitioner = sticky key (Kafka murmur2)
#
#   ./run-kafka-ingest-loadgen.sh --profile 5k --duration 60s
#   ./run-kafka-ingest-loadgen.sh --profile 10k --duration 60s
#   ./run-kafka-ingest-loadgen.sh --pipeline postpaid --profile 10k --duration 60s
#   KAFKA_BOOTSTRAP_SERVERS=localhost:29092 ./run-kafka-ingest-loadgen.sh --profile 5k
#
# CPU and RSS are sampled once a second into kafka-ingest-loadgen-stats.csv,
# including the wait after produce. Pass --watch java to also sample the MPilot
# process. The gateway is refused if a bifrost process is already running.
#
# --pipeline postpaid produces to inference-usage-postpaid_<tenant> and waits on
# group mpilot-postpaid-usage-rating-<tenant>. Lag 0 there means every event is
# rated: the Redis debit, the charge journal entry and the balance publish are
# done and the offsets are committed. Saving the rated events from the journal
# is not timed here; run-first-poll-postpaid.sh polls the journal for that.
#
# After the produce window the script waits until consumer group
# mpilot-usage-rating-<tenant> has lag 0 on the usage topic. That commit is
# the rating "publish event" step. The JSON summary then includes
# publish_elapsed_sec (produce end to lag 0) and total_sec (start to lag 0).

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
LOADGEN_DIR="${SCRIPT_DIR}/kafka-ingest-loadgen"

PIPELINE="prepaid"
PROFILE="5k"
DURATION="60s"
BROKERS="${KAFKA_BOOTSTRAP_SERVERS:-localhost:29092}"
TENANT_ID="${TENANT_ID:-7dc47c63-0083-4974-9415-77c018fb3df1}"
ORG_ID="${ORGANIZATION_ID:-39bb8703-ea0c-4d79-a3fb-eefc6448249f}"
SERVICE_ID="${SERVICE_ID:-2738fd84-b49f-4e8a-ade1-4b5ec6eb0e9b}"
BILLING_ACCOUNT_REF="${BILLING_ACCOUNT_REF:-Org22}"
WORKERS="64"
WATCH=""
RPS=""
PUBLISH_TIMEOUT="10m"
SKIP_PUBLISH_WAIT=0

usage() {
  cat <<'EOF'
Standalone Kafka usage producer (no gateway).

  ./run-kafka-ingest-loadgen.sh --profile 5k --duration 60s
  ./run-kafka-ingest-loadgen.sh --profile 10k --duration 60s
  ./run-kafka-ingest-loadgen.sh --pipeline postpaid --profile 10k --duration 60s

Flags:
  --pipeline NAME    prepaid (default) or postpaid
  --profile 5k|10k   target rate (default 5k). --rps overrides this.
  --rps N            explicit records per second
  --duration D       e.g. 60s (default 60s)
  --brokers HOSTS    default localhost:29092 or KAFKA_BOOTSTRAP_SERVERS
  --tenant-id ID     default 7dc47c63-0083-4974-9415-77c018fb3df1
  --org-id ID        organizationId on each record
  --service-id ID    serviceId on each record (env SERVICE_ID,
                     default 2738fd84-b49f-4e8a-ade1-4b5ec6eb0e9b)
  --billing-account-ref REF
                     billingAccountRef on each record (env BILLING_ACCOUNT_REF,
                     default Org22)
  --c N              producer goroutines (default 64)
  --watch SUBSTR     also sample matching process CPU/RSS (not the gateway)
  --publish-timeout D
                     wait this long after produce for rating lag 0 (default 10m)
  --skip-publish-wait
                     print the produce summary without waiting for rating lag
EOF
}

while [[ $# -gt 0 ]]; do
  case "$1" in
    --help|-h) usage; exit 0 ;;
    --pipeline) PIPELINE="$2"; shift 2 ;;
    --profile) PROFILE="$2"; shift 2 ;;
    --rps) RPS="$2"; shift 2 ;;
    --duration) DURATION="$2"; shift 2 ;;
    --brokers) BROKERS="$2"; shift 2 ;;
    --tenant-id) TENANT_ID="$2"; shift 2 ;;
    --org-id) ORG_ID="$2"; shift 2 ;;
    --service-id) SERVICE_ID="$2"; shift 2 ;;
    --billing-account-ref) BILLING_ACCOUNT_REF="$2"; shift 2 ;;
    --c) WORKERS="$2"; shift 2 ;;
    --watch) WATCH="$2"; shift 2 ;;
    --publish-timeout) PUBLISH_TIMEOUT="$2"; shift 2 ;;
    --skip-publish-wait) SKIP_PUBLISH_WAIT=1; shift ;;
    *) echo "Unknown arg: $1" >&2; usage; exit 1 ;;
  esac
done

export GOWORK=off
cd "${LOADGEN_DIR}"

args=(
  -pipeline "${PIPELINE}"
  -profile "${PROFILE}"
  -duration "${DURATION}"
  -brokers "${BROKERS}"
  -tenant-id "${TENANT_ID}"
  -org-id "${ORG_ID}"
  -service-id "${SERVICE_ID}"
  -billing-account-ref "${BILLING_ACCOUNT_REF}"
  -c "${WORKERS}"
  -watch "${WATCH}"
  -publish-timeout "${PUBLISH_TIMEOUT}"
)
if [[ "${SKIP_PUBLISH_WAIT}" == 1 ]]; then
  args+=(-skip-publish-wait)
fi
if [[ -n "${RPS}" ]]; then
  args+=(-rps "${RPS}")
fi

exec go run . "${args[@]}"
