#!/usr/bin/env bash
# Time usage rating from the first poll after the worker resumes, with a warm worker and a full backlog.
#
# Flow:
#   1. preflight       worker flag, freeze permission, JVM pid, loadgen pod, clean start (rating lag 0)
#   2. warm-up         produce WARMUP at WARMUP_RPS while the worker runs, wait for rating lag 0 and the
#                      journal to drain, so the caches are warm and nothing from the warm-up is left
#   3. freeze          SIGSTOP the worker JVM. Nothing is polled or rated while it is stopped.
#   4. load            produce RPS for DURATION onto the usage topic. The events just queue.
#   5. resume          SIGCONT the JVM
#   6. wait            until the rating group has lag 0, then until the charge journal is drained
#   7. summary         read RATING_TIMING from the worker log and print the throughput
#
# The clock starts at the FIRST POLL after the resume (the earliest RATING_TIMING batch start), not at
# the resume. RATING THROUGHPUT ends when the last poll returned, which is when the rating group reaches
# lag 0; that observation is printed as a cross-check. TOTAL THROUGHPUT ends when the journal is drained
# and the last rated event is saved. See first-poll-rating-summary.py.
#
# Run it from a machine whose kubectl may use `kubectl debug` on the worker pod. Kafka and Redis are only
# reachable inside the cluster, so the produce and wait steps run in the loadgen pod through `kubectl exec`
# (LOADGEN_POD, found by label app=loadgen when unset). With LOADGEN_LOCAL=1 they run on this machine
# instead, and KAFKA_BOOTSTRAP_SERVERS, REDIS_HOST, REDIS_PORT, KAFKA_USAGE_TOPIC_PREFIX and
# KAFKA_USAGE_RATING_GROUP_PREFIX must be set in the environment.
#
#   ./run-first-poll-rating.sh --check      preflight only: checks everything, freezes nothing
#   ./run-first-poll-rating.sh              the full run
#   RPS=20000 DURATION=20s WARMUP=8s ./run-first-poll-rating.sh
#
# Requirements on the worker: APP_RATING_LOAD_TEST_TIMING=true (checked in the preflight).
# Follow TEST_RUN_RULES.md first: clear ClickHouse, the pipeline error table and Kafka before each run.
#
# The worker is frozen for about DURATION plus 10 s. Keep that well below the consumer session timeout
# (45 s by default), or the group rebalances and the first poll is delayed. DURATION above
# FREEZE_BUDGET_SECONDS minus 10 is refused unless FORCE=1. The worker is always resumed when the script
# ends, even on an error or Ctrl-C.
#
# Optional: WORKER_NAMESPACE (mpilotv2), WORKER_PODS or WORKER_POD, WORKER_POD_SELECTOR
#           (app.kubernetes.io/name=mpilot-worker), WORKER_CONTAINER (mpilot-worker), DEBUG_IMAGE
#           (busybox:1.36), TENANT_ID, RPS (20000), DURATION (20s), WARMUP (8s), WARMUP_RPS (RPS),
#           LAG_INTERVAL (100ms), RATING_TIMEOUT, DRAIN_TIMEOUT, JOURNALS (rated_event), SKIP_DRAIN=1,
#           LOADGEN_NAMESPACE (loadgen), LOADGEN_POD, LOADGEN_CONTAINER (loadgen),
#           LOADGEN_REMOTE_DIR (/root/usage-events-rating), SYNC=0 to skip copying files to the pod,
#           TARGETS_FILE (targets.dev.txt), DIMENSIONS_FILE (targets.dev.dimensions.json), LOG_FILE.

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

CHECK_ONLY=0
case "${1:-}" in
  --check) CHECK_ONLY=1 ;;
  --help|-h) sed -n '2,/^set -euo/p' "${BASH_SOURCE[0]}" | sed '$d' | sed 's/^# \{0,1\}//'; exit 0 ;;
  "") ;;
  *) echo "unknown argument: $1 (use --check or --help)" >&2; exit 2 ;;
esac

WORKER_NAMESPACE="${WORKER_NAMESPACE:-mpilotv2}"
WORKER_CONTAINER="${WORKER_CONTAINER:-mpilot-worker}"
WORKER_POD_SELECTOR="${WORKER_POD_SELECTOR:-app.kubernetes.io/name=mpilot-worker}"
DEBUG_IMAGE="${DEBUG_IMAGE:-busybox:1.36}"
TENANT_ID="${TENANT_ID:-7dc47c63-0083-4974-9415-77c018fb3df1}"
RPS="${RPS:-20000}"
DURATION="${DURATION:-20s}"
WARMUP="${WARMUP:-8s}"
WARMUP_RPS="${WARMUP_RPS:-$RPS}"
LAG_INTERVAL="${LAG_INTERVAL:-100ms}"
RATING_TIMEOUT="${RATING_TIMEOUT:-10m}"
DRAIN_TIMEOUT="${DRAIN_TIMEOUT:-10m}"
JOURNALS="${JOURNALS:-rated_event}"
SKIP_DRAIN="${SKIP_DRAIN:-0}"
FREEZE_BUDGET_SECONDS="${FREEZE_BUDGET_SECONDS:-40}"
FREEZE_OVERHEAD_SECONDS=10
FORCE="${FORCE:-0}"
LOADGEN_NAMESPACE="${LOADGEN_NAMESPACE:-loadgen}"
LOADGEN_CONTAINER="${LOADGEN_CONTAINER:-loadgen}"
LOADGEN_REMOTE_DIR="${LOADGEN_REMOTE_DIR:-/root/usage-events-rating}"
LOADGEN_LOCAL="${LOADGEN_LOCAL:-0}"
SYNC="${SYNC:-1}"
TARGETS_FILE="${TARGETS_FILE:-targets.dev.txt}"
DIMENSIONS_FILE="${DIMENSIONS_FILE:-targets.dev.dimensions.json}"
LOG_FILE="${LOG_FILE:-/tmp/usage-events-first-poll-worker.log}"

FROZEN=0
WORK_DIR="$(mktemp -d)"
WORKER_POD_LIST=()
WORKER_PID_LIST=()

utc_now() {
  python3 -c 'import datetime; print(datetime.datetime.now(datetime.timezone.utc).isoformat(timespec="milliseconds").replace("+00:00","Z"))'
}

duration_seconds() {
  case "$1" in
    *ms) echo 0 ;;
    *s) echo "${1%s}" ;;
    *m) echo $(( ${1%m} * 60 )) ;;
    *) echo "unsupported duration '$1' (use 20s or 1m)" >&2; return 1 ;;
  esac
}

# ---- loadgen side: produce and wait, where Kafka and Redis are reachable -------------------------------

if [[ "$LOADGEN_LOCAL" == "1" ]]; then
  RATING_WAIT_BIN="${WORK_DIR}/rating-wait"
else
  RATING_WAIT_BIN="/tmp/rating-wait"
fi

# on_loadgen "<shell command>": runs the command in the usage-events-rating directory with the loadgen
# environment, in the loadgen pod or locally.
on_loadgen() {
  local command="$1"
  local env_exports="export TENANT_ID='${TENANT_ID}' LOADGEN_DIMENSIONS_FILE='${DIMENSIONS_FILE}'"
  if [[ "$LOADGEN_LOCAL" == "1" ]]; then
    (cd "$SCRIPT_DIR" && bash -c "${env_exports} && ${command}")
  else
    kubectl -n "$LOADGEN_NAMESPACE" exec "$LOADGEN_POD" -c "$LOADGEN_CONTAINER" -- sh -c \
      "cd '${LOADGEN_REMOTE_DIR}' && set -a && . ./env.dev.sh && set +a && ${env_exports} && ${command}" </dev/null
  fi
}

find_loadgen_pod() {
  if [[ "$LOADGEN_LOCAL" == "1" ]]; then
    return 0
  fi
  if [[ -z "${LOADGEN_POD:-}" ]]; then
    LOADGEN_POD="$(kubectl -n "$LOADGEN_NAMESPACE" get pods -l app=loadgen --field-selector=status.phase=Running \
      -o jsonpath='{.items[0].metadata.name}' 2>/dev/null || true)"
  fi
  if [[ -z "$LOADGEN_POD" ]]; then
    echo "no loadgen pod found in namespace ${LOADGEN_NAMESPACE} (set LOADGEN_POD, or LOADGEN_LOCAL=1)" >&2
    exit 1
  fi
}

sync_loadgen_files() {
  local file
  for file in loadgen/main.go rating-wait/main.go run-loadgen.sh "$TARGETS_FILE" "$DIMENSIONS_FILE"; do
    kubectl -n "$LOADGEN_NAMESPACE" cp "${SCRIPT_DIR}/${file}" \
      "${LOADGEN_POD}:${LOADGEN_REMOTE_DIR}/${file}" -c "$LOADGEN_CONTAINER"
  done
}

# Everything that must be ready before the freeze is built or compiled here, so the freeze is not spent on it.
prepare_loadgen() {
  on_loadgen "chmod +x run-loadgen.sh && cd rating-wait && GOWORK=off go build -o '${RATING_WAIT_BIN}' ."
}

wait_for_rating() {
  local drain_args="-journals ${JOURNALS} -drain-timeout ${DRAIN_TIMEOUT}"
  if [[ "$SKIP_DRAIN" == "1" ]]; then
    drain_args="-skip-drain"
  fi
  on_loadgen "'${RATING_WAIT_BIN}' -timeout ${RATING_TIMEOUT} -lag-interval ${LAG_INTERVAL} ${drain_args}"
}

produce() {
  local rps="$1" duration="$2"
  on_loadgen "./run-loadgen.sh --rps ${rps} --duration ${duration} --targets-file '${TARGETS_FILE}' --c 256 --skip-rating-wait"
}

# ---- worker side: freeze and resume the JVM -----------------------------------------------------------------

resolve_worker_pods() {
  local pod
  if [[ -n "${WORKER_PODS:-}" ]]; then
    for pod in $WORKER_PODS; do WORKER_POD_LIST+=("$pod"); done
  elif [[ -n "${WORKER_POD:-}" ]]; then
    WORKER_POD_LIST+=("$WORKER_POD")
  else
    while IFS= read -r pod; do
      [[ -n "$pod" ]] && WORKER_POD_LIST+=("$pod")
    done < <(kubectl -n "$WORKER_NAMESPACE" get pods -l "$WORKER_POD_SELECTOR" --field-selector=status.phase=Running \
      -o jsonpath='{range .items[*]}{.metadata.name}{"\n"}{end}')
  fi
  if [[ ${#WORKER_POD_LIST[@]} -eq 0 ]]; then
    echo "no running worker pods found (set WORKER_PODS or WORKER_POD)" >&2
    exit 1
  fi
}

# debug_run <pod> <sh script>: runs the script in an ephemeral busybox container that shares the worker's
# process namespace and waits for it to finish. The exit code is left in DEBUG_EXIT and the output in
# DEBUG_OUTPUT, so call it directly, not inside $( ), or the variables are lost.
# Distroless worker images have no shell or kill, so signals have to be sent this way.
debug_run() {
  local pod="$1" script="$2"
  local name="fp-$(date +%s)-${RANDOM}"
  local attempt
  DEBUG_EXIT=""
  DEBUG_OUTPUT=""
  kubectl -n "$WORKER_NAMESPACE" debug "$pod" -c "$name" --image="$DEBUG_IMAGE" \
    --target="$WORKER_CONTAINER" --quiet -- sh -c "$script" >/dev/null
  for ((attempt = 0; attempt < 240; attempt++)); do
    DEBUG_EXIT="$(kubectl -n "$WORKER_NAMESPACE" get pod "$pod" \
      -o "jsonpath={.status.ephemeralContainerStatuses[?(@.name==\"${name}\")].state.terminated.exitCode}")"
    [[ -n "$DEBUG_EXIT" ]] && break
    sleep 0.25
  done
  if [[ -z "$DEBUG_EXIT" ]]; then
    echo "ephemeral container ${name} on ${pod} did not finish in 60s" >&2
    DEBUG_EXIT=1
  fi
  DEBUG_OUTPUT="$(kubectl -n "$WORKER_NAMESPACE" logs "$pod" -c "$name" 2>/dev/null | tr -d '\r' || true)"
}

# The pod shares one process namespace, so pid 1 is the pause container and the JVM has another pid.
# Sets JVM_PID, or leaves it empty when there is no java process.
find_jvm_pid() {
  local pod="$1"
  debug_run "$pod" 'for d in /proc/[0-9]*; do if tr "\0" " " < $d/cmdline 2>/dev/null | grep -q "^java "; then echo "${d#/proc/}"; fi; done'
  JVM_PID="$(echo "$DEBUG_OUTPUT" | head -1)"
}

# A stop reaches every thread a moment after kill returns, so the first read of the state can still say
# running. For STOP the script polls up to 5 s for 'T (stopped)' and prints how many threads are in each state.
STOP_SCRIPT='kill -STOP __PID__ && i=0 && while [ $i -lt 25 ]; do s=$(grep ^State: /proc/__PID__/status); case "$s" in *"(stopped)"*) break;; esac; i=$((i+1)); sleep 0.2; done; echo "$s"; echo "threads: $(grep -h ^State: /proc/__PID__/task/*/status | sort | uniq -c | tr -s " " | tr "\n" ";")"'
CONT_SCRIPT='kill -CONT __PID__ && sleep 0.2 && grep ^State: /proc/__PID__/status'

signal_all() {
  local signal="$1" index pod pid script
  for index in "${!WORKER_POD_LIST[@]}"; do
    pod="${WORKER_POD_LIST[$index]}"
    pid="${WORKER_PID_LIST[$index]}"
    if [[ "$signal" == "STOP" ]]; then script="${STOP_SCRIPT//__PID__/$pid}"; else script="${CONT_SCRIPT//__PID__/$pid}"; fi
    debug_run "$pod" "$script"
    echo "  ${pod}: kill -${signal} ${pid}: ${DEBUG_OUTPUT}"
    if [[ "$DEBUG_EXIT" != "0" ]]; then
      echo "signal ${signal} failed on ${pod}" >&2
      return 1
    fi
    if [[ "$signal" == "STOP" && "$DEBUG_OUTPUT" != *"(stopped)"* ]]; then
      echo "the JVM on ${pod} is not stopped (expected 'State: T (stopped)')" >&2
      return 1
    fi
  done
}

cleanup() {
  local status=$?
  trap - EXIT INT TERM
  if [[ "$FROZEN" == "1" ]]; then
    echo "resuming the frozen worker before exiting" >&2
    signal_all CONT || echo "COULD NOT RESUME THE WORKER. Send SIGCONT to the JVM by hand: kubectl debug ... kill -CONT <pid>" >&2
  fi
  rm -rf "$WORK_DIR"
  exit "$status"
}
trap cleanup EXIT INT TERM

# ---- preflight -----------------------------------------------------------------------------------------------

echo "== preflight"
find_loadgen_pod
resolve_worker_pods
echo "workers (${#WORKER_POD_LIST[@]}): ${WORKER_POD_LIST[*]}"
if [[ "$LOADGEN_LOCAL" == "1" ]]; then echo "loadgen: local"; else echo "loadgen pod: ${LOADGEN_NAMESPACE}/${LOADGEN_POD}"; fi

duration_value="$(duration_seconds "$DURATION")"
if (( duration_value + FREEZE_OVERHEAD_SECONDS > FREEZE_BUDGET_SECONDS )) && [[ "$FORCE" != "1" ]]; then
  echo "DURATION ${DURATION} plus ${FREEZE_OVERHEAD_SECONDS}s overhead exceeds FREEZE_BUDGET_SECONDS=${FREEZE_BUDGET_SECONDS}." >&2
  echo "A longer freeze can expire the Kafka session. Lower DURATION or set FORCE=1." >&2
  exit 2
fi

if [[ "$(kubectl -n "$WORKER_NAMESPACE" auth can-i patch pods/ephemeralcontainers 2>/dev/null || true)" != "yes" ]]; then
  echo "kubectl may not add ephemeral containers to pods in ${WORKER_NAMESPACE}; the worker cannot be frozen" >&2
  exit 1
fi

for pod in "${WORKER_POD_LIST[@]}"; do
  timing_flag="$(kubectl -n "$WORKER_NAMESPACE" get pod "$pod" \
    -o "jsonpath={.spec.containers[?(@.name==\"${WORKER_CONTAINER}\")].env[?(@.name==\"APP_RATING_LOAD_TEST_TIMING\")].value}")"
  if [[ "$timing_flag" != "true" ]]; then
    echo "${pod}: APP_RATING_LOAD_TEST_TIMING is '${timing_flag}', not 'true'; there would be no RATING_TIMING lines" >&2
    exit 1
  fi
  find_jvm_pid "$pod"
  if [[ -z "$JVM_PID" ]]; then
    echo "${pod}: could not find the JVM process" >&2
    exit 1
  fi
  WORKER_PID_LIST+=("$JVM_PID")
  echo "${pod}: APP_RATING_LOAD_TEST_TIMING=true, JVM pid ${JVM_PID}"
done

if [[ "$LOADGEN_LOCAL" != "1" && "$SYNC" == "1" ]]; then
  echo "copying the load files to ${LOADGEN_POD}:${LOADGEN_REMOTE_DIR}"
  sync_loadgen_files
fi
prepare_loadgen

echo "checking the start is clean: rating group must have lag 0"
on_loadgen "'${RATING_WAIT_BIN}' -timeout 30s -lag-interval 500ms -skip-drain"

if [[ "$CHECK_ONLY" == "1" ]]; then
  echo "preflight passed; nothing was frozen or produced"
  exit 0
fi

# ---- warm-up -------------------------------------------------------------------------------------------------

echo "== warm-up: ${WARMUP_RPS} rps for ${WARMUP}, the worker keeps running"
produce "$WARMUP_RPS" "$WARMUP" >/dev/null
echo "waiting for the warm-up to be rated and saved"
wait_for_rating
WARMUP_DONE_AT="$(utc_now)"
echo "warm-up done at ${WARMUP_DONE_AT}"

# ---- freeze, load, resume ------------------------------------------------------------------------------------

echo "== freezing ${#WORKER_POD_LIST[@]} worker(s)"
FROZEN=1
signal_all STOP
FREEZE_AT="$(utc_now)"

echo "== loading ${RPS} rps for ${DURATION} while the worker is frozen"
PRODUCE_OUTPUT="${WORK_DIR}/produce.out"
produce "$RPS" "$DURATION" | tee "$PRODUCE_OUTPUT" | sed -n 's/^usage-events-loadgen topic=.*/&/p'
PRODUCED_EVENTS="$(sed -n 's/^ *"ok": *\([0-9][0-9]*\),*$/\1/p' "$PRODUCE_OUTPUT" | tail -1)"
FAILED_EVENTS="$(sed -n 's/^ *"fail": *\([0-9][0-9]*\),*$/\1/p' "$PRODUCE_OUTPUT" | tail -1)"
echo "produced ${PRODUCED_EVENTS:-unknown} events, failed ${FAILED_EVENTS:-unknown}"

RESUME_AT="$(utc_now)"
echo "== resuming at ${RESUME_AT} (frozen since ${FREEZE_AT})"
signal_all CONT
FROZEN=0

echo "== waiting for rating lag 0$([[ "$SKIP_DRAIN" == "1" ]] || echo ', then for the journal to drain')"
WAIT_OUTPUT="${WORK_DIR}/wait.out"
wait_for_rating | tee "$WAIT_OUTPUT"
RATING_LAG_ZERO_AT="$(sed -n 's/^RATING_LAG_ZERO_AT=//p' "$WAIT_OUTPUT" | tail -1)"
JOURNAL_DRAINED_AT="$(sed -n 's/^JOURNAL_DRAINED_AT=//p' "$WAIT_OUTPUT" | tail -1)"

# ---- summary -------------------------------------------------------------------------------------------------

echo "== reading the worker log since ${WARMUP_DONE_AT}"
: > "$LOG_FILE"
for pod in "${WORKER_POD_LIST[@]}"; do
  echo "===== logs ${pod} =====" >> "$LOG_FILE"
  kubectl -n "$WORKER_NAMESPACE" logs "$pod" -c "$WORKER_CONTAINER" --since-time="$WARMUP_DONE_AT" >> "$LOG_FILE" || true
done
echo "RESUME_AT=${RESUME_AT} RATING_LAG_ZERO_AT=${RATING_LAG_ZERO_AT} JOURNAL_DRAINED_AT=${JOURNAL_DRAINED_AT}"
python3 "${SCRIPT_DIR}/first-poll-rating-summary.py" "$LOG_FILE" "$RESUME_AT" \
  "$RATING_LAG_ZERO_AT" "$JOURNAL_DRAINED_AT" "$PRODUCED_EVENTS"
