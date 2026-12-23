#!/usr/bin/env bash
# Samples CPU and memory of the rating pipeline while a test runs. Start it before the run, stop it with
# SIGTERM (kill the pid it prints) after the run.
#
#   ./sample-resources.sh /tmp/run5-resources &
#
# Writes two files into the output directory:
#   jvm.csv   every JVM_INTERVAL seconds (default 2): the worker JVM's CPU time, CPU use, heap, non-heap, live threads
#             and GC pause totals, read from the worker's Prometheus endpoint through a port-forward. A frozen JVM
#             does not answer, so those rows have ok=0; that is the freeze showing up in the data.
#   top.log   every TOP_INTERVAL seconds (default 10): `kubectl top pod` of the namespaces below. The metrics server
#             refreshes only about every 15 s, so use it for the broad picture, not for exact peaks.
#
# Optional: WORKER_NAMESPACE (mpilotv2), WORKER_POD_SELECTOR (app.kubernetes.io/name=mpilot-worker), LOADGEN_NAMESPACE (loadgen),
#           METRICS_PORT (11002), LOCAL_PORT (21002), JVM_INTERVAL, TOP_INTERVAL.

set -uo pipefail

OUT_DIR="${1:?usage: sample-resources.sh <output-dir>}"
WORKER_NAMESPACE="${WORKER_NAMESPACE:-mpilotv2}"
WORKER_POD_SELECTOR="${WORKER_POD_SELECTOR:-app.kubernetes.io/name=mpilot-worker}"
LOADGEN_NAMESPACE="${LOADGEN_NAMESPACE:-loadgen}"
METRICS_PORT="${METRICS_PORT:-11002}"
LOCAL_PORT="${LOCAL_PORT:-21002}"
JVM_INTERVAL="${JVM_INTERVAL:-2}"
TOP_INTERVAL="${TOP_INTERVAL:-10}"

mkdir -p "$OUT_DIR"
WORKER_POD="$(kubectl -n "$WORKER_NAMESPACE" get pods -l "$WORKER_POD_SELECTOR" --field-selector=status.phase=Running \
  -o jsonpath='{.items[0].metadata.name}')"
[[ -n "$WORKER_POD" ]] || { echo "no running worker pod" >&2; exit 1; }

utc_now() { python3 -c 'import datetime; print(datetime.datetime.now(datetime.timezone.utc).isoformat(timespec="milliseconds").replace("+00:00","Z"))'; }

kubectl -n "$WORKER_NAMESPACE" port-forward "pod/${WORKER_POD}" "${LOCAL_PORT}:${METRICS_PORT}" >"${OUT_DIR}/port-forward.log" 2>&1 &
PORT_FORWARD_PID=$!
TOP_PID=""
cleanup() {
  kill "$PORT_FORWARD_PID" 2>/dev/null
  [[ -n "$TOP_PID" ]] && kill "$TOP_PID" 2>/dev/null
  exit 0
}
trap cleanup INT TERM EXIT

echo "worker ${WORKER_POD}; output ${OUT_DIR}; sampler pid $$"
echo "timestamp,ok,process_cpu_seconds,process_cpu_usage,heap_used_mb,nonheap_used_mb,live_threads,gc_pause_count,gc_pause_seconds" \
  > "${OUT_DIR}/jvm.csv"

(
  while true; do
    {
      echo "== $(utc_now)"
      kubectl -n "$WORKER_NAMESPACE" top pod 2>&1 | grep -E "NAME|clickhouse|kafka-dual|mpilot-worker|redis-[0-9]"
      kubectl -n "$LOADGEN_NAMESPACE" top pod 2>&1 | tail -n +2
    } >> "${OUT_DIR}/top.log"
    sleep "$TOP_INTERVAL"
  done
) &
TOP_PID=$!

sleep 2
while true; do
  now="$(utc_now)"
  body="$(curl -s -m 2 "http://localhost:${LOCAL_PORT}/management/prometheus" 2>/dev/null || true)"
  if [[ -z "$body" ]]; then
    echo "${now},0,,,,,,," >> "${OUT_DIR}/jvm.csv"
  else
    echo "$body" | awk -v now="$now" '
      /^process_cpu_time_ns_total/ { cpu = $NF / 1e9 }
      /^process_cpu_usage/ { usage = $NF }
      /^jvm_memory_used_bytes\{area="heap"/ { heap += $NF }
      /^jvm_memory_used_bytes\{area="nonheap"/ { nonheap += $NF }
      /^jvm_threads_live_threads/ { threads = $NF }
      /^jvm_gc_pause_seconds_count/ { gcc += $NF }
      /^jvm_gc_pause_seconds_sum/ { gcs += $NF }
      END { printf "%s,1,%.3f,%.4f,%.1f,%.1f,%d,%d,%.3f\n", now, cpu, usage, heap / 1048576, nonheap / 1048576, threads, gcc, gcs }' \
      >> "${OUT_DIR}/jvm.csv"
  fi
  sleep "$JVM_INTERVAL"
done
