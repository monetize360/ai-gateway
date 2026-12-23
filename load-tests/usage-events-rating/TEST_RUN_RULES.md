# Test run rules: usage-events rating load test

Follow these steps before **every** run so earlier runs do not leak into the next one. Leftover rows, error records
and Kafka backlog change throughput and make runs impossible to compare.

Target environment: dev EKS `mtz360-dev`, namespace `mpilotv2`, tenant `7dc47c63-0083-4974-9415-77c018fb3df1`.

| Item | Value |
|---|---|
| Usage topic | `inference-usage_7dc47c63-0083-4974-9415-77c018fb3df1` (100 partitions) |
| Rating consumer group | `mpilot-usage-rating-7dc47c63-0083-4974-9415-77c018fb3df1` |
| ClickHouse database | `mpilot_7dc47c6300834974941577c018fb3df1` (pod `clickhouse-0`) |
| Tenant Postgres database | `playground` (host and credentials: `tenants` table in the global `mpilotv2` DB, or the app ConfigMap) |

Never print passwords. Pass the Postgres password over stdin, not on the command line.

## 0. Pre-checks (read-only)

1. Worker is healthy and consuming: `kubectl -n mpilotv2 get pods | grep mpilot-worker` shows `1/1 Running`, and the
   rating group has no unexpected lag.
2. The dimension file matches the targets. Every service in `targets.dev.txt` must have an entry in
   `targets.dev.dimensions.json`, and each key must equal the service's dimension name exactly. A missing or
   misnamed dimension makes rating fail or price at 0.
3. Redis has room. `maxmemory` is 2 GB; the 20k rps / 20 s run peaked at about 34 MB.

## 1. Clear data before each run

Do the steps in this order. Stop the load first, and make sure no earlier run is still draining.

### 1.1 ClickHouse: `rated_event` and `usage_event`

```bash
kubectl -n mpilotv2 exec clickhouse-0 -- clickhouse-client -q \
  "TRUNCATE TABLE mpilot_7dc47c6300834974941577c018fb3df1.rated_event"
kubectl -n mpilotv2 exec clickhouse-0 -- clickhouse-client -q \
  "TRUNCATE TABLE mpilot_7dc47c6300834974941577c018fb3df1.usage_event"
```

`rated_transaction` is a third table in the same database and holds hundreds of millions of rows (790,877,259 on
2026-12-17, against 398,178,117 in `usage_event`). It is not cleared by default. Decide explicitly whether to clear it
before a run, and note the decision in the tracker.

Verify both counts are 0:

```bash
kubectl -n mpilotv2 exec clickhouse-0 -- clickhouse-client -q \
  "SELECT (SELECT count() FROM mpilot_7dc47c6300834974941577c018fb3df1.rated_event), (SELECT count() FROM mpilot_7dc47c6300834974941577c018fb3df1.usage_event)"
```

### 1.2 Postgres: `billing_pipeline_error__m` and `walletlineitem__m`

Run in the tenant database `playground`. Rating failures are written to `billing_pipeline_error__m`, and each failure is
an extra insert on the hot path, so a pile of old errors skews throughput. Prepaid runs also append millions of rows to
`walletlineitem__m`, which bloats the table and slows Postgres inserts on subsequent runs if not cleared.

```sql
DELETE FROM billing_pipeline_error__m;   -- or TRUNCATE billing_pipeline_error__m;
TRUNCATE TABLE walletlineitem__m CASCADE;
SELECT count(*) FROM billing_pipeline_error__m;   -- must be 0
SELECT count(*) FROM walletlineitem__m;           -- must be 0
```

The loadgen pod has `psql`: `kubectl -n loadgen exec -i <loadgen-pod> -c loadgen -- env PGPASSWORD="$PW" psql -h <rds-host> -U postgres -d playground -tA -c "..."`.
Read the password into `PW` from the `mpilotv2-application-properties-dev` ConfigMap key `DB_PASSWORD` and never print it.
The host is the host in the ConfigMap key `DB_URL`.

### 1.3 Kafka: drop the backlog but keep the topics

Do not delete the topics. The worker provisions them at startup, and deleting them also drops the committed offsets.
Truncate the records instead.

1. Wait until the rating group lag is 0 on all partitions:
   `kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group mpilot-usage-rating-7dc47c63-0083-4974-9415-77c018fb3df1`
2. Read the end offset of every partition (`kafka-get-offsets.sh --time -1`).
3. Write them to a JSON file in the shape `{"partitions":[{"topic":"<topic>","partition":0,"offset":<end>}],"version":1}`
   and run `kafka-delete-records.sh --bootstrap-server localhost:9092 --offset-json-file <file>`.
4. Do this for the tenant's topics that hold test data:

| Topic | Why |
|---|---|
| `inference-usage_<tenant>` | the load itself |
| `inference-usage_<tenant>.DLT` | dead-lettered usage events |
| `inference-usage-postpaid_<tenant>` | postpaid usage |
| `mpilot.ratedtransaction.persist_<tenant>` and `mpilot.ratedtransaction.clickhouse_<tenant>` | rated transactions on their way to the stores. After a run these hold the most data (about 800k per 20k rps x 20 s run) |
| `m360.balance.update_<tenant>` and `mpilot.balance.update_<tenant>` | balance updates published by rating |
| `billing-alert_<tenant>` and `billing-alert_<tenant>.DLT` | alerts raised by rating |

   Check every topic whose name contains the tenant id: `kafka-topics.sh --list | grep <tenant>`. Only truncate topics
   whose consumer groups are at lag 0.

5. Re-check: for each topic `end offset - start offset` must be 0, and the rating group lag must still be 0.
   The group `mpilot-usage-ingest-<tenant>` has no active members and keeps reporting its old lag after truncation.
   It is a stale group, not part of the live pipeline, so ignore it.

### 1.4 Redis: nothing to clear unless you changed the setup

- Dedup is off in dev (`APP_RATING_DEDUP_ENABLED=false`), so there are no `d:` dedup keys.
- The loadgen numbers transactions `loadgen-txn-1`, `loadgen-txn-2`, and so on, from 1 on every run. If dedup is ever
  switched on, those IDs repeat across runs, so clear the dedup keys first or make the IDs unique per run.
- Charge journals (`wlid`, `revd`) should be empty before a run. Confirm the previous run fully drained.
- Wallet and budget hashes are real balances. Never flush Redis.

## 2. Run

```bash
cd /root/usage-events-rating            # in the loadgen pod
set -a; . ./env.dev.sh; set +a
export LOADGEN_DIMENSIONS_FILE=/root/usage-events-rating/targets.dev.dimensions.json
./run-loadgen.sh --rps 20000 --duration 20s --targets-file targets.dev.txt --rating-timeout 10m
```

Use `run-rating-test.sh` instead when you also need drain-phase timing. That needs
`APP_RATING_LOAD_TEST_TIMING=true` on the worker.

### 2.1 First-poll run (warm worker, full backlog)

Use this for a clean rating throughput number. The worker is warmed up, frozen while the events are loaded, then
resumed, so the whole backlog is waiting at the first poll and the load does not compete with rating.

```bash
cd ai-gateway/ai-gateway-load-tests/load-tests/usage-events-rating
./run-first-poll-rating.sh --check     # preflight only, freezes nothing
./run-first-poll-rating.sh             # warm-up, freeze, load, resume, wait, summary
RPS=20000 DURATION=20s WARMUP=8s ./run-first-poll-rating.sh
```

Run it from your machine, not from the loadgen pod. Your `kubectl` needs permission to add ephemeral containers to the
worker pod; the script runs the produce and wait steps in the loadgen pod with `kubectl exec`.

What it does, in order: preflight, warm-up (wait for rating lag 0 and journal drained), freeze the worker JVM, produce
`DURATION` at `RPS`, resume, wait for rating lag 0 and the journal, then read `RATING_TIMING` from the worker log.

- The clock starts at the first poll after the resume (earliest `RATING_TIMING` batch start), not at the resume.
- RATING THROUGHPUT ends at the last poll end, which is when the rating group reaches lag 0. The observed lag 0 time
  is printed next to it as a cross-check. TOTAL THROUGHPUT ends when the journal is drained.
- Warm-up batches are excluded, and the rated event count is checked against the produced count.

Rules for this mode:

- Clear data first (section 1). The warm-up adds events too, so there will be about `WARMUP_RPS x WARMUP` more rows than
  the timed run alone; record that in the tracker.
- The worker needs `APP_RATING_LOAD_TEST_TIMING=true`. The preflight refuses to run without it.
- The freeze lasts about `DURATION` plus 10 s. Keep it under the Kafka session timeout (45 s by default).
  A `DURATION` above `FREEZE_BUDGET_SECONDS` (40) minus 10 is refused unless `FORCE=1`.
- The worker is resumed on any error or Ctrl-C. If the script itself is killed hard (`kill -9`), resume it by hand:
  find the JVM pid (the pod shares one process namespace, so pid 1 is the pause container, not the JVM) and send
  `kill -CONT <pid>` from an ephemeral container.
- Each run adds three ephemeral busybox containers to the worker pod. They stay in the pod spec until the pod restarts.
- While frozen, the worker's other jobs and its HTTP endpoints also stop. Do not run this on a shared worker that
  someone else is using.
- The worker log is rotated quickly. The script reads it right after the run; if you read it later the lines may be gone.
- Run the script in the foreground with `< /dev/null` and a long timeout (the whole run takes about 70 s). Launched in the
  background from an agent shell it exits right after the file copy without producing anything.
- `sample-resources.sh` must be started as its own long-lived background process. A process backgrounded with `&`
  inside a command that then returns is killed with that shell, and the run has no CPU or memory data. macOS has no `setsid`.

## 3. After each run

1. Record the run in `TEST_TRACKER.md` (use its template). Do it before the next clear, or the evidence is gone.2. Check `billing_pipeline_error__m` and ClickHouse row counts against the produced count.
3. Confirm no failed events: pipeline error count must be 0 unless the test is about failures.
4. Give the result to the user in the 5-point summary below.

### 3.1 Summary format (5 points)

Every run is reported in these five points, in this order.

1. **Test procedure**: what was cleared (and the counts before), worker pod and image, the exact command, warm-up,
   freeze and resume times, events produced and failed, and how the clock is defined. For first-poll runs the clock
   runs from the first poll start to rating lag 0 (RATING) or to journal drained (TOTAL).
2. **Metrics**: RATING and TOTAL throughput (events/s and elapsed seconds), first poll and last poll times, drain tail,
   batches and threads, thread busy split (rating loop, Redis debit wait, journal enqueue and balance publish), and the
   stored counts (`usage_event`, `rated_event`, pipeline errors) against the produced count. Compare with the previous run.
3. **CPU and memory before, during and after**: worker JVM CPU (cores), heap and GC for each phase (idle, warm-up,
   frozen, rating window, drain tail, after), plus `kubectl top` for the worker, Redis pods, Kafka, ClickHouse and the
   loadgen. Start `sample-resources.sh` before the run and let it collect about 40 s of idle baseline. It must be
   detached from the shell that launches it, or it dies when that command returns (see section 2.1).
4. **Failures and important notes**: failed produces, pipeline errors, errors in the worker log, anything that
   aborted or had to be redone, and anything that limits how far the number can be trusted (for example no wallets,
   or an image that could not be confirmed).
5. **Other information**: observations, likely bottleneck, differences from earlier runs, and suggested next steps.

Also add the run to `TEST_TRACKER.md` with the same content.

## 4. Things that invalidate a run

- Rows left in `rated_event`, `usage_event` or `billing_pipeline_error__m` from an earlier run.
- A consumer group with lag at the start of the run.
- Targets whose dimension names do not match the service. These show up as `RatingFailed` rows or as zero amounts.
- Accounts without a wallet. Rating works, but nothing is debited, so the wallet and budget write path is not tested.
- Changing the worker image, replicas or config between runs without noting it in the tracker.
