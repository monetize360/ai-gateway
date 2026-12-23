# Test tracker: usage-events rating load tests

One entry per run, newest last. Before each run, follow `TEST_RUN_RULES.md`.

Tenant `7dc47c63-0083-4974-9415-77c018fb3df1`, dev EKS `mtz360-dev`, namespace `mpilotv2`.
Worker: Deployment `mpilot-worker`. Redis: runs 1 to 6: 3 pods (primary `redis-1`), no sharding. From run 7: Redis Cluster,
4 primaries + 4 replicas (`redis-0` to `redis-7`), 32 counter buckets per tenant, `maxmemory 2gb`, `allkeys-lfu`.
From run 7 the loadgen keys each Kafka record by `billingAccountRef` (the worker requires it), not by transaction id.

## Summary

| # | Date (UTC) | Purpose | Produced | Failed produce | Rated OK | Pipeline errors | Result |
|---|---|---|---|---|---|---|---|
| 1 | 2026-12-17 | 20 s at 20k rps, old payload | 401,096 | 0 | 57,300 events (amount 0) | 343,796 `RatingFailed` | Invalid: 6 of 7 targets failed |
| 2 | 2026-12-17 | Smoke, per-service dimensions | 12 | 0 | 12 | 0 | Pass |
| 3 | 2026-12-17 | 20 s at 20k rps, per-service dimensions | 401,366 | 0 | 401,366 | 0 | Pass, no wallets |
| 4 | 2026-12-17 | Same as run 3, after a full clear | 401,077 | 0 | 401,077 | 0 | Pass, first clean baseline, no wallets |
| 5 | 2026-12-17 | First-poll mode, 30 s at 20k rps, warm worker | 602,467 | 0 | 602,467 | 0 | Pass, RATING 15,878 events/s, TOTAL 14,187 events/s, no wallets |
| 6a | 2026-12-18 | First-poll mode, 20 s at 20k rps, redeployed worker | 402,028 | 0 | 402,028 | 0 | Pass, RATING 24,142 events/s, TOTAL 17,145 events/s, no wallets, no resource samples |
| 6b | 2026-12-18 | Repeat of 6a after a full clear, with resource samples | 402,806 | 0 | 402,806 | 0 | Pass, RATING 23,965 events/s, TOTAL 16,947 events/s, no wallets |
| 7a | 2026-12-18 | First-poll mode, 20 s at 20k rps, Redis Cluster (4 shards), 32 buckets | 401,333 | 0 | 401,333 | 0 | Pass, RATING 36,223 events/s, TOTAL 35,413 events/s, no wallets, no resource samples. Not comparable with 1 to 6 |
| 7b | 2026-12-18 | Repeat of 7a after a full clear, with resource samples | 401,724 | 0 | 401,724 | 0 | Pass, RATING 36,545 events/s, TOTAL 35,590 events/s, no wallets. Not comparable with 1 to 6 |
| 8a | 2026-12-18 | 100k rps for 20 s, 86 accounts (one per partition), Redis CPU limit 500m, 10 threads | 2,007,191 | 0 | 2,007,191 | 0 | Pass, RATING 38,854 events/s, TOTAL 26,991 events/s. Redis primaries throttled at their 500m limit |
| 8b | 2026-12-18 | Same as 8a with the Redis CPU limit raised to 2 cores (in-place resize) | 2,009,226 | 0 | 2,009,226 | 0 | Pass, RATING 73,899 events/s, TOTAL 45,301 events/s |
| 8c | 2026-12-18 | Same as 8b plus `KAFKA_CONCURRENCY=20` on the worker deployment | 2,007,252 | 0 | 2,007,252 | 0 | Pass, RATING 86,151 events/s, TOTAL 44,608 events/s. 100k not reached; Redis primaries at 0.7 to 0.94 cores |
| 9 | 2026-12-18 | Prepaid, 100k rps for 20 s, 86 wallets, Redis 2 GB | aborted | 0 | not finished | dead-lettered | Failed: `redis-2` OOMKilled, cluster `fail`. No throughput number |
| 10 | 2026-12-18 | Prepaid retry after Redis `maxmemory` 4 GB, 2 cores, 20 consumers | 2,008,447 | 0 | 2,008,447 | 0 | Pass on rating: 38,745 events/s, every row wallet-debited, 86 wallets. Journal-drain time not captured |
| 11 | 2026-12-19 | Prepaid, 100k rps x 20s, 6-shard Redis Cluster, 32 buckets | 2,006,896 | 0 | 2,006,896 | 0 | Pass, RATING 52,090 events/s, TOTAL 6,632 events/s (264s drain tail) |
| 12 | 2026-12-19 | Postpaid, 100k rps x 20s, 6-shard Redis Cluster, 32 buckets | 2,006,946 | 0 | 2,006,946 | 0 | Pass, RATING 99,081 events/s, TOTAL 40,584 events/s (29.2s drain tail) |
| 13 | 2026-12-21 | Postpaid, 100k rps x 20s, 6 shards, 48 buckets, slices + rc-blob decoupled drain | 2,007,891 | 0 | 2,007,891 | 0 | Pass, **RATING 107,480 events/s**, **TOTAL 77,361 events/s** (7.27s drain tail) |
| 14 | 2026-12-21 | Prepaid, 100k rps x 20s, 6 shards, 48 buckets, 86 active wallets | aborted (warm-up) | 0 | — | 0 | Blocked in 5s warm-up drain: `revb-wli-drain` >60s/batch on 2-conn tenant Hikari pool |
| 14r4 | 2026-12-21 | Prepaid retry 4 after clean reset, line-item concurrency inherits 4, batch size 50 (new defaults) | 2,007,487 | 0 | 2,007,487 | 0 | Pass, **RATING 72,771 events/s** (27.6 s), **TOTAL 9,969 events/s** (173.8 s drain tail). Journal drained, no Hikari leak warnings |
| 14r5 | 2026-12-21 | Same as 14r4 after a second full clean reset, with Postgres wait-event sampling | 2,008,081 | 0 | 2,008,081 | 0 | Pass, **RATING 82,279 events/s** (24.4 s), **TOTAL 11,888 events/s** (144.5 s drain tail). Drain waits are Postgres insert and relation-extension waits on `walletlineitem__m` |
| 14r6 | 2026-12-21 | Same as 14r5 with line-item drain concurrency 2 (`APP_RATING_CHARGE_JOURNAL_DRAIN_RATED_BATCH_LINE_ITEM_CONCURRENCY=2`) | 2,007,603 | 0 | 2,007,603 | 0 | Pass, **RATING 90,903 events/s** (22.1 s), **TOTAL 8,965 events/s** (201.9 s drain tail). Lower concurrency raised RATING and lengthened the drain |
| 15 | 2026-12-22 | Postpaid rerun, 100k rps x 20s, 6 shards, 48 buckets (compare with Run 13) | 2,008,559 | 0 | 2,008,559 | 0 | Pass, **RATING 96,143 events/s** (20.9 s), **TOTAL 92,976 events/s** (0.71 s drain tail). No wallet debits |
| 16 | 2026-12-22 | Postpaid, `KAFKA_CONCURRENCY=15` (`targets.dev.100k-c15.txt`), 6 shards, 48 buckets | 2,008,542 | 0 | 2,008,542 | 0 | Pass, **RATING 104,883 events/s** (19.15 s), **TOTAL 104,097 events/s** (0.14 s drain tail). First >100k TOTAL on 1 pod |
| 17 | 2026-12-22 | Prepaid, `KAFKA_CONCURRENCY=15` (`targets.dev.100k-c15.txt`), 6 shards, 48 buckets, drain conc 4 | 2,009,306 | 0 | 2,009,306 | 0 | Pass, **RATING 91,285 events/s** (22.01 s), **TOTAL 9,916 events/s** (180.6 s drain tail). New prepaid RATING high |
| 18 | 2026-12-22 | Prepaid, **2 workers × `KAFKA_CONCURRENCY=10`** (20 total, `targets.dev.100k-c20.txt`), 6 shards, 48 buckets | 2,008,261 | 0 | 2,008,261 | 0 | Pass, **RATING 137,973 events/s** (14.56 s), **TOTAL 12,314 events/s** (148.5 s drain tail). First >100k prepaid RATING |
| 19 | 2026-12-22 | Postpaid, **2 workers × `KAFKA_CONCURRENCY=10`** (20 total, `targets.dev.100k-c20.txt`), 6 shards, 48 buckets | 2,007,112 | 0 | 2,007,112 | 0 | Pass, **RATING 160,315 events/s** (12.52 s), **TOTAL 156,584 events/s** (0.30 s drain tail). Both pods <10 cores |
| 20 | 2026-12-22 | Postpaid, **2 workers × `KAFKA_CONCURRENCY=14`** (28 total, `targets.dev.100k-c28.txt`), 6 shards, 48 buckets | 2,008,406 | 0 | 2,008,406 | 0 | Pass, **RATING 144,946 events/s** (13.86 s), **TOTAL 141,786 events/s** (0.31 s drain tail). Slower than 2w × c10 |
| 21 | 2026-12-22 | Prepaid, **2 workers × `KAFKA_CONCURRENCY=14`** (28 total, `targets.dev.100k-c28.txt`), 6 shards, 48 buckets | 2,008,103 | 0 | 2,008,103 | 0 | Pass, **RATING 126,344 events/s** (15.89 s), **TOTAL 9,952 events/s** (185.9 s drain tail). Slower than 2w × c10 |
| 22 | 2026-12-22 | Prepaid, **windowed wallet line items** (image `5e41f24cf7`), 2 workers × `KAFKA_CONCURRENCY=10`, 6 shards, 48 buckets (compare with Run 18) | 2,007,727 | 0 | 2,007,727 | 0 | Pass, **RATING 141,854 events/s** (14.15 s), **TOTAL 98,553 events/s** (6.22 s drain tail). TOTAL is 8.0× Run 18; 318 line-item rows instead of about 4.12 M |
| 23 | 2026-12-22 | Postpaid, same build and setup as Run 22 (compare with Run 19) | 2,007,177 | 0 | 2,007,177 | 0 | Pass, **RATING 158,557 events/s** (12.66 s), **TOTAL 154,728 events/s** (0.31 s drain tail). Unchanged from Run 19 within noise |
| 24 | 2026-12-22 | **1-hour prepaid stress**: 20 s frozen backlog at 100k rps, then live 100k rps for 3,600 s. Setup as Run 22 | 362,756,644 | 0 | 362,808,477 (with warm-up) | 0 | Pass for rating and billing: 100,208 events/s live, lag at most 19,614 after the backlog cleared, 0 restarts, all 86 wallets exact. **`usage_event` ingest fell behind** (about 94k/s, up to 655 s late) |

## Run 1: 20 s at 20k rps, old payload (invalid)

- Start 15:12 UTC. Redis peak 33.7 MB (limit 2 GB).
- Cause of failure: the payload carried inference-token dimensions for every service.
  - The GPU services (`c36a7db6` H100 and `0f67328f` L40S) define `GPU_Qty`, `GPU_Hrs`, `GPU_Price` and `Customer`, none of which were sent. Rating failed with `empty String`.
  - `Inference Tokens` (`2738fd84`) defines `Input_Tokens` and `Output_Tokens`. The payload sent `input_token` and `output_token`, so nothing matched and amounts were 0.
- Errors: 343,796 rows in `billing_pipeline_error__m` (6 targets x 57,299 events). Writing these errors slowed rating, so the throughput of this run is not comparable.
- Wallet and budget: not updated. No account has a wallet.

## Run 2: smoke, per-service dimensions

- 4 rps for 3 s over `Org22` (Inference) and `M-0001` (H100).
- Rated: Inference 12 rows (2 per event), H100 6 rows, amounts 0.0456 and 21. Pipeline errors 0.
- Confirmed that dimension names, not rate cards or contracts, caused the failures.

## Run 3: 20 s at 20k rps, per-service dimensions (no clear before the run)

- Produce 15:34:48 to 15:35:08 UTC. Achieved 401,366 events in 20.0 s (about 20,070/s). Failed produces 0.
- Rating group lag 0 at 15:35:16 UTC, 7.05 s after the last produce.
- Rated rows in ClickHouse: H100 286,690 (5 accounts x 57,338), L40S 57,338, Inference 114,676 (2 per event).
- Rated amount: H100 1,003,415, L40S 68,805.6, Inference 435.77.
- Pipeline errors 0.
- Not covered: no wallets for the seven accounts, so no wallet or budget updates. Rated `quantity` is 0 on the rows checked.
- Caveat: data from runs 1 to 3 was still in ClickHouse and Kafka (no clear). Run 4 is the first clean baseline.

## Run 4: 20 s at 20k rps, after a full clear (clean baseline)

- Date/time (UTC): start 15:44:35, 2026-12-17.
- Clear done before the run (counts before the clear):
  - ClickHouse `rated_event` (575,332 rows) and `usage_event` (398,178,117 rows): truncated, verified 0.
  - Postgres `billing_pipeline_error__m` (343,796 rows): deleted, verified 0.
  - Kafka: `inference-usage_<tenant>` (803,479 retained) and `mpilot.ratedtransaction.persist_<tenant>` (804,186 retained) truncated to their end offsets with `kafka-delete-records`. All nine tenant topics verified at 0 retained.
  - Not cleared: ClickHouse `rated_transaction` (790,877,259 rows) and Redis. Stale group `mpilot-usage-ingest-<tenant>` (no members) still reports lag 803,479 and is ignored.
- Worker image / replicas / config changes: none. Pod `mpilot-worker-6b5c979f9c-6qxwl`.
- Command: `./run-loadgen.sh --rps 20000 --duration 20s --targets-file targets.dev.txt --rating-timeout 10m` with `LOADGEN_DIMENSIONS_FILE=targets.dev.dimensions.json`.
- Produced / failed produces: 401,077 / 0.
- Produce window: 15:44:36 to 15:44:56, 20.0 s, about 20,050/s.
- Rating lag 0 at 15:45:03, 7.05 s after the last produce.
- End to end (first to last rated row, 15:44:36.7 to 15:45:03.9): 27.2 s, about 14,700 events/s.
- Rated rows: H100 286,483, L40S 57,297, Inference 114,594 (2 per event). Distinct events rated: 401,077, matching produced.
- Rated amount: H100 1,002,690.5, L40S 68,756.4, Inference 435.46.
- `usage_event` rows: 401,077.
- Pipeline errors: 0.
- Wallet or budget updates: none, the seven accounts have no wallets.
- Result: pass. Drain time (7.05 s) is the same as run 3, so run 3 was not slowed by leftover data. The earlier slowdown was run 1, which wrote 343,796 error rows.
- Not measured: drain-phase throughput split and Redis peak memory (worker timing probe is off).

## Tooling change: first-poll mode (2026-12-18)

- Added `run-first-poll-rating.sh` and `first-poll-rating-summary.py`: warm up, freeze the worker, load, resume,
  clock from the first poll to rating lag 0. See `TEST_RUN_RULES.md` section 2.1.
- `rating-wait` has a new `-lag-interval` flag (default 1s; the first-poll run uses 100ms).
- `run-loadgen.sh` now resolves a relative `LOADGEN_DIMENSIONS_FILE` against its own directory.
- Checked without freezing the worker: preflight passes; a 3 s run at 400 rps produced 1,220 events, the summary read
  1,220 events from real `RATING_TIMING` lines, and lag 0 was seen 0.04 s after the last poll ended.
- That check left about 1,220 events in `usage_event`, `rated_event` and Kafka. Clear before the next run.
- First end-to-end run of the freeze, load and resume path: run 5 below.
- A first attempt aborted before loading any data. Right after `SIGSTOP` the JVM state still read `R (running)`, so the
  safety check stopped the script and resumed the worker. The state check now polls up to 5 s and prints the thread
  states (924 of 924 threads `T (stopped)` in run 5).
- `sample-resources.sh` samples the worker JVM (CPU time, heap, threads, GC) every 2 s and `kubectl top` every 10 s.

## Run 5: first-poll mode, 30 s at 20k rps, warm worker

- Date/time (UTC): 2026-12-17, started 19:12:12.
- Clear done before the run: ClickHouse `rated_event` and `usage_event` truncated (0 rows), `billing_pipeline_error__m`
  0 rows, all tenant Kafka topics 0 retained. `rated_transaction` (790,877,259 rows) not cleared and did not change.
- Worker: `mpilot-worker-6b5c979f9c-6qxwl`, 1 replica, `KAFKA_CONCURRENCY=10`, 12 CPU limit, `APP_RATING_LOAD_TEST_TIMING=true`.
- Command: `RPS=20000 DURATION=30s WARMUP=8s ./run-first-poll-rating.sh`.
- Warm-up: 8 s at 20k rps, 162,497 events, rated and journal drained by 19:12:35.6.
- Freeze: 19:12:37.8 to 19:13:08.7 (30.9 s of the 45 s default session timeout). All 924 JVM threads stopped.
- Load: 602,467 events produced in 30 s (about 20,080/s), 0 failed.
- First poll: 19:13:09.66, 0.95 s after the resume, so no rebalance delay.
- Last poll end: 19:13:47.61. Rating lag 0 seen 19:13:47.63 (0.03 s later).
- RATING: 602,467 events in 37.94 s = **15,878 events/s**.
- Journal drained: 19:13:52.13, 4.52 s after the last poll (peak pending journal about 197,000 entries).
- TOTAL: 602,467 events in 42.47 s = **14,187 events/s**.
- Batches: 129 on 10 threads, about 4,670 events per batch. Busy time 375 s over 10 threads (about 99% busy).
  Redis debit wait 76.6%, journal enqueue and balance publish 16.7%, rating loop 6.5%.
- Stored: `usage_event` 764,964 (timed 602,467 plus warm-up 162,497), `rated_event` 874,245 rows, pipeline errors 0.
- Worker JVM CPU: idle 0.64 cores, warm-up 1.37, drain 1.35 average (worst 2 s interval 2.66) out of 12.
  Heap peak 3,956 MB in the drain. 14 GC pauses, 0.58 s in total.
- Not covered: no wallets, so no wallet or budget updates.
- Caveats: warm-up and timed events reuse the ids `loadgen-txn-1` to `loadgen-txn-162497` (dedup is off, so both were
  rated; use separate id prefixes if dedup is ever on). Redis CPU and memory come from `kubectl top`, which lags 15 to 30 s.

## Run 6: first-poll mode, 20 s at 20k rps, redeployed worker (two runs, 6a and 6b)

Purpose: retest after the replay charge-slot fix and the seed-outside-transaction fix were deployed.

- Date/time (UTC): 2026-12-18. Run 6a warm-up done 07:29:44.5, resume 07:30:07.7. Run 6b warm-up done 07:33:49.8, resume 07:34:13.0.
- Clear done before each run (counts before the first clear):
  - ClickHouse `rated_event` (874,245 rows) and `usage_event` (764,964 rows) truncated, verified 0. Before 6b they held
    644,562 and 563,991 rows from 6a, truncated again.
  - Postgres `billing_pipeline_error__m`: 0 rows before and after both runs.
  - Kafka: 298 non-empty partitions truncated to their end offsets with `kafka-delete-records`. All nine tenant topics
    verified at 0 retained. Group `mpilot-usage-ingest-<tenant>` (stale, 2,132,475 reported lag) ignored. All live groups at lag 0.
  - Not cleared: ClickHouse `rated_transaction` (not queried), Redis.
- Worker: `mpilot-worker-d44dc5b54-r5ltn` (new pod, 10 minutes old at the start), 1 replica, 10 Kafka threads,
  `APP_RATING_LOAD_TEST_TIMING=true`, image tag `alpha-50244640510-1-998201b344e7310515267c44b0d67e7d537ba62b`.
  Whether this image contains commit `058149cfec` was not confirmed (the tag's sha is not in the local history).
- Command: `RPS=20000 DURATION=20s WARMUP=8s ./run-first-poll-rating.sh`. Preflight passed first.
- Warm-up: about 162k events each run (161,963 in 6a, 161,778 in 6b, from `usage_event` minus the timed count),
  rated and journal drained before the freeze.
- Freeze: 6a 07:29:46.8 to 07:30:07.7 (20.8 s), 6b 07:33:52.1 to 07:34:13.0 (20.8 s). 926 JVM threads stopped.

| | 6a | 6b | Run 5 (30 s) |
|---|---|---|---|
| Produced (timed) / failed | 402,028 / 0 | 402,806 / 0 | 602,467 / 0 |
| First poll after resume | +1.00 s | +0.95 s | +0.95 s |
| Last poll end to lag 0 seen | +0.11 s | +0.01 s | +0.03 s |
| RATING elapsed / throughput | 16.65 s / **24,142 events/s** | 16.81 s / **23,965 events/s** | 37.94 s / 15,878 events/s |
| Journal drained after last poll | 6.80 s | 6.96 s | 4.52 s |
| TOTAL elapsed / throughput | 23.45 s / 17,145 events/s | 23.77 s / 16,947 events/s | 42.47 s / 14,187 events/s |
| Batches (10 threads) | 89 | 89 | 129 |
| Peak pending journal entries | about 344,000 | about 340,000 | about 197,000 |
| Thread busy split: loop / Redis debit wait / journal enqueue + balance publish | 16.8 / 16.9 / 65.8 % | 17.3 / 16.8 / 65.3 % | 6.5 / 76.6 / 16.7 % |

- Stored after 6b: `usage_event` 564,584 (timed 402,806 plus warm-up 161,778), `rated_event` 645,240, pipeline errors 0.
  `rated_event` is 1.143 times `usage_event` in both runs and run 5 (some targets write 2 rows per event).
- Worker log: no `ERROR` lines in the 15 minutes after 6a.
- Worker JVM (6b, `sample-resources.sh`, 2 s samples; CPU in cores out of 12):

| Phase | CPU | Heap | GC pauses |
|---|---|---|---|
| Idle before (07:32:48 to 07:33:30) | 0.68 | 871 to 1,317 MB, max 1,817 | 3, 0.02 s |
| Warm-up and drain | 1.64 | about 1,540, max 1,707 | 7, 0.07 s |
| Frozen | no answer (5 samples with ok=0) | | |
| Rating window | 1.73 | 1,176 to 3,373 MB (peak) | 8, 0.27 s |
| Drain tail | 0.61 | peak 2,955 | 0 |
| After (07:34:40 to 07:35:27) | 0.67 | 1,083 to 1,486, max 3,275 | 2, 0.01 s |

- `kubectl top` (15 s lag): worker 0.64 to 0.74 cores and 3.8 to 4.0 GiB idle; 1.48 cores during and 1.26 right after;
  6.26 GiB peak after the run, 4.5 GiB at the end. Redis `redis-1` (primary) 19 m idle, 322 m during the rating window,
  430 m during the drain (memory 46 MiB to 325 MiB at the drain, back to 32 MiB). Replicas up to 152 m and 313 MiB at the drain.
  Kafka 107 m idle, 570 m at the load, 256 m during rating. ClickHouse 57 m idle, up to 164 m during the drain (5.9 GiB, flat).
  Loadgen 664 m peak, 506 MiB.
- Not covered: no wallets (`wallet_line_item_id` empty), so the wallet debit, hold and budget paths and the replay
  placeholder path are not exercised by this load. No restarts or rebalances.
- Run 6a had no CPU or memory samples: the sampler was started with `&` inside a command that returned and was killed with it.
  It was cleared and repeated as 6b with a detached sampler. Its `kubectl top` before and after: 0.76 cores and 2.3 GiB, then 1.34 cores and 6.06 GiB.
- Caveats: this run is 20 s, run 5 was 30 s, and the worker pod and image changed, so the comparison with run 5 covers
  more than the two fixes. The two new runs agree within 0.8%.

## Run 7: first-poll mode, 20 s at 20k rps, Redis Cluster with 4 shards and 32 counter buckets (two runs, 7a and 7b)

Purpose: first run on the sharded Redis (bucket sharding commit `7c84b4cafd`, 4 primaries + 4 replicas, bucket count 32).

**Not comparable with runs 1 to 6.** Four things changed together: Redis topology, bucket count, worker image and the
Kafka record key (see below). The result is a new baseline, not a before/after of one change.

- Date/time (UTC): 2026-12-18. Run 7a warm-up done 19:16:07.0, resume 19:16:30.5. Run 7b warm-up done 19:21:08.2, resume 19:21:31.6.
- Setup changes before the run:
  - Redis: HelmRelease `redis-dev` moved from Sentinel (3 pods) to `architecture: cluster`, 8 pods (4 primaries, 1 replica each),
    cluster `ok`, 8 known nodes. Service `redis`.
  - ConfigMap `mpilotv2-application-properties-dev`: Sentinel keys removed; `SPRING_DATA_REDIS_CLUSTER_NODES` (4 primaries),
    `GOVERNANCE_REDIS_HASH_TAG_ENABLED=true`, `APP_RATING_REDIS_COUNTER_BUCKET_COUNT=32`, Lettuce cluster refresh
    adaptive true and period 30 s. Worker and api restarted on it (no Redis errors, all writer leases at layout 32).
  - Worker `mpilot-worker-74dcbc65bb-rpwcw`, 1 replica, 10 Kafka threads, `APP_RATING_LOAD_TEST_TIMING=true`, image tag
    `alpha-50329808908-1-8a80633517c010167b447e0a9e878d6b974ff469` (new; runs 5 and 6 used another image).
  - Loadgen: the Kafka record key is now the event's `billingAccountRef`. The worker rejects any record whose key differs
    (`UsageEventKafkaWorker.requireKafkaKeyMatchesAccount`); the first attempt keyed by transaction id was rejected in full
    (about 160k warm-up records and 326,002 `billing_pipeline_error__m` rows, cleared, not part of the numbers).
    The 7 targets are 7 accounts, so the load uses at most 7 of the 100 partitions (runs 1 to 6 spread over all 100).
    The worker log shows 4 busy threads in the timed window.
  - `rating-wait`: journal drain is now cluster-aware and reads the 32 buckets of each journal (one transaction per bucket,
    since a cluster rejects a transaction across slots). `sample-resources.sh`: Redis filter widened to `redis-[0-9]`
    (run 7b only has `redis-0` to `redis-2`, three of the four primaries). Loadgen pod `env.dev.sh`: `REDIS_HOST=redis...`,
    `REDIS_CLUSTER=true`, `APP_RATING_REDIS_COUNTER_BUCKET_COUNT=32`.
- Clear done before each run (counts before the clear):
  - Before 7a: ClickHouse `rated_event` and `usage_event` 0 / 0; `billing_pipeline_error__m` 326,002 rows deleted (from the
    rejected first attempt), verified 0; Kafka 298 partitions truncated, all nine tenant topics at 0 retained. Stale group
    `mpilot-usage-ingest-<tenant>` (3,424,051 reported lag) ignored. All live groups at lag 0.
  - Before 7b: `rated_event` 644,624 and `usage_event` 564,045 truncated (from 7a, 7a counts below), verified 0;
    pipeline errors 0; Kafka truncated again, all topics at 0.
  - Not cleared: ClickHouse `rated_transaction`, Redis (journals drained, wallets are real balances).
- Command: `RPS=20000 DURATION=20s WARMUP=8s ./run-first-poll-rating.sh`, targets `targets.dev.txt` (7 accounts), preflight passed first.
- Warm-up: about 162k events each run (7b: 162,321 = `usage_event` minus timed), rated and journal drained before the freeze.
- Freeze: 7a 19:16:09.5 to 19:16:30.5 (21.0 s), 7b 19:21:10.7 to 19:21:31.6 (20.9 s). 925 to 932 JVM threads stopped.

| | 7a | 7b | Run 6b (previous) |
|---|---|---|---|
| Produced (timed) / failed | 401,333 / 0 | 401,724 / 0 | 402,806 / 0 |
| First poll after resume | +1.04 s | +0.79 s | +0.95 s |
| Last poll end to lag 0 seen | +0.01 s | +0.01 s | +0.01 s |
| RATING elapsed / throughput | 11.08 s / **36,223 events/s** | 10.99 s / **36,545 events/s** | 16.81 s / 23,965 events/s |
| Journal drained after last poll | 0.25 s | 0.29 s | 6.96 s |
| TOTAL elapsed / throughput | 11.33 s / 35,413 events/s | 11.29 s / 35,590 events/s | 23.77 s / 16,947 events/s |
| Batches / threads seen in the log | 127 / 4 | 123 / 4 | 89 / 10 |
| Peak pending journal entries (about 2 s poll) | not recorded | about 15,200 | about 340,000 |
| Thread busy split: loop / Redis debit wait / journal enqueue + balance publish | 46.9 / 9.6 / 41.2 % | 47.8 / 7.7 / 42.2 % | 17.3 / 16.8 / 65.3 % |

- Stored after 7a: `usage_event` 563,657 (timed 401,333 plus warm-up 162,324), `rated_event` 644,181, 401,333 distinct
  transaction ids in `rated_event`, pipeline errors 0. After 7b: `usage_event` 564,045, `rated_event` 644,624, pipeline errors 0.
  `rated_event` is 1.143 times `usage_event`, as in runs 5 and 6. Total rated amount after 7a: 1,506,374.58.
- Worker log: no `ERROR` lines. No restarts. Redis cluster `ok` after the run; keys spread evenly over the primaries
  (143, 140, 131, 149 keys).
- Worker JVM (7b, `sample-resources.sh`, 2 s samples; CPU in cores out of 12, from the CPU-seconds counter):

| Phase | CPU | Heap | GC |
|---|---|---|---|
| Idle before (19:20:00 to 19:20:57) | 0.75 | 705 to 2,513 MB | 2 pauses, 0.02 s |
| Warm-up and drain | 2.37 | 992 to 2,622 | 4, 0.04 s |
| Frozen | no answer (5 samples with ok=0) | | |
| Rating window (5 samples) | 2.39 | 627 to 2,464 | 8, 0.12 s |
| After (19:21:46 to 19:22:40) | 0.76 | 683 to 2,859 | 2, 0.01 s |

- `kubectl top` (15 s lag): worker 0.73 to 0.80 cores and 5.0 GiB idle; 1.71 cores at the warm-up peak, 1.10 to 1.30 cores
  after the rating window, 5.8 GiB at the end. Redis primaries (`redis-0` to `redis-2`): 19 to 29 m and 11 MiB idle,
  up to 139 m and 48 MiB (`redis-2`) during and right after the rating window. Kafka 95 to 107 m idle (1.46 cores while the
  previous clear was still settling), 484 m at the load, 253 to 259 m during rating. ClickHouse 58 to 160 m idle, up to
  413 m during the drain (6.0 to 6.3 GiB). Loadgen 792 m and 504 MiB peak.
- Not covered: no wallets (`wallet_line_item_id` empty on every row), so the wallet debit, hold and budget paths (and
  their hot `{tenant:sb}` slot) are not exercised. Replica pods and `redis-3` had no `kubectl top` samples.
- Run 7a had no CPU or memory samples: the sampler was launched with `&` inside a command that returned and was killed
  with it. Repeated as 7b with the sampler started as its own background process.
- Caveats: see "Not comparable". With 7 account keys the load covers at most 7 partitions and 4 threads were busy, so the
  worker's 10 threads were not all used. RATING throughput rose by about 52% and TOTAL by about 110% against 6b, mostly
  because the journal enqueue and drain tail shrank (6.96 s to 0.29 s), but the test cannot say how much came from Redis
  sharding, the bucket count, the worker image or the different partition spread. To separate them, rerun with the
  keys spread over more accounts, or on the old layout with the same key change.
- The two runs agree within 0.9%.

## Run 8: first-poll mode, 100k rps for 20 s, 86 accounts (three runs, 8a, 8b and 8c)

Purpose: find what it takes to reach 100k events/s, starting with the account set and then the first bottleneck behind it.

- Date/time (UTC): 2026-12-18. 8a resume 19:51:17.5, 8b resume 20:00:43.0, 8c resume 20:07:27.8.
- **Accounts** (`targets.dev.100k.txt`, 720 lines; `targets.dev.100k-c20.txt`, 1,200 lines). All on service `2738fd84` (`Input_Tokens`, `Output_Tokens`; two rated rows per event).
  - Candidates checked: 236 accounts in the tenant, 94 with an external id, only 40 with a contract. Rating does not need a contract for this
    service: accounts without one rate at the service's standard price (17 of these were smoke tested and all rated).
  - Usable existing accounts: 34 (17 with a contract, 17 without). Not usable: `EXT-006` and `EXT-010` (their contract price rows give
    `MAPL_EXPR_UNDEFINED_PRICE_METHOD`), and the duplicated ids `Monetize360` (5 accounts) and `Org-006` (2), because the worker rejects an external id shared by two accounts.
  - Added: 56 external ids `LT-0001`-style, one per account, on 56 test accounts that had no external id, no contract and no wallet. Each id was
    chosen so its murmur2 hash lands on a specific partition. The partition prediction was verified against Kafka end offsets (86 of 86 partitions, thread blocks within 1%).
  - 30 of the 56 had no default currency (`MAPL`: "Master account ... has no default currency configured", 3,510 events in the first smoke).
    Set `default_currency`, `currency` and `default_currency_id__mc` to `ef1db1fc-83eb-4486-831b-29cc6dde89c7`, the currency all working accounts use.
    The worker caches accounts (Caffeine 5 min, Redis 30 min) and direct SQL does not evict them, so the `ratingAccount*` keys were deleted on the four primaries and the worker restarted.
    Rollback SQL: `accounts.dev.100k.rollback.sql`.
  - Final set: 86 accounts, one per partition on 86 of the 100 partitions, 8 or 9 per 10-partition block. Lines are repeated so every thread block gets the same event count.
- Clear before each run (counts before): 8a ClickHouse 24,294 / 12,147 (smoke data); 8b 5,027,506 / 2,513,753 (8a); 8c 5,030,308 / 2,515,154 (8b). Pipeline errors 0 before and after each run. Kafka: all nine tenant topics at 0 retained.
  Stale group `mpilot-usage-ingest-<tenant>` ignored.
- Worker: `mpilot-worker-5dd7dd9467-tl9nv` for 8a and 8b (restarted once for the account cache), `mpilot-worker-5b5f9697d4-5mlt9` for 8c.
  Image `alpha-50329808908-1-8a80633517c010167b447e0a9e878d6b974ff469`, 1 replica, limit 12 cores and 32 GiB.
- Command: `RPS=100000 DURATION=20s WARMUP=5s TARGETS_FILE=<file> ./run-first-poll-rating.sh`. Warm-up about 506k, 506k and 518k events.
- Changes between the runs (applied in place with kubectl, not through GitOps):
  - 8b: Redis CPU limit 500m to 2 cores on `redis-0` to `redis-7` (`kubectl patch pod ... --subresource resize`), no restart.
  - 8c: `kubectl set env deploy/mpilot-worker KAFKA_CONCURRENCY=20` on top of 8b (100 partitions, 5 per thread).
  - Dev settings for the next tests: Redis 2 cores and `KAFKA_CONCURRENCY=20`, both applied in place on 2026-12-19 (Redis pods were not restarted; worker rolled to `mpilot-worker-5b5f9697d4-8nx95`, 20 consumers).

| | 8a: Redis 500m, 10 threads | 8b: Redis 2 cores, 10 threads | 8c: Redis 2 cores, 20 threads |
|---|---|---|---|
| Produced (timed) / failed | 2,007,191 / 0 | 2,009,226 / 0 | 2,007,252 / 0 |
| First poll after resume | +0.91 s | +1.02 s | +0.89 s |
| RATING elapsed / throughput | 51.66 s / **38,854 events/s** | 27.19 s / **73,899 events/s** | 23.30 s / **86,151 events/s** |
| Last poll end to lag 0 seen | +0.06 s | +0.02 s | +0.08 s |
| Drain tail after the last poll | 22.71 s | 17.16 s | 21.70 s |
| TOTAL elapsed / throughput | 74.37 s / 26,991 events/s | 44.35 s / 45,301 events/s | 45.00 s / 44,608 events/s |
| Batches / threads | 411 / 10 | 438 / 10 | 428 / 20 |
| Thread busy split: loop / Redis debit wait / journal enqueue + balance publish | 19.3 / 19.0 / 60.9 % | 38.1 / 6.0 / 53.9 % | 37.9 / 3.8 / 57.2 % |
| Busy time over the rating window | 502.6 s over 51.7 s = 9.7 threads | 256.9 s over 27.2 s = 9.4 threads | 451.3 s over 23.3 s = 19.4 threads |

- Stored after each run: 8a `usage_event` 2,513,753 and `rated_event` 5,027,506; 8b 2,515,154 and 5,030,308; 8c 2,525,437 and 5,050,874. 86 distinct accounts rated in each, pipeline errors 0, no worker `ERROR` lines, no restarts during the runs.
- Worker JVM (`sample-resources.sh`, 12 cores; 8a and 8b; every JVM sample for 8c has ok=0, so there is no JVM CPU or heap data for 8c (cause not checked)):

| Phase | 8a CPU / heap peak / GC | 8b CPU / heap peak / GC |
|---|---|---|
| Idle before | 0.85 cores, 1,049 MB | 0.75 cores, 4,937 MB |
| Warm-up and drain | 2.65, 3,619 MB, 19 pauses 0.59 s | 2.88, 4,856 MB, 8 pauses 0.29 s |
| Frozen | no answer | no answer |
| Rating window | 2.82, 5,812 MB, 27 pauses 1.26 s | 5.41, 4,318 MB, 21 pauses 0.93 s |
| Drain tail | 1.08, 4,883 MB | 1.36, 6,828 MB |

- `kubectl top` (15 s lag):
  - Redis primaries in the rating window: 8a 385 to 477 m, against a 500m limit (cgroup `nr_throttled` 402 to 516 and 28 to 34 s of throttled time per pod after the run); 8b 222 to 486 m with
    the throttle counters unchanged (one primary +1); 8c 702 to 943 m (`redis-1` 943 m, close to one core, which is the ceiling for Redis's main thread). Replicas 100 to 555 m.
  - Worker: 8a 2.1 to 2.9 cores, 8b 2.8 to 5.5 cores, 8c 5.2 cores; memory 8.3 to 13.4 GiB.
  - Kafka 130 to 770 m (up to 1.5 cores while an earlier clear was settling), ClickHouse up to 590 m (8a), 810 m (8b), 785 m (8c); loadgen peaks 2.9 cores (limit 4) at 100k, 2.0 to 2.7 cores in 8b and 8c.
  - After each run everything returned to its idle level within about a minute.
- **Findings**:
  1. The account count was not the limit. Run 7 used 4 busy threads and rated 36.5k/s; 86 accounts on all 10 threads rated 38.9k/s. The limit was the Redis CPU limit (500m).
  2. With the Redis limit raised, 10 threads rated 73.9k/s and were saturated (9.4 of 10 busy).
  3. Doubling the threads to 20 gave 86.2k/s (+17%) and the four primaries ran at 0.7 to 0.94 cores, so Redis is the limit again: the shard count (4 primaries) and
     how unevenly the 32 buckets land on them (`redis-1` carries the most).
  4. The drain to ClickHouse is not the bottleneck for RATING throughput but it is for TOTAL: 4 million rated rows take 17 to 22 s after the last poll, so TOTAL stays near 45k/s.
  5. 100k events/s was produced by the loadgen in all three runs (2.0M events in 20 s, 0 failed), but rating did not reach it. Next steps to test: Redis CPU limit 2 cores in the GitOps
     config, more primaries (6 to 8) or a bucket count that spreads better, and `KAFKA_CONCURRENCY` 16 to 20.
- Not covered: no wallets, so the wallet and `{tenant:sb}` budget paths are not exercised. The Redis and worker settings from 8b and 8c are not in git: they are Helm-managed (`mpilot-worker`, `redis-dev`), so a pod restart or a Helm upgrade can revert them.

## Run 9: prepaid, 100k rps for 20 s, 86 wallets (aborted, Redis out of memory)

Purpose: rate the same 86 accounts as prepaid, with a funded wallet each, and measure wallet debits with the rating.

- Date/time (UTC): 2026-12-18. Smoke passed about 20:28. The 100k run started after 20:30 and was stopped about 20:41, while the rating group was still at about 298k lag.
- Accounts and wallets: the 86 accounts from `targets.dev.100k-c20.txt` were set `is_prepaid=true`. Each got one approved, active, account-wide wallet titled `LT-Prepaid-<external id>`, balance and available balance 1,000,000, currency `ef1db1fc-83eb-4486-831b-29cc6dde89c7`. One of the 86 (`14Company`) already had a service-scoped wallet; the new wallet is a second one. Undo: `accounts.dev.prepaid.rollback.sql`.
- Wallet spread before the run (seeded Redis hashes `mpilot:rcounter:{tenant:bucket}:w:*` on the four primaries): `redis-0` 20 wallets, `redis-1` 33, `redis-2` 29, `redis-3` 29. The sums include the 25 wallets that already existed in the tenant.
- Redis at the start: 4 primaries and 4 replicas, `maxmemory` 2 GB, container memory limit 2560 MiB, CPU limit 2 cores on the pods that still had the in-place resize. `KAFKA_CONCURRENCY=20`. No persistence.
- Command: `RPS=100000 DURATION=20s WARMUP=5s TARGETS_FILE=targets.dev.100k-c20.txt JOURNALS=rated_event,wallet_line_item ./run-first-poll-rating.sh`.
- Clear before the run: ClickHouse `rated_event` 14,382 and `usage_event` 7,191 (the smoke) truncated, verified 0. Kafka tenant topics at 0 retained. Pipeline errors 0. `walletlineitem__m` was not cleared and still held the 14,382 smoke rows.
- Smoke (1,000 rps for 5 s, same targets and journals), before the 100k run: produced 5,110, rated 5,110, errors 0. ClickHouse `rated_event` 14,382 rows, all 14,382 with a `wallet_line_item_id`, 86 wallets, amount 54.65. `walletlineitem__m` 14,382 rows and the same amount. Both journals drained.
- The 100k run did not finish. The rating group stayed near 298k to 300k lag and the worker dead-lettered records (`KafkaDeadLetterRecovery`, "Listener failed"). The run and the sampler were stopped. There is no RATING or TOTAL number.
- Cause: prepaid writes a `rated_event` journal entry and a `wallet_line_item` journal entry per charge, and the wallet journal drains to Postgres. `redis-2` reached 1.99 GB of 2.00 GB and was OOMKilled (restart count 1). `redis-0` was at 1.14 GB. Karpenter then evicted `redis-1` ("Underutilized") and `redis-3` was recreated. Pods have no volume, so a recreated pod comes back empty and the cluster went to `cluster_state:fail` with 8,192 of 16,384 slots up.
- Not a throughput result. The next run needs the raised Redis memory (4 GB `maxmemory`, 5 Gi container limit) and a healthy cluster, and it must start from cleared ClickHouse, Kafka and pipeline errors.

## Run 10: prepaid, 100k rps for 20 s, after Redis memory 4 GB (rating completed)

Purpose: rerun run 9 once Redis could hold the wallet journal.

- Date/time (UTC): 2026-12-18. Resume 21:30:42.6, first poll 21:30:43.6, last poll 21:31:35.5.
- What was deployed before the run (from the merged GitOps change, Helm release `redis.v6`): `maxmemory` 4 GB, container memory limit 5 Gi, CPU limit 2 cores on `redis-0` to `redis-7`. Worker `mpilot-worker-5c64cb5c5d-jpcv9`, `KAFKA_CONCURRENCY=20` (20 consumers, 5 partitions each), image `alpha-50329808908-1-8a80633517c010167b447e0a9e878d6b974ff469`.
- The rollout left the cluster at `cluster_state:fail` with 0 slots, because the Helm upgrade timed out at 5 minutes while the pods were still rolling and there is no persistence. A Flux reset after all 8 pods were Ready brought it back: `cluster_state:ok`, 16,384 slots, 4 masters and 4 replicas.
- Accounts and wallets: the same 86 prepaid accounts and `LT-Prepaid-*` wallets as run 9. Balances were set back to 1,000,000 in Postgres. Redis was reseeded from that: 111 wallets (86 new plus 25 that already existed), bucket count 32, in 54 ms. One seeded balance read back as `1000000000000` micro-units, which is 1,000,000. Spread on the four primaries: `redis-0` 20, `redis-1` 33, `redis-2` 29, `redis-3` 29.
- Clear before the run: ClickHouse `rated_event` 1,484,130 and `usage_event` 2,551,082 truncated, verified 0. Pipeline errors 0. All nine tenant topics truncated to 0 retained. The rating group still showed lag 297,718 because its committed offsets were below the new log start; with the worker scaled to 0 the group was reset to the log end, then the worker was scaled back, and both the rating lag and the balance-engine lag were 0. Preflight passed.
- Not cleared: `walletlineitem__m` had 1,499,219 rows from run 9. `TRUNCATE` is blocked by a foreign key from `ratedtransaction__m`, and a `DELETE` of that table was still running 51 minutes later, so it was cancelled. The run's own rows are the count after minus 1,499,219.
- Command: `RPS=100000 DURATION=20s WARMUP=5s TARGETS_FILE=targets.dev.100k-c20.txt JOURNALS=rated_event,wallet_line_item ./run-first-poll-rating.sh`.
- Produced 2,008,447, failed 0. Warm-up was about 529,000 (`usage_event` 2,537,579 minus the timed count). Freeze 21:30:21.5 to 21:30:42.6.

| | Run 10 | Run 8c (postpaid, same accounts and threads) |
|---|---|---|
| Produced / failed | 2,008,447 / 0 | 2,007,252 / 0 |
| Rated / errors | 2,008,447 / 0 | 2,007,252 / 0 |
| First poll after resume | +1.01 s | +0.89 s |
| RATING elapsed / throughput | 51.84 s / **38,745 events/s** | 23.30 s / 86,151 events/s |
| Threads | 20 | 20 |
| Busy split: loop / Redis debit wait / journal enqueue and balance publish | 23.4 / 75.6 / 0.0 % | 37.9 / 3.8 / 57.2 % |
| Busy time over the rating window | 904.7 s over 51.84 s = 17.5 threads | 451.3 s over 23.3 s = 19.4 threads |

- Stored after the run: `usage_event` 2,537,579, `rated_event` 3,812,510 and every one of those rows has a `wallet_line_item_id`, 86 distinct wallets, amount 14,487.55. `walletlineitem__m` 6,401,843, so about 4,902,624 new rows. Pipeline errors 0. Worker `ERROR` lines 0. Cluster stayed `ok`. The fullest primary was 1.19 GB of 4 GB after the run, so memory was not the limit.
- The journal-drain clock was not captured. The loadgen pod was evicted at 21:31 (`ephemeral-storage` on node `ip-10-3-43-213`, the same node that had disk pressure during run 8) and the wait process died with exit 137. Rating throughput above is from the worker's `RATING_TIMING` lines, which do not need that process. A later check found the rating group at lag 0.
- Worker JVM (`sample-resources.sh`): idle 0.99 cores and up to 1.1 GB heap; warm-up 5.85 cores and 9.3 GB; frozen, no answer; rating window 4.23 cores and 3.4 to 9.7 GB. `kubectl top`: worker about 1 core and 2.4 GiB idle, 5.0 to 7.6 cores and 13 to 15 GiB during warm-up and rating. Redis primaries 22 to 27 m idle, 420 to 1,019 m during the rating window (inside the 2-core limit). Kafka up to 731 m while the worker was frozen. Loadgen peaked at 2.9 cores and then disappeared from `top` when the pod was evicted.
- What this says: adding the wallet debit cut rating throughput from 86,151 to 38,745 events/s. Three quarters of thread time was the Redis debit wait, and the primaries were near 1 core, not at the 2-core cap. The 4 GB memory held the journal that killed the cluster at 2 GB.

## Run 11: 100k rps x 20s prepaid, 6-shard Redis Cluster (6 primaries + 6 replicas, 4 GB, 2 cores, 20 consumers)

- Date/time (UTC): 2026-12-19 14:19–14:25 UTC
- Clear done: ClickHouse `rated_event` / `usage_event` [x] | `billing_pipeline_error__m` [x] | Kafka topics/offsets [x] | 87 prepaid wallets reset to 1,000,000 [x]
- Infra / config: Redis Cluster scaled to **6 primaries + 6 replicas** (`redis-0..5` masters, `redis-6..11` replicas; 4 GB `maxmemory`, 2 cores), 32 buckets, 1 worker pod (`KAFKA_CONCURRENCY=20`), 86 prepaid accounts with active wallets.
- Command: `RPS=100000 DURATION=20s WARMUP=5s WARMUP_RPS=10000 TARGETS_FILE=targets.dev.100k-c20.txt JOURNALS="rated_event,wallet_line_item" ./run-first-poll-rating.sh`
- Produced / rated / errors / duplicates: `2,006,896` / `2,006,896` / `0` / `0` (441 batches, 20 threads)

| Metric | Run 11 (Prepaid, 6 shards) | Run 10 (Prepaid, 4 shards) | Delta |
|---|---|---|---|
| **RATING elapsed** | **38.53 s** | 51.84 s | -25.7% |
| **RATING THROUGHPUT** | **52,090 events/s** | 38,745 events/s | **+34.4%** |
| **Drain tail after last poll** | **264.08 s** | *(not captured)* | — |
| **TOTAL elapsed** | **302.61 s** | *(not captured)* | — |
| **TOTAL THROUGHPUT** | **6,632 events/s** | *(not captured)* | — |
| **Busy split (loop / Redis debit wait / journal enqueue)** | **27.6 / 71.1 / 0.0 %** | 23.4 / 75.6 / 0.0 % | — |

- Notes: Scaling Redis from 4 → 6 primaries lifted prepaid rating by **+34.4%** (`38.7k → 52.1k events/s`), still dominated by `redis debit wait` (`71.1%` — per-charge `wli:`/`rev:` `HSET`s inside `apply-rating-batch.lua`). Full journal drain (`7.25M` pending entries) took **264.08 s**, confirming the `walletlineitem__m` Postgres drain bottleneck (`mDataService.batchCreateMData` at ~26.6k rows/s) as the dominant cap on TOTAL prepaid throughput.

## Run 12: 100k rps x 20s postpaid, 6-shard Redis Cluster (6 primaries + 6 replicas, 4 GB, 2 cores, 20 consumers)

- Date/time (UTC): 2026-12-19 14:36–14:37 UTC
- Clear done: ClickHouse `rated_event` / `usage_event` [x] | `billing_pipeline_error__m` [x] | Kafka topics/offsets [x] | 86 accounts switched to postpaid (`is_prepaid = FALSE`, wallets deactivated) and Redis reseeded [x]
- Infra / config: Redis Cluster **6 primaries + 6 replicas** (4 GB `maxmemory`, 2 cores), 32 buckets, 1 worker pod (`KAFKA_CONCURRENCY=20`).
- Command: `RPS=100000 DURATION=20s WARMUP=5s WARMUP_RPS=10000 TARGETS_FILE=targets.dev.100k-c20.txt JOURNALS="rated_event" ./run-first-poll-rating.sh`
- Produced / rated / errors / duplicates: `2,006,946` / `2,006,946` / `0` / `0` (498 batches, 20 threads)

| Metric | Run 12 (Postpaid, 6 shards) | Run 8c (Postpaid, 4 shards) | Delta |
|---|---|---|---|
| **RATING elapsed** | **20.26 s** | 23.30 s | -13.0% |
| **RATING THROUGHPUT** | **99,081 events/s** | 86,151 events/s | **+15.0%** |
| **Drain tail after last poll** | **29.20 s** | 21.70 s | +7.50 s |
| **TOTAL elapsed** | **49.45 s** | 45.00 s | +9.9% |
| **TOTAL THROUGHPUT** | **40,584 events/s** | 44,608 events/s | -9.0% |
| **Busy split (loop / Redis debit wait / journal enqueue)** | **47.4 / 2.9 / 48.3 %** | 37.9 / 3.8 / 57.2 % | — |

- Notes: On 6 shards, **1 worker pod hit 99,081 events/s RATING** on postpaid (effectively 100k RPS on a single pod!). Journal enqueue (`enqueueIfAbsent`) still consumes `48.3%` of rating busy time and adds a `29.20 s` drain tail (`TOTAL 40,584 events/s`) — which Batch 1 Optimization `#6` (direct ClickHouse `RowBinary` insert with `deduplicationToken` for non-wallet charges) eliminates.

## Run 13: 100k rps x 20s postpaid, 6-shard Redis Cluster, 48 buckets, slices + rc-blob decoupled drain

- Date/time (UTC): 2026-12-21 16:42–16:43 UTC
- Clear done: ClickHouse `rated_event` (4,450,840) / `usage_event` (2,058,800) truncated to 0 [x] | `billing_pipeline_error__m` 0 [x] | Kafka 439 partitions truncated, rating lag 0 [x]
- Infra / config: Redis Cluster **6 primaries + 6 replicas** (4 GB `maxmemory`, 2 cores), **48 buckets** (set via `kubectl set env` on `mpilot-worker` and `mpilot-api` because Flux kept ConfigMap at 32), 1 worker pod (`mpilot-worker-b58794f4d-c2rmq`, image `alpha-50841066995-1-4c876ee316b19e038e2d4deb3792953c7d0a2a2d`, `KAFKA_CONCURRENCY=20`, `APP_RATING_DEDUP_ENABLED=false`, `CLICKHOUSE_ENABLED=true`, journal Redis connections 8, `rated-batch-event-batch-size=100`). `rating-wait/main.go` updated to poll `revbd:re` (`rated_batch_event`) and `revbd:wli` (`rated_batch_line_item`).
- Command: `RPS=100000 DURATION=20s WARMUP=5s WARMUP_RPS=10000 TARGETS_FILE=targets.dev.100k-c20.txt JOURNALS=rated_batch_event ./run-first-poll-rating.sh`
- Produced / rated / errors / duplicates: `2,007,891` / `2,007,891` / `0` / `0` (503 batches, 20 threads)
- Stored: `usage_event` `2,060,102` (2,007,891 timed + 52,211 warm-up), `rated_event` `4,120,204` (exact 2x), `billing_pipeline_error__m` `0`.

| Metric | Run 13 (Postpaid, 48 buckets + slices + rc-blob) | Run 12 (Postpaid, 32 buckets) | Delta |
|---|---|---|---|
| **RATING elapsed** | **18.68 s** | 20.26 s | -7.8% |
| **RATING THROUGHPUT** | **107,480 events/s** | 99,081 events/s | **+8.5%** |
| **Drain tail after last poll** | **7.27 s** | 29.20 s | **-75.1%** |
| **TOTAL elapsed** | **25.95 s** | 49.45 s | **-47.5%** |
| **TOTAL THROUGHPUT** | **77,361 events/s** | 40,584 events/s | **+90.6%** |
| **Busy split (loop / Redis debit wait / journal enqueue)** | **97.7 / 1.2 / 0.1 %** | 47.4 / 2.9 / 48.3 % | — |

- Notes: Single worker pod exceeded **100k RPS** (`107,480 events/s` RATING) and nearly doubled TOTAL throughput (`40.6k → 77.4k events/s`) as the ClickHouse drain tail dropped 4x (`29.20s → 7.27s`) and hot-path journal enqueue overhead dropped from `48.3%` to `0.1%`.

## Run 14: 100k rps x 20s prepaid, 6-shard Redis Cluster, 48 buckets, 86 active wallets (aborted in warm-up drain)

- Date/time (UTC): 2026-12-21 16:52–17:02 UTC
- Setup: 86 `LT-Prepaid-%` accounts switched to `is_prepaid=TRUE`, wallets activated and reset to `1,000,000`, Redis reseeded cleanly (`86` `aw:*` keys across 6 masters, layout `48`). ClickHouse and Kafka cleared to 0.
- Command: `RPS=100000 DURATION=20s WARMUP=5s WARMUP_RPS=10000 TARGETS_FILE=targets.dev.100k-c20.txt JOURNALS=rated_batch_event,rated_batch_line_item ./run-first-poll-rating.sh`
- Result: Aborted after >9 minutes in the **5s warm-up drain** (`rated_batch_line_item` stuck draining ~516 blobs at 16 claimed). Worker logs showed `HikariProxyLeakTask: Connection leak detection triggered (>60s)` on `revb-wli-drain-*` threads (then unleaked), meaning individual Postgres `walletlineitem__m` batches took >60s (exceeding the 60s Redis journal lease) with `rated-batch-line-item-concurrency=16` and `batch-size=50` blobs competing for the default 2-connection tenant Hikari pool (`tenant.datasource.hikari.maximum-pool-size=2`).
- Next step: Raise `TENANT_DATASOURCE_HIKARI_MAXIMUM_POOL_SIZE` (e.g., 16–20) and/or reduce `APP_RATING_CHARGE_JOURNAL_RATED_BATCH_LINE_ITEM_BATCH_SIZE` (e.g., 5–10) before retrying Run 14.

## Run 14 retry 1: prepaid, batch size 10 (aborted in warm-up, balance engine seed gate)

- Date/time (UTC): 2026-12-21 17:26–17:52
- Setup: `APP_RATING_CHARGE_JOURNAL_RATED_BATCH_LINE_ITEM_BATCH_SIZE=10` on the worker. Bucket count 48. ClickHouse `rated_event` and `usage_event` were 0. `billing_pipeline_error__m` was 0. 86 `LT-Prepaid-%` wallets were 1,000,000 in Postgres. Kafka `inference-usage_<tenant>` and its DLT, the postpaid topic, the ratedtransaction topics, and the billing-alert topics were truncated to end offsets. Both `balance.update` topics were checked. The journal pending sets read 0.
- Command: `RPS=100000 DURATION=20s WARMUP=5s WARMUP_RPS=10000 TARGETS_FILE=targets.dev.100k-c20.txt JOURNALS=rated_batch_event,rated_batch_line_item ./run-first-poll-rating.sh`
- Result: Aborted. The warm-up stalled with rating lag 51,920 and no rating progress. The tenant was never seeded, so the rating path could not debit. Root cause: `TenantBalanceSeeder.trySeedIfMissing` returns early while `BalanceEngineLagProbe.unappliedMessages > 0`. The `m360-balance-engine-<tenant>` group kept one unconsumed committed message on 56 partitions (committed offset = log end − 1) left over from the aborted Run 14 attempt. Those messages were not consumed, so the probe stayed at 56.
- Fixes applied during the attempt (outside the strict "lag 0 only" truncation rule): truncated `m360.balance.update_<tenant>` to its end offsets (1,665 records). Scaled `mpilot-worker` to 0, reset `m360-balance-engine-<tenant>` offsets to latest on that topic, and scaled back to 1. The worker then seeded the tenant (`buckets=48 wallets=111 holds=0`). Balance-engine lag then read 57 again, on 55 partitions, so the stuck-tail pattern recurred after seeding.
- Side effect: after the worker restart, rating consumed the 51,920 warm-up events from the stalled attempt before the run had started. The result is ClickHouse `usage_event` = 51,920 and `rated_event` = 103,840. Redis wallets are debited, but Postgres `wallet__m` still reads 1,000,000, because the balance engine has not applied the updates.
- Next step: Decide whether to clean the tenant state (ClickHouse rows, Kafka, tenant Redis balance keys, reseed) and retry, and whether the balance-engine stuck-tail behaviour needs a code fix before the next run.

## Run 14 retry 2: prepaid, batch size 10 (aborted in warm-up journal drain)

- Date/time (UTC): 2026-12-21 18:00–18:11
- Setup: clean state. ClickHouse `rated_event` and `usage_event` were 0. Kafka tenant topics, including both balance-update topics, were truncated to end offsets. `m360-balance-engine-<tenant>` offsets were reset to latest (the group had 0 active members). Tenant balance keys under `mpilot:rcounter:{<tenant>…}` were deleted on all six masters, and the worker reseeded from Postgres (`buckets=48 wallets=111 holds=0`). Pre-run checks passed (rating lag 0, pipeline errors 0, 86 prepaid wallets at 1,000,000).
- Command: `RPS=100000 DURATION=20s WARMUP=5s WARMUP_RPS=10000 TARGETS_FILE=targets.dev.100k-c20.txt JOURNALS=rated_batch_event,rated_batch_line_item ./run-first-poll-rating.sh`
- Result: Aborted after the 10-minute warm-up journal wait timed out. The warm-up rated fully (lag 0 at 18:00:47Z). The journal (`rated_batch_event`, `rated_batch_line_item`, 48 buckets) drained slowly, from 3,501 pending blobs down to 3,002 at the timeout, with 16 claimed and 0 dead. The run was not frozen.
- Cause (worker logs): `HikariProxyLeakTask` fired on `revb-wli-drain-*` threads, the same pattern as Run 14 attempt 1. The 16-thread line-item drain shares the 2-connection tenant Hikari pool, so Postgres batches on `walletlineitem__m` take longer than the 60 s Redis lease. Batch size 10 did not clear this, so the bottleneck is connection contention, not blob count.
- Environment left dirty by the warm-up: ClickHouse has rated rows and Redis has debits. A clean restart is needed before any retry.
- Next step: Choose between raising `TENANT_DATASOURCE_HIKARI_MAXIMUM_POOL_SIZE`, lowering `APP_RATING_CHARGE_JOURNAL_DRAIN_RATED_BATCH_LINE_ITEM_CONCURRENCY` to match the pool, or both. Then do the clean-state procedure and retry.

## Run 14 retry 3: prepaid, line-item concurrency 2 (aborted in warm-up journal drain)

- Date/time (UTC): 2026-12-21 18:24–18:34
- Setup: `APP_RATING_CHARGE_JOURNAL_DRAIN_RATED_BATCH_LINE_ITEM_CONCURRENCY=2` on the worker, batch size still 10, bucket count 48. Clean state before the run: ClickHouse 0, Kafka tenant topics truncated (including both balance-update topics), `m360-balance-engine-<tenant>` reset to latest, tenant `mpilot:rcounter:{<tenant>…}` keys deleted on all six masters, worker reseeded (`buckets=48 wallets=111 holds=0`). Pipeline errors 0. 86 prepaid wallets at 1,000,000. Preflight passed, rating lag 0.
- Command: `RPS=100000 DURATION=20s WARMUP=5s WARMUP_RPS=10000 TARGETS_FILE=targets.dev.100k-c20.txt JOURNALS=rated_batch_event,rated_batch_line_item ./run-first-poll-rating.sh`
- Result: Aborted. No measured throughput. The warm-up rated fully (lag 0 at 18:24:29Z). The journal wait then timed out at 10 minutes. Pending blobs fell from 4,756 to 2,059, with claimed staying at 2 and dead at 0. The worker was not frozen. Worker logs showed 1 Hikari connection-leak warning over the window, down from the flood at concurrency 16.
- Cause: matching the drain to the 2-connection pool removed the lease-expiry pile-up, but two Postgres writers still cannot clear a ~5k-blob warm-up inside 10 minutes. The 100k rps phase never started.
- Environment left dirty by the warm-up. A clean reset is required before another attempt.
- Next step: the pool size is now the limit. Raising `TENANT_DATASOURCE_HIKARI_MAXIMUM_POOL_SIZE` (and raising line-item concurrency with it) is what is left to try.

## Run 14 retry 4: prepaid, new defaults (line-item concurrency inherits 4, batch size 50), completed

- Date/time (UTC): 2026-12-21 19:34–19:40 (sampler started 19:34:14; preflight lag 0 at 19:33:59; rating lag 0 at 19:36:21; journal drained 19:39:14)
- Clear done (full procedure, all verified): ClickHouse `rated_event` / `usage_event` 0 [x] | `billing_pipeline_error__m` 0 [x] | `walletlineitem__m` TRUNCATE CASCADE, 0 [x] | Kafka: 9 tenant topics truncated to end offsets, start = end on every topic [x] | `m360-balance-engine-<tenant>` reset to latest on `m360.balance.update` (group had 56 partitions of commit-marker lag) [x] | Redis tenant keys `mpilot:rcounter:{<tenant>…}` unlinked on all six masters (244 keys, 0 remaining) [x] | 86 `LT-Prepaid-%` wallets reset to 1,000,000 [x]. Spring cache keys (`ratingAccount`, `pausedContractService`, `contractRateCardLookup`, `mobjectMetadata`) were left in place; they are regenerable, not balances.
- Worker reseeded after the restart: `Seeded Redis balances ... buckets=48 wallets=111 holds=0`. Rating lag 0 and no pipeline errors before the run.
- Infra / config: 1 worker pod `mpilot-worker-6f79bfb957-pdr52`, image `alpha-50876867584-1-30b81ec9da3dd398fd5f3d7df8dbd5025c937f70`. That commit (`30b81ec9`, PR #7948 on `origin/alpha`) has the same content as local `38a96070d6` for all changed production files (`git diff` empty). Redis Cluster 6 primaries + 6 replicas, 48 buckets (deployment env; ConfigMap still says 32). `KAFKA_CONCURRENCY=20`, `APP_RATING_LOAD_TEST_TIMING=true`. Tenant Hikari pool is **40**, not 2: the worker `application.properties` sets `tenant.datasource.hikari.maximum-pool-size=40` (commit `12e5bdc3a1`). The `2` in `HikariDataSourceFactory` is only the code fallback. **Changed:** the temporary `kubectl set env` overrides `APP_RATING_CHARGE_JOURNAL_DRAIN_RATED_BATCH_LINE_ITEM_CONCURRENCY=2` and `APP_RATING_CHARGE_JOURNAL_RATED_BATCH_LINE_ITEM_BATCH_SIZE=10` were removed. Effective values now: line-item concurrency 0, which inherits `drain.concurrency` = 4, and batch size 50.
- Command: `RPS=100000 DURATION=20s WARMUP=5s WARMUP_RPS=10000 TARGETS_FILE=targets.dev.100k-c20.txt JOURNALS=rated_batch_event,rated_batch_line_item ./run-first-poll-rating.sh`
- Warm-up: 10,000 rps x 5 s (52,346 events). Rated fully by 19:35:23. Journal drained in about 6 s (1,130 blobs to 0). Freeze 19:35:31 to resume 19:35:52 (`kill -STOP` / `kill -CONT` on pid 7).
- Produced / failed produces / rated / errors / duplicates: `2,007,487` / `0` / `2,007,487` / `0` / `0` (476 batches, 20 threads, timed batches match produced).
- Stored: `usage_event` `2,059,833` (2,007,487 timed + 52,346 warm-up). `rated_event` `4,119,666` (exactly 2x `usage_event`, same as earlier runs). `walletlineitem__m` `4,119,666`. `billing_pipeline_error__m` `0`. 86 prepaid wallets debited, total debit 15,654.73 (balances applied by the balance engine). `ratedtransaction__m` `0`.

| Metric | Run 14 retry 4 (Prepaid, new defaults) | Run 11 (Prepaid, 32 buckets) | Run 13 (Postpaid, 48 buckets) |
|---|---|---|---|
| **RATING elapsed** | **27.59 s** | — | 18.68 s |
| **RATING THROUGHPUT** | **72,771 events/s** | 52,090 events/s | 107,480 events/s |
| First poll → last poll end | 19:35:53.4 → 19:36:21.0 | — | — |
| **Drain tail after last poll** | **173.79 s** | 264 s | 7.27 s |
| **TOTAL elapsed** | **201.38 s** | — | 25.95 s |
| **TOTAL THROUGHPUT** | **9,969 events/s** | 6,632 events/s | 77,361 events/s |
| Busy split (loop / Redis debit wait / journal enqueue + balance publish) | 94.5 / 1.5 / 0.1 % | — | 97.7 / 1.2 / 0.1 % |

- Journal drain during the timed run: 3,002 blobs pending at the rating lag-0 point, down to 0 at 19:39:14. Claimed stayed at 2 to 4 (concurrency 4). Pending sat flat for several polls at 2,405. Compared with the warm-up, the drain ran about 10x slower per blob (about 17 blobs/s against about 190 blobs/s). The likely cause is Postgres write contention on the 2-connection tenant pool as `walletlineitem__m` grows, but this is not yet confirmed.
- CPU and memory (`sample-resources.sh`, 125 samples over 19:34–19:40): `kubectl top` worker CPU 1.2 to 2.1 cores; worker pod memory about 20.6 GiB. JVM sampled `process_cpu_usage` max 0.79 (fraction of host, from Prometheus). Heap used max about 14.3 GB. Non-heap max 361 MB. Live threads 1,594 to 1,634. GC in the window: 79 pauses, 8.09 s total. Six samples show `ok=0` (frozen). Redis `used_memory_peak` (since each pod started, so may include earlier runs): redis-1 2.17 GB, redis-3 1.49 GB, redis-0 1.35 GB, redis-5 0.96 GB, redis-4 0.57 GB, redis-2 0.28 GB. Loadgen pod: 19m CPU, 466 MiB.
- Failures and notes: no failed produces. No `HikariProxyLeakTask` warnings in the 12-minute log window (the flood at concurrency 16 is gone). One JobRunr `SEVERE ERROR: Server timed out while it's still alive` (GC-related). On worker startup, `AccountOrganizationBackfillJob` fails for every tenant with a SQL syntax error: `data_ownership do` uses `do`, which is a reserved word in Postgres. This is unrelated to rating but is a real bug to fix. ConfigMap `APP_RATING_REDIS_COUNTER_BUCKET_COUNT=32` still conflicts with the deployment value 48.
- Other information: removing the two temporary overrides and running the new defaults gave RATING 72,771 events/s, up from 52,090 in Run 11 on the same prepaid scenario. Run 11 used 32 buckets and a different code state, so the gain is not isolated. TOTAL throughput is limited by the journal drain tail. The tenant Hikari pool is 40, so pool size is not the cause; the earlier "2-connection pool" diagnosis in Run 14 and its retries 1 to 3 was wrong. Next candidates: fix the `BalanceEngineLagProbe` commit-marker bug (56 partitions of permanent lag), fix `ChargeJournalStore.claim()` scanning all buckets, and remove the duplicate `TaskScheduler` bean.

## Run 14 retry 5: prepaid, same config as retry 4, second clean reset, completed

- Date/time (UTC): 2026-12-21 19:52–20:00 (preflight lag 0 at 19:52:37; rating lag 0 at 19:55:25; journal drained at 19:57:49)
- Reason for the rerun: retry 4 had been read as a 2-connection pool problem. The pool is actually 40, so the run was repeated on the same config with Postgres wait-event sampling (`pg_stat_activity` every 2 s) to find the real drain bottleneck.
- Clear done (full procedure): ClickHouse `rated_event` / `usage_event` 0 [x] | `billing_pipeline_error__m` 0 [x] | `walletlineitem__m` TRUNCATE CASCADE, 0 [x] | Kafka 9 tenant topics truncated to end offsets, start = end on every topic [x] | rating group lag 0 and ratedtransaction groups lag 0 before the truncate [x] | `m360-balance-engine-<tenant>` reset to latest on `m360.balance.update` (55 partitions of commit-marker lag, as before) [x] | Redis tenant `mpilot:rcounter:{<tenant>…}` keys unlinked on six masters, 0 remaining (244 keys) [x] | 86 prepaid wallets reset to 1,000,000 [x]. Worker reseeded: `buckets=48 wallets=111 holds=0`.
- Infra / config: worker pod `mpilot-worker-6f79bfb957-474rz`, same image as retry 4 (`...-30b81ec9da3dd398...`, content equal to `38a96070d6`). No env overrides on the worker. Effective: line-item concurrency inherits 4, batch size 50, tenant Hikari pool 40 (commit `12e5bdc3a1`), 48 buckets, `KAFKA_CONCURRENCY=20`, `APP_RATING_LOAD_TEST_TIMING=true`.
- Command: `RPS=100000 DURATION=20s WARMUP=5s WARMUP_RPS=10000 TARGETS_FILE=targets.dev.100k-c20.txt JOURNALS=rated_batch_event,rated_batch_line_item ./run-first-poll-rating.sh`
- Warm-up: 10,000 rps x 5 s (52,145 events). Rated by 19:54:32. Journal drained in about 4 s (1,150 blobs to 0). Freeze 19:54:38 to resume 19:54:59.
- Produced / failed / rated / errors / duplicates: `2,008,081` / `0` / `2,008,081` / `0` / `0` (486 batches, 20 threads).
- Stored: `usage_event` `2,060,226` (2,008,081 timed + 52,145 warm-up). `rated_event` `4,120,452` (2x usage). `walletlineitem__m` `4,120,452`. `billing_pipeline_error__m` `0`. 86 prepaid wallets debited, total 15,657.72.

| Metric | Retry 5 (Prepaid, new defaults, 2nd clean reset) | Retry 4 (same config) | Run 11 (Prepaid, 32 buckets) |
|---|---|---|---|
| **RATING elapsed** | **24.41 s** | 27.59 s | — |
| **RATING THROUGHPUT** | **82,279 events/s** | 72,771 events/s | 52,090 events/s |
| First poll → last poll end | 19:55:00.7 → 19:55:25.1 | 19:35:53.4 → 19:36:21.0 | — |
| **Drain tail after last poll** | **144.50 s** | 173.79 s | 264 s |
| **TOTAL elapsed** | **168.91 s** | 201.38 s | — |
| **TOTAL THROUGHPUT** | **11,888 events/s** | 9,969 events/s | 6,632 events/s |
| Busy split (loop / Redis debit wait / journal enqueue + balance publish) | 94.7 / 1.5 / 0.1 % | 94.5 / 1.5 / 0.1 % | — |

- Postgres wait events during the drain window (19:55:25–19:57:50, 246 samples): the worker's sessions are almost all `insert into walletlineitem__m` (51 active samples). Their waits are `Lock / extend` (relation extension lock, 6 samples, about 2.2 sessions average), `IO / DataFileRead` and `IO / DataFileExtend`, `LWLock / BufferContent`, and `Timeout / VacuumDelay` (autovacuum throttling). Autovacuum (`VACUUM ANALYZE` and `ANALYZE` on `walletlineitem__m`) ran during the drain. The table uses default reloptions. The bottleneck is Postgres write cost on the growing `walletlineitem__m` (heap extension, index and FK maintenance, autovacuum), not the connection pool.
- CPU and memory (`sample-resources.sh`, 105 samples): worker `kubectl top` CPU 1.3 to 1.5 cores in most samples. One sample at 19:55:35 (just after rating lag 0) read 11.7 cores, most likely the metrics-server window covering the backlog catch-up after resume; not verified further. Worker pod memory about 22.8 GiB. Sampled heap max 15.4 GB, non-heap max 354 MB, live threads max 1,630. GC: 76 pauses, 8.48 s. Five frozen samples.
- Failures and notes: no failed produces, no pipeline errors. The 5 Hikari "thread starvation or clock leap" warnings happened during the freeze (expected from SIGSTOP). Startup `AccountOrganizationBackfillJob` SQL error (`do` reserved word) is still there and unrelated to rating.
- Other information: the 2-connection diagnosis in Run 14 retries 1 to 4 was wrong. Retry 5 gives a second data point: RATING 82k against 73k in retry 4, with the same config. Differences are within the run-to-run noise of a single 20 s run, so treat the 82k number as a range of 72 to 82k until repeated. Next step options: (a) tune `walletlineitem__m` write cost (for example pre-extend with a larger initial size, fillfactor, or lower autovacuum scale factor on that table), (b) lower line-item drain concurrency to reduce relation-extension contention and compare, (c) fix the `BalanceEngineLagProbe` commit-marker bug that forces the manual balance-engine reset before every run.

## Run 14 retry 6: prepaid, line-item drain concurrency 2 (completed)

- Date/time (UTC): 2026-12-21 20:04–20:10 (worker restarted 20:04:50; preflight lag 0 at 20:05:52; rating lag 0 at 20:06:52; journal drained at 20:10:14)
- Change vs retry 5: **only** `APP_RATING_CHARGE_JOURNAL_DRAIN_RATED_BATCH_LINE_ITEM_CONCURRENCY=2` set on `mpilot-worker` (was inheriting 4). Everything else is the same. Batch size 50, tenant Hikari pool 40, 48 buckets.
- Clear done (full procedure, same as retry 5): ClickHouse `rated_event` / `usage_event` 0 [x] | `billing_pipeline_error__m` 0 [x] | `walletlineitem__m` TRUNCATE CASCADE, 0 [x] | Kafka 9 tenant topics truncated to end offsets, start = end on every topic [x] | `m360-balance-engine-<tenant>` reset to latest on `m360.balance.update` [x] | Redis tenant `mpilot:rcounter:{<tenant>…}` unlinked on six masters, 0 remaining (244 keys) [x] | 86 prepaid wallets reset to 1,000,000 [x]. Worker reseeded: `buckets=48 wallets=111 holds=0`.
- Command: `RPS=100000 DURATION=20s WARMUP=5s WARMUP_RPS=10000 TARGETS_FILE=targets.dev.100k-c20.txt JOURNALS=rated_batch_event,rated_batch_line_item ./run-first-poll-rating.sh`
- Warm-up: 10,000 rps x 5 s (52,330 events). Rated by 20:05:58. Journal drained by 20:06:06 (2,198 blobs, claimed 2). Freeze 20:06:08 to resume 20:06:29.
- Produced / failed / rated / errors / duplicates: `2,007,603` / `0` / `2,007,603` / `0` / `0` (486 batches, 20 threads).
- Stored: `usage_event` `2,059,933` (2,007,603 timed + 52,330 warm-up). `rated_event` `4,119,866` (2x). `walletlineitem__m` `4,119,866`. `billing_pipeline_error__m` `0`. 86 prepaid wallets debited, total 15,655.49. Hikari leak warnings in the window: 0.

| Metric | Retry 6 (concurrency 2) | Retry 5 (concurrency 4) | Retry 4 (concurrency 4) | Run 11 (32 buckets) |
|---|---|---|---|---|
| **RATING elapsed** | **22.09 s** | 24.41 s | 27.59 s | — |
| **RATING THROUGHPUT** | **90,903 events/s** | 82,279 events/s | 72,771 events/s | 52,090 events/s |
| First poll → last poll end | 20:06:30.5 → 20:06:52.6 | 19:55:00.7 → 19:55:25.1 | 19:35:53.4 → 19:36:21.0 | — |
| **Drain tail after last poll** | **201.86 s** | 144.50 s | 173.79 s | 264 s |
| **TOTAL elapsed** | **223.95 s** | 168.91 s | 201.38 s | — |
| **TOTAL THROUGHPUT** | **8,965 events/s** | 11,888 events/s | 9,969 events/s | 6,632 events/s |
| Busy split (loop / Redis debit wait / journal enqueue + balance publish) | 94.1 / 1.4 / 0.1 % | 94.7 / 1.5 / 0.1 % | 94.5 / 1.5 / 0.1 % | — |

- Postgres wait events during the drain (20:06:52–20:10:15): the sessions are again mostly `insert into walletlineitem__m` (57 active samples), with `Timeout / VacuumDelay` (autovacuum throttling), `IO / DataFileRead`, and `LWLock / BufferContent`. Relation extension (`Lock / extend`) did not show up at concurrency 2, unlike retry 5 at 4. Autovacuum `VACUUM ANALYZE` and `ANALYZE` on `walletlineitem__m` ran again during the drain.
- Drain rate (pending blobs divided by drain time): retry 6 at concurrency 2 about 17 blobs/s (3,412 in 202 s). Retry 5 at concurrency 4 about 22 blobs/s (3,202 in 144 s). Retry 4 at concurrency 4 about 17 blobs/s (3,002 in 174 s). Concurrency 4 is faster, but the spread between runs at the same setting is large.
- CPU and memory: `kubectl top` worker pod CPU reached about 7.8 to 8.0 cores during the rating and drain window and 4.3 cores at the first sample. Memory about 15.5 GiB. JVM sampler: heap max 11.1 GB, non-heap max 381 MB, live threads max 1,637, `process_cpu_usage` max 1.0 (fraction), GC 75 pauses, 7.0 s. Six frozen samples.
- Failures and notes: no failed produces, no pipeline errors, no `HikariProxyLeakTask` warnings in the window. The startup `AccountOrganizationBackfillJob` SQL error is still there and unrelated.
- Other information: with concurrency 2 RATING rose 12% (82k to 91k) but TOTAL fell 25% (11.9k to 9.0k) because the drain tail grew from 145 s to 202 s. Concurrency below 4 does not help the end-to-end number. The next lever is making `walletlineitem__m` inserts cheaper (table tuning or autovacuum behaviour), or the balance-engine reset fix. Retries 4 and 5 are two repeats of the same config (73k and 82k RATING), so that gap is the rough noise level for this scenario. Retry 6 changed only the concurrency.

## Run 15: 100k rps x 20s postpaid rerun, 6-shard Redis Cluster, 48 buckets (completed)

- Date/time (UTC): 2026-12-22 04:02–04:10 (preflight 04:07:50; freeze 04:09:01; resume 04:09:22; journal drained 04:09:45)
- Setup change: the 86 load-test accounts (owners of `LT-Prepaid-%` wallets) set `is_prepaid = FALSE` and those wallets `is_active = FALSE`. No other account in the tenant was prepaid. Balances untouched (sum 85,984,344.51). **The accounts are still postpaid after this run**; a prepaid run has to set `is_prepaid = TRUE`, reactivate and reset the wallets, and clear the caches below.
- Clear done: ClickHouse `rated_event` (4,119,866) / `usage_event` (2,059,933) truncated to 0 [x] | `billing_pipeline_error__m` 0 [x] | `walletlineitem__m` 0 [x] | Kafka 9 tenant topics truncated, start = end; rating and ratedtransaction group lag 0 beforehand [x] | `m360-balance-engine-<tenant>` reset to latest (55 lag before) [x] | Redis: tenant `mpilot:rcounter:*`, `ratingAccount::<tenant>:*` and `ratingAccountExternalId::<tenant>:*` unlinked on six masters, 0 remaining [x] (no flush) | ClickHouse `rated_transaction` not cleared.
- Worker: 1 pod `mpilot-worker-6f79bfb957-gct7h`, image `alpha-50876867584-1-30b81ec9da3dd398fd5f3d7df8dbd5025c937f70`, `KAFKA_CONCURRENCY=20`, 48 buckets, `APP_RATING_LOAD_TEST_TIMING=true`. The retry 6 override `APP_RATING_CHARGE_JOURNAL_DRAIN_RATED_BATCH_LINE_ITEM_CONCURRENCY=2` was removed. Reseed: `buckets=48 wallets=111 holds=0`, with 0 active-wallet (`aw:`) keys.
- Command: `RPS=100000 DURATION=20s WARMUP=5s WARMUP_RPS=10000 TARGETS_FILE=targets.dev.100k-c20.txt JOURNALS=rated_batch_event ./run-first-poll-rating.sh`
- Produced / failed / rated / errors / duplicates: `2,008,559` / `0` / `2,008,559` / `0` / `0` (479 batches, 20 threads).
- Stored: `usage_event` `2,060,777` (2,008,559 timed + 52,218 warm-up), `rated_event` `4,121,554` (2x), `billing_pipeline_error__m` `0`.
- Postpaid path confirmed: `walletlineitem__m` 0, no `revbd:wli` keys, wallet balance sum unchanged.

| Metric | Run 15 | Run 13 | Delta |
|---|---|---|---|
| RATING elapsed | 20.89 s | 18.68 s | +11.8% |
| **RATING THROUGHPUT** | **96,143 events/s** | 107,480 events/s | **-10.5%** |
| First poll → last poll end | 04:09:23.9 → 04:09:44.8 | — | — |
| Drain tail after last poll | 0.71 s | 7.27 s | -90% |
| TOTAL elapsed | 21.60 s | 25.95 s | -16.8% |
| **TOTAL THROUGHPUT** | **92,976 events/s** | 77,361 events/s | **+20.2%** |
| Busy split (loop / Redis debit wait / journal enqueue + balance publish) | 97.4 / 1.3 / 0.1 % | 97.7 / 1.2 / 0.1 % | — |

- CPU and memory by phase (worker JVM, from `process_cpu_seconds`): idle 1.3 cores, heap 0.5–1.2 GB; warm-up about 7.3 cores, heap up to 1.9 GB; frozen (no samples); rating 11.5 cores, heap 2.5–10.6 GB, 19 GC pauses totalling 1.56 s; after 1.4 cores, heap up to 11.1 GB. Peak `kubectl top`: worker 11.6 cores / 15.1 GiB, loadgen 2.4 cores, ClickHouse 1.3 cores, Kafka 0.6 cores, Redis masters 0.06–0.10 cores. Redis `used_memory_peak` is since pod start and matches earlier prepaid runs, so it says nothing about this run.
- Failures and notes: no failed produces, no pipeline errors. The one new warning is a Hikari "thread starvation or clock leap" from the freeze. One run only.
- Other information: the rating loop is 97% of busy time, so RATING is bounded by rating work in the single worker pod. Run 13 used image `4c876ee316`, so image and date differ; the RATING drop of 10% has not been isolated and prepaid repeats varied by about 13%. Repeat before treating it as a regression. The worker used about 1.3 cores while idle; cause not investigated.

## Run 16: 100k rps x 20s postpaid, `KAFKA_CONCURRENCY=15`, 6 shards, 48 buckets (completed)

- Date/time (UTC): 2026-12-22 05:32–05:35 (preflight 05:32:47; freeze 05:33:55; resume 05:34:16; journal drained 05:34:36)
- Change vs Run 15: `KAFKA_CONCURRENCY=15` (was `20`), using newly generated `targets.dev.100k-c15.txt` (900 entries, balanced to weight 60 per consumer under RangeAssignor: 10×7 + 5×6 partitions). Everything else identical.
- Clear done: ClickHouse `rated_event` / `usage_event` truncated to 0 [x] | `billing_pipeline_error__m` 0 [x] | `walletlineitem__m` 0 [x] | Kafka 9 tenant topics truncated to end offsets (`start == end`), `m360-balance-engine` reset to latest [x] | Redis tenant `mpilot:rcounter:*` unlinked on 6 masters, 0 remaining [x].
- Worker: 1 pod `mpilot-worker-848b78cd6f-p7l6q`, image `alpha-50876867584-1-30b81ec9da3dd398fd5f3d7df8dbd5025c937f70`, `KAFKA_CONCURRENCY=15`, 48 buckets, `APP_RATING_LOAD_TEST_TIMING=true`, default drain concurrency (4). Reseed: `buckets=48 wallets=111 holds=0`.
- Command: `RPS=100000 DURATION=20s WARMUP=5s WARMUP_RPS=10000 TARGETS_FILE=targets.dev.100k-c15.txt JOURNALS=rated_batch_event ./run-first-poll-rating.sh`
- Produced / failed / rated / errors / duplicates: `2,008,542` / `0` / `2,008,542` / `0` / `0` (405 batches, 15 threads).
- Stored: `usage_event` `2,060,010` (2,008,542 timed + 51,468 warm-up), `rated_event` `4,120,020` (exact 2×), `billing_pipeline_error__m` `0`, `walletlineitem__m` `0`.

| Metric | Run 16 (c15) | Run 15 (c20) | Delta |
|---|---:|---:|---:|
| RATING elapsed | 19.15 s | 20.89 s | -8.3% |
| **RATING THROUGHPUT** | **104,883 events/s** | 96,143 events/s | **+9.1%** |
| Drain tail after last poll | **0.14 s** | 0.71 s | -80% |
| TOTAL elapsed | 19.29 s | 21.60 s | -10.7% |
| **TOTAL THROUGHPUT** | **104,097 events/s** | 92,976 events/s | **+12.0%** |
| Busy split (loop / Redis debit / journal + balance) | 96.2 / 1.2 / 0.2 % | 97.4 / 1.3 / 0.1 % | — |

- CPU & memory (worker JVM, 12-core limit): idle 1.26 cores (heap 0.44–0.97 GB), warm-up 9.70 cores (heap 0.68–1.17 GB), rating **11.79 cores** (heap 1.91–8.15 GB, 21 GC pauses / 1.26 s), after 1.42 cores (heap 2.69–8.33 GB). Peaks: heap `8,327 MB` (down from `11,076 MB` at c20), non-heap `356 MB`, live threads `1,255` (down from `1,620`). `kubectl top` peaks: worker `11.76 cores` / `13,878 MiB`, loadgen `1.31 cores`, ClickHouse `1.22 cores`, Kafka `0.54 cores`, Redis primaries `0.06–0.13 cores`.
- Notes: First single-pod run to exceed **100k events/s on both RATING and TOTAL** (`104.9k` / `104.1k`), with lower peak heap (`-25%`) and fewer JVM threads (`-23%`).

## Run 17: 100k rps x 20s prepaid, `KAFKA_CONCURRENCY=15`, 6 shards, 48 buckets, drain conc 4 (completed)

- Date/time (UTC): 2026-12-22 05:39–05:44 (preflight 05:39:23; freeze 05:40:33; resume 05:40:54; journal drained 05:44:18)
- Change vs Run 14r4/14r5: `KAFKA_CONCURRENCY=15` (was `20`), using `targets.dev.100k-c15.txt` (900 entries, balanced to weight 60 per consumer). Default line-item drain concurrency (`4`), batch size `50`, tenant Hikari pool `40`.
- Clear done: ClickHouse `rated_event` / `usage_event` truncated to 0 [x] | 86 `LT-Prepaid-%` accounts switched to `is_prepaid = TRUE`, 86 wallets reactivated and reset to `1,000,000` [x] | `billing_pipeline_error__m` 0, `walletlineitem__m` TRUNCATE CASCADE 0 [x] | Kafka 9 tenant topics truncated to end offsets (`start == end`), `m360-balance-engine` reset to latest [x] | Redis tenant `mpilot:rcounter:*`, `ratingAccount::<tenant>:*`, `ratingAccountExternalId::<tenant>:*` unlinked on 6 masters, 0 remaining [x].
- Worker: 1 pod `mpilot-worker-848b78cd6f-8qv79`, image `alpha-50876867584-1-30b81ec9da3dd398fd5f3d7df8dbd5025c937f70`, `KAFKA_CONCURRENCY=15`, 48 buckets, `APP_RATING_LOAD_TEST_TIMING=true`. Reseed: `buckets=48 wallets=111 holds=0`, `86` `aw:*` active-wallet keys verified.
- Command: `RPS=100000 DURATION=20s WARMUP=5s WARMUP_RPS=10000 TARGETS_FILE=targets.dev.100k-c15.txt JOURNALS=rated_batch_event,rated_batch_line_item ./run-first-poll-rating.sh`
- Produced / failed / rated / errors / duplicates: `2,009,306` / `0` / `2,009,306` / `0` / `0` (405 batches, 15 threads).
- Stored: `usage_event` `2,060,924` (2,009,306 timed + 51,618 warm-up), `rated_event` `4,121,848` (exact 2×), `walletlineitem__m` `4,121,848` (exact 2×), `billing_pipeline_error__m` `0`, `86` wallets debited (total `15,663.02`).

| Metric | Run 17 (c15, drain 4) | Run 14r5 (c20, drain 4) | Run 14r6 (c20, drain 2) |
|---|---:|---:|---:|
| RATING elapsed | **22.01 s** | 24.41 s | 22.09 s |
| **RATING THROUGHPUT** | **91,285 events/s** | 82,279 events/s | 90,903 events/s |
| Drain tail after last poll | 180.63 s | 144.50 s | 201.86 s |
| TOTAL elapsed | 202.64 s | 168.91 s | 223.95 s |
| **TOTAL THROUGHPUT** | **9,916 events/s** | 11,888 events/s | 8,965 events/s |
| Busy split (loop / Redis debit / journal + balance) | 93.5 / 1.3 / 0.2 % | 94.7 / 1.5 / 0.1 % | 94.1 / 1.4 / 0.1 % |

- CPU & memory (worker JVM, 12-core limit): idle 1.21 cores (heap 0.43–1.12 GB), warm-up 7.18 cores (heap 0.68–1.53 GB), rating **11.43 cores** (heap 3.08–11.94 GB, 18 GC pauses / 2.31 s), drain **1.49 cores** (heap 5.27–14.17 GB, 32 GC pauses / 4.70 s), after 1.14 cores (heap 9.60–10.56 GB). Peaks: heap `14,165 MB`, non-heap `368 MB`, live threads `1,270` (down from `1,630–1,637` at c20). `kubectl top` peaks: worker `9.83 cores` / `15,383 MiB`, loadgen `1.89 cores`, ClickHouse `0.61 cores`, Kafka `0.47 cores`, Redis primaries `0.06–0.14 cores`.
- Notes: New prepaid RATING high (`91,285 events/s`), beating both `c20 / drain 4` (`72.8k–82.3k`) and `c20 / drain 2` (`90.9k`). TOTAL remains Postgres-bound (`walletlineitem__m` inserts).

## Run 18: 100k rps x 20s prepaid, **2 workers × `KAFKA_CONCURRENCY=10`** (20 total), 6 shards, 48 buckets (completed)

- Date/time (UTC): 2026-12-22 06:17–06:25 (preflight 06:20:17; freeze 06:21:31; resume 06:21:53; journal drained 06:24:37)
- Change vs Run 17: scaled `mpilot-worker` to **2 replicas** (patched `hpa/mpilot-worker` `minReplicas: 2, maxReplicas: 2`) on 2 separate nodes (`ip-10-3-43-213` and `ip-10-3-22-41`), `KAFKA_CONCURRENCY=10` per pod (20 total, exact 5 partitions/consumer), `targets.dev.100k-c20.txt`. Default drain concurrency (4 per pod = 8 total).
- Clear done: ClickHouse `rated_event` / `usage_event` truncated to 0 [x] | `billing_pipeline_error__m` 0, `walletlineitem__m` TRUNCATE CASCADE 0, 86 `LT-Prepaid-%` wallets reset to `1,000,000` [x] | Kafka 9 tenant topics truncated (`start == end`), `m360-balance-engine` reset to latest [x] | Redis tenant `mpilot:rcounter:*` unlinked on 6 masters, 0 remaining [x] | `86` `aw:*` keys verified after reseed.
- Command: `RPS=100000 DURATION=20s WARMUP=5s WARMUP_RPS=10000 TARGETS_FILE=targets.dev.100k-c20.txt JOURNALS=rated_batch_event,rated_batch_line_item ./run-first-poll-rating.sh`
- Produced / failed / rated / errors / duplicates: `2,008,261` / `0` / `2,008,261` / `0` / `0` (502 batches, 2 pods, 20 threads).
- Stored: `usage_event` `2,061,097` (2,008,261 timed + 52,836 warm-up), `rated_event` `4,122,194` (exact 2×), `walletlineitem__m` `4,122,194` (exact 2×), `billing_pipeline_error__m` `0`, `86` wallets debited (total `15,664.34`).

| Metric | Run 18 (2w × c10) | Run 17 (1w × c15) | Delta |
|---|---:|---:|---:|
| RATING elapsed | **14.56 s** | 22.01 s | -33.8% |
| **RATING THROUGHPUT** | **137,973 events/s** | 91,285 events/s | **+51.1%** |
| Drain tail after last poll | 148.53 s | 180.63 s | -17.8% |
| TOTAL elapsed | 163.09 s | 202.64 s | -19.5% |
| **TOTAL THROUGHPUT** | **12,314 events/s** | 9,916 events/s | **+24.2%** |
| Busy split (loop / Redis debit / journal + balance) | 89.6 / 2.9 / 0.4 % | 93.5 / 1.3 / 0.2 % | — |

- CPU & memory: pod 0 JVM averaged `8.02 / 12` cores during rating (heap `1.97–7.54 GB`, 15 GC pauses / `0.97 s`) and `0.94` cores during drain (heap `3.82–11.16 GB`). `kubectl top` peaks: `mpilot-worker-mm64t` `8.27 cores / 14,790 MiB`, `mpilot-worker-nswbt` `8.62 cores / 16,789 MiB`, ClickHouse `0.78 cores`, Kafka `0.96 cores`, Redis primaries `0.10–0.14 cores`.
- Notes: First prepaid run to exceed **100k events/s RATING** (`138.0k events/s`) with CPU headroom still left on both pods (`~8.0–8.6 / 12 cores`). TOTAL (`12.3k`) remains Postgres-bound on `walletlineitem__m`.

## Run 19: 100k rps x 20s postpaid, **2 workers × `KAFKA_CONCURRENCY=10`** (20 total), 6 shards, 48 buckets (completed)

- Date/time (UTC): 2026-12-22 06:31–06:33 (preflight 06:31:01; freeze 06:32:12; resume 06:32:33; journal drained 06:32:47)
- Change vs Run 16: scaled `mpilot-worker` to **2 replicas** on 2 separate nodes (`ip-10-3-43-213` and `ip-10-3-30-255`), `KAFKA_CONCURRENCY=10` per pod (20 total, exact 5 partitions/consumer), `targets.dev.100k-c20.txt`.
- Clear done: ClickHouse `rated_event` / `usage_event` truncated to 0 [x] | 86 `LT-Prepaid-%` accounts switched to `is_prepaid = FALSE`, wallets `is_active = FALSE` [x] | `billing_pipeline_error__m` 0, `walletlineitem__m` 0 [x] | Kafka 9 tenant topics truncated (`start == end`), `m360-balance-engine` reset to latest [x] | Redis tenant `mpilot:rcounter:*`, `ratingAccount::<tenant>:*`, `ratingAccountExternalId::<tenant>:*` unlinked on 6 masters, 0 remaining [x] | `0` `aw:*` keys verified after reseed.
- Command: `RPS=100000 DURATION=20s WARMUP=5s WARMUP_RPS=10000 TARGETS_FILE=targets.dev.100k-c20.txt JOURNALS=rated_batch_event ./run-first-poll-rating.sh`
- Produced / failed / rated / errors / duplicates: `2,007,112` / `0` / `2,007,112` / `0` / `0` (511 batches, 2 pods, 20 threads).
- Stored: `usage_event` `2,058,658` (2,007,112 timed + 51,546 warm-up), `rated_event` `4,117,316` (exact 2×), `billing_pipeline_error__m` `0`, `walletlineitem__m` `0`.

| Metric | Run 19 (2w × c10) | Run 16 (1w × c15) | Delta |
|---|---:|---:|---:|
| RATING elapsed | **12.52 s** | 19.15 s | -34.6% |
| **RATING THROUGHPUT** | **160,315 events/s** | 104,883 events/s | **+52.9%** |
| Drain tail after last poll | **0.30 s** | 0.14 s | — |
| TOTAL elapsed | **12.82 s** | 19.29 s | -33.5% |
| **TOTAL THROUGHPUT** | **156,584 events/s** | 104,097 events/s | **+50.4%** |
| Busy split (loop / Redis debit / journal + balance) | 94.7 / 2.6 / 0.2 % | 96.2 / 1.2 / 0.2 % | — |

- CPU & memory: pod 0 JVM averaged `9.08 / 12` cores during rating (heap `1.48–3.93 GB`, 14 GC pauses / `0.52 s`). `kubectl top` peaks: `mpilot-worker-6bm9b` `4.40 cores / 2,256 MiB`, `mpilot-worker-gcv9f` `3.26 cores / 8,129 MiB` (15 s metrics-server window shorter than the 12.5 s burst), ClickHouse `0.40 cores`, Kafka `0.84 cores`, Redis primaries `0.10–0.14 cores`.
- Notes: **160.3k RATING / 156.6k TOTAL** on 2 workers with ~3 cores of CPU headroom still left per pod (`9.08 / 12`).

## Run 20: 100k rps x 20s postpaid, **2 workers × `KAFKA_CONCURRENCY=14`** (28 total), 6 shards, 48 buckets (completed)

- Date/time (UTC): 2026-12-22 06:47–06:50 (preflight 06:47:47; freeze 06:48:58; resume 06:49:19; journal drained 06:49:34)
- Change vs Run 19: `KAFKA_CONCURRENCY=14` per pod (28 total), using newly generated `targets.dev.100k-c28.txt` (1,680 entries, weight 60 per consumer under RangeAssignor: 16×4 + 12×3 partitions). 2 pods on separate nodes (`ip-10-3-33-129` and `ip-10-3-43-213`).
- Clear done: ClickHouse `rated_event` / `usage_event` truncated to 0 [x] | `billing_pipeline_error__m` 0, `walletlineitem__m` 0 [x] | Kafka 9 tenant topics truncated (`start == end`), `m360-balance-engine` reset to latest [x] | Redis tenant `mpilot:rcounter:*` unlinked on 6 masters, 0 remaining [x].
- Command: `RPS=100000 DURATION=20s WARMUP=5s WARMUP_RPS=10000 TARGETS_FILE=targets.dev.100k-c28.txt JOURNALS=rated_batch_event ./run-first-poll-rating.sh`
- Produced / failed / rated / errors / duplicates: `2,008,406` / `0` / `2,008,406` / `0` / `0` (435 batches, 2 pods, 28 threads).
- Stored: `usage_event` `2,060,131` (2,008,406 timed + 51,725 warm-up), `rated_event` `4,120,262` (exact 2×), `billing_pipeline_error__m` `0`, `walletlineitem__m` `0`.

| Metric | Run 20 (2w × c14) | Run 19 (2w × c10) | Delta |
|---|---:|---:|---:|
| RATING elapsed | 13.86 s | **12.52 s** | +10.7% |
| **RATING THROUGHPUT** | **144,946 events/s** | **160,315 events/s** | **-9.6%** |
| Drain tail after last poll | 0.31 s | 0.30 s | — |
| TOTAL elapsed | 14.17 s | **12.82 s** | +10.5% |
| **TOTAL THROUGHPUT** | **141,786 events/s** | **156,584 events/s** | **-9.5%** |

- CPU & memory: pod 0 JVM averaged `8.97 / 12` cores during rating (heap `1.88–7.69 GB`, 12 GC pauses / `0.72 s`), vs `9.08` cores and `1.48–3.93 GB` heap at `2w × c10`. Higher thread count doubled peak heap without increasing CPU utilization or throughput.

## Run 21: 100k rps x 20s prepaid, **2 workers × `KAFKA_CONCURRENCY=14`** (28 total), 6 shards, 48 buckets (completed)

- Date/time (UTC): 2026-12-22 06:55–07:01 (preflight 06:55:54; freeze 06:57:07; resume 06:57:28; journal drained 07:00:51)
- Change vs Run 18: `KAFKA_CONCURRENCY=14` per pod (28 total), using `targets.dev.100k-c28.txt`. 2 pods on separate nodes (`ip-10-3-43-213` and `ip-10-3-36-67`).
- Clear done: ClickHouse `rated_event` / `usage_event` truncated to 0 [x] | 86 `LT-Prepaid-%` accounts switched to `is_prepaid = TRUE`, 86 wallets reactivated and reset to `1,000,000` [x] | `billing_pipeline_error__m` 0, `walletlineitem__m` TRUNCATE CASCADE 0 [x] | Kafka 9 tenant topics truncated (`start == end`), `m360-balance-engine` reset to latest [x] | Redis tenant `mpilot:rcounter:*`, `ratingAccount::<tenant>:*`, `ratingAccountExternalId::<tenant>:*` unlinked on 6 masters, 0 remaining [x] | `86` `aw:*` keys verified after reseed.
- Command: `RPS=100000 DURATION=20s WARMUP=5s WARMUP_RPS=10000 TARGETS_FILE=targets.dev.100k-c28.txt JOURNALS=rated_batch_event,rated_batch_line_item ./run-first-poll-rating.sh`
- Produced / failed / rated / errors / duplicates: `2,008,103` / `0` / `2,008,103` / `0` / `0` (435 batches, 2 pods, 28 threads).
- Stored: `usage_event` `2,060,030` (2,008,103 timed + 51,927 warm-up), `rated_event` `4,120,060` (exact 2×), `walletlineitem__m` `4,120,060` (exact 2×), `billing_pipeline_error__m` `0`, `86` wallets debited (total `15,656.23`).

| Metric | Run 21 (2w × c14) | Run 18 (2w × c10) | Delta |
|---|---:|---:|---:|
| RATING elapsed | 15.89 s | **14.56 s** | +9.1% |
| **RATING THROUGHPUT** | **126,344 events/s** | **137,973 events/s** | **-8.4%** |
| Drain tail after last poll | 185.88 s | **148.53 s** | +25.1% |
| TOTAL elapsed | 201.78 s | **163.09 s** | +23.7% |
| **TOTAL THROUGHPUT** | **9,952 events/s** | **12,314 events/s** | **-19.2%** |

- CPU & memory: pod 0 JVM averaged `9.45 / 12` cores during rating (heap `1.63–8.58 GB`, 18 GC pauses / `1.71 s`) and `1.06` cores during drain (heap `4.78–12.73 GB`). Across both postpaid and prepaid, `2w × c10` (20 total, exact 5 partitions/consumer) outperformed `2w × c14` (28 total) with lower heap and less GC.

## Run 22: 100k rps x 20s prepaid, **windowed wallet line items**, 2 workers × `KAFKA_CONCURRENCY=10`, 6 shards, 48 buckets (completed)

- Date/time (UTC): 2026-12-22 13:02:35 to 13:03:37 (freeze 13:02:55; resume 13:03:16; journals drained 13:03:37)
- Change vs Run 18: image `alpha-51058654828-1-5e41f24cf7...`, line-item mode `windowed` (default), window 10 s, window batch 1000. Drain concurrency 4 (default).
- Infra: the deploy had reset the worker to 1 replica, HPA 1/1 and `KAFKA_CONCURRENCY=20`; set back to 2 replicas, HPA 2/2 and 10. Pods on `ip-10-3-43-213` and `ip-10-3-22-156`. Window columns present in Postgres and ClickHouse.
- Clear done: ClickHouse, `billing_pipeline_error__m`, `walletlineitem__m`, Kafka (9 topics), tenant Redis keys and account caches [x] | 86 accounts prepaid, 86 wallets at `1,000,000`, 86 `aw:*` keys [x]
- Command: `RPS=100000 DURATION=20s WARMUP=5s WARMUP_RPS=10000 TARGETS_FILE=targets.dev.100k-c20.txt JOURNALS=rated_batch_event,rated_batch_line_item ./run-first-poll-rating.sh`
- Produced / failed / rated / errors / duplicates: `2,007,727` / `0` / `2,007,727` / `0` / `0` (494 batches, 2 pods, 20 threads). Dead journal entries 0.

| Metric | Run 22 (windowed) | Run 18 (per debit) | Delta |
|---|---:|---:|---:|
| RATING elapsed | 14.15 s | 14.56 s | -2.8% |
| **RATING THROUGHPUT** | **141,854 events/s** | 137,973 events/s | +2.8% (noise) |
| Drain tail after last poll | **6.22 s** | 148.53 s | -95.8% |
| TOTAL elapsed | **20.37 s** | 163.09 s | -87.5% |
| **TOTAL THROUGHPUT** | **98,553 events/s** | 12,314 events/s | **8.0×** |

- Stored: `usage_event` 2,059,180 (2,007,727 timed + 51,453 warm-up), `rated_event` 4,118,360 (exact 2×), `walletlineitem__m` 318 rows whose `debit_count` sums to 4,118,360 (largest 66,926).
- Balance checks, all 86 wallets: line-item total = ClickHouse total = wallet debit = `15,649.768`; last ClickHouse `closing_balance` = `wallet__m.balance`; no gaps in the opening/closing chain; no debit missing the new columns.
- The drain tail depends on where the 10 s windows fall when rating ends, so it can range up to about 10 s. TOTAL will vary by run for that reason.
- CPU & memory (one pod's JVM): baseline 1.04 cores; rating 9.30 / 12 cores, heap 0.84 to 5.2 GB, 25 GC pauses / 1.01 s; drain 1.26 cores. Redis, sum of `redis-0..5` used_memory: 31 MB baseline, 752 MB peak, 31 MB at the end. Claim latency was not captured.

## Run 23: 100k rps x 20s postpaid, same build as Run 22, 2 workers × `KAFKA_CONCURRENCY=10`, 6 shards, 48 buckets (completed)

- Date/time (UTC): 2026-12-22 13:11:54 to 13:12:40 (freeze 13:12:05; resume 13:12:26; journal drained 13:12:40)
- Change vs Run 19: image only. Pods on `ip-10-3-43-213` and `ip-10-3-39-59`.
- Clear done: same as Run 22 [x] | accounts postpaid, wallets inactive at `1,000,000`, 0 `aw:*` keys [x]
- Command: as Run 22 with `JOURNALS=rated_batch_event`
- Produced / failed / rated / errors / duplicates: `2,007,177` / `0` / `2,007,177` / `0` / `0` (503 batches, 2 pods, 20 threads). Dead journal entries 0.

| Metric | Run 23 | Run 19 | Delta |
|---|---:|---:|---:|
| RATING elapsed | 12.66 s | 12.52 s | +1.1% |
| **RATING THROUGHPUT** | **158,557 events/s** | 160,315 events/s | -1.1% (noise) |
| Drain tail after last poll | 0.31 s | 0.30 s | same |
| **TOTAL THROUGHPUT** | **154,728 events/s** | 156,584 events/s | -1.2% (noise) |

- Stored: `usage_event` 2,059,223 (2,007,177 timed + 52,046 warm-up), `rated_event` 4,118,446 (exact 2×), 0 wallet debits, `walletlineitem__m` 0, `billing_pipeline_error__m` 0, all 86 wallets unchanged.
- CPU & memory (one pod's JVM): baseline about 1.0 core; rating 9.1 / 12 cores, heap 0.96 to 6.1 GB, 14 GC pauses / 0.71 s. Redis peak 189 MB, 32 MB at the end.

## Run 24: **1-hour prepaid stress**, 20 s backlog then live 100k rps for 3,600 s, 2 workers × `KAFKA_CONCURRENCY=10`, 6 shards, 48 buckets (completed)

- Date/time (UTC): 2026-12-22 13:57:12 to 14:58:08 (freeze 13:57:33; resume 13:57:54; live load 13:57:58 to 14:58:01; journals drained 14:58:08)
- Setup: same image and settings as Run 22. Full clear done [x]. ClickHouse `rated_transaction` and `rated_transaction_dimension` (790 M / 787 M `loadgen-txn-*` rows from 2026-12-10) truncated first; free disk went from 70 to 145 GiB.
- Runner: a temporary copy of `run-first-poll-rating.sh` that starts a detached live producer after the resume, with a guard that stops the load when a store nears its limit. The guard never fired.
- Produced: backlog 2,007,656 + live 360,748,988, failed 0. Live average 100,208 events/s. Kafka total with 51,833 warm-up events: 362,808,477.
- Stored: `rated_event` 725,616,954 (exact 2×). `walletlineitem__m` 40,261 rows (18 MB), `debit_count` sum 725,616,954. `billing_pipeline_error__m` 0. Dead journal entries 0.
- Balances, all 86 wallets: line items = ClickHouse debits = wallet debits = `2,757,344.4252`; last `closing_balance` = `wallet__m.balance`. Lowest balance 954,044.
- Rating lag after the backlog cleared: average 10,493, max 19,614. Pending journal entries: max 19,179. Journals drained 7 s after the load ended.
- Restarts: 0 for workers, Redis, Kafka and ClickHouse.
- **Finding: `usage_event` ingest did not keep up.** Group `m360-usage-ingest` wrote 93k to 95k rows/s, so its delay grew all hour (max 655 s). It caught up at 15:06:25, 8 min 24 s after the load ended, with all 362,808,477 rows and none lost. Cause: each of the 20 ingest consumers polls at most 5,000 records and then pauses 1 s (`IDLE_BETWEEN_POLLS_MS`), so about 5,000 per 1.07 s each. Every insert in the run was a full 5,000 rows, and ClickHouse neither delayed nor rejected any. Kafka CPU was not the cause.
- ClickHouse memory: the container figure below includes file cache; ClickHouse's own tracked memory peaked at 9.2 GiB.

| Steady state (14:00 to 14:58) | CPU average (limit) | Memory |
|---|---:|---:|
| Worker 1 / 2 | 5.43 / 5.62 cores (12) | about 7.2 to 7.9 GiB at the end (32), max 12.5 |
| Kafka | **2.00 cores (2), at the limit all hour** | 2.6 GiB (3) |
| ClickHouse | 3.14 cores (8), max 4.12 | **max 14.6 GiB (16)** |
| Redis primaries | at most 0.37 cores (2) | max 137 MB sampled on one node (4 GiB), 0 evictions |

- Worker heap: the lowest value per 10 minutes rose from 0.93 to 1.58 GB; not proof of a leak, but worth checking in a longer run. GC pauses 43.5 s in 3,473 s (1.3%).
- Disk: ClickHouse free 145 to 45.6 GiB, including merged parts it keeps for 8 minutes. Kafka free 374.7 to 324.2 GiB.
- Errors in the worker log during the load: only `ReferralCreditExpiryJob` (`appliedreferral__m` missing in three other tenants). One `ChargeJournalDrainer` Redis timeout and one JobRunr timeout came from the freeze.

---

## Template for the next run

```
## Run N: <purpose>

- Date/time (UTC):
- Clear done: ClickHouse rated_event / usage_event [ ] | billing_pipeline_error__m [ ] | Kafka topics [ ]
- Worker image / replicas / config changes:
- Command (rps, duration, targets file, dimensions file):
- Produced / failed produces:
- Produce window and achieved rps:
- Rating lag 0 at / rating drain seconds / events per second:
- Rated rows by service, rated amount:
- Pipeline errors:
- Wallet or budget updates (or why not):
- Redis peak memory:
- Result and notes:
```
