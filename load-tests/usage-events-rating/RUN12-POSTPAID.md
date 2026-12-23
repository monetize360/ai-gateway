# Postpaid load report — Run 12

100k rps offered for 20 s, first-poll rating, one worker pod, 6-shard Redis Cluster.

## Setup

| Item | Value |
|---|---|
| When (UTC) | 2026-12-19 14:36–14:37 |
| Environment | dev, tenant `7dc47c63-0083-4974-9415-77c018fb3df1` |
| Offer | 100,000 rps × 20 s, warm worker, frozen while the load was produced |
| Produced | 2,006,946 events, 0 produce failures |
| Accounts | 86 postpaid accounts (`is_prepaid = false`, wallets inactive), Redis reseeded |
| Worker | 1 pod, 20 rating threads |
| Redis | 6 primaries + 6 replicas, 4 GB maxmemory, 2 cores each, 32 buckets |
| Sink timed | `rated_event` journal |

Cleared before the run: ClickHouse `rated_event` and `usage_event`, Postgres `billing_pipeline_error__m`, rating-group backlog.

## Result

| | |
|---|---|
| Rated / errors / duplicates | 2,006,946 / 0 / 0 |
| Batches | 498 |
| First poll | 2026-12-19T14:36:45.903Z (+0.94 s after resume) |
| Last poll | 2026-12-19T14:37:06.159Z |
| Rating lag 0 | 2026-12-19T14:37:06.179Z |
| Journal drained | 2026-12-19T14:37:35.356Z |
| **Rating throughput** | **99,081 events/s** over 20.26 s |
| Drain tail after the last poll | 29.20 s |

Every produced event was rated. Pipeline errors were 0. One worker pod rated the offered 100k rps.

## Where the rating threads spent time

Busy time across the 20 threads was 379.9 s over the 20.26 s rating window (about 19 of 20 threads busy).

| Slice | Share |
|---|---|
| Rating loop | 47.4% |
| Redis debit wait | 2.9% |
| Journal enqueue and balance publish | 48.3% |

Postpaid charges do not debit a wallet, so the Redis debit script returns quickly (2.9%). After rating, each charge is pushed into the Redis rated-event journal (`enqueueIfAbsent`) and a drainer later inserts it into ClickHouse. That enqueue is 48.3% of rating time.

## Drain

The rated-event journal still held **4,013,892** pending entries when rating finished. It reached 0 at 14:37:35, 29.20 s later.

## What stops 100k rps on this path

Rating already holds the offered rate: **99,081 events/s**.

The gap is after rating. Charges that never touched a wallet still go through the Redis journal and then to ClickHouse, which costs 48.3% of rating time and a 29 s drain tail.
