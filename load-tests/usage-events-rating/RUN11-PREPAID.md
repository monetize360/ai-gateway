# Prepaid load report — Run 11

100k rps offered for 20 s, first-poll rating, one worker pod, 6-shard Redis Cluster.

## Setup

| Item | Value |
|---|---|
| When (UTC) | 2026-12-19 14:19–14:25 |
| Environment | dev, tenant `7dc47c63-0083-4974-9415-77c018fb3df1` |
| Offer | 100,000 rps × 20 s, warm worker, frozen while the load was produced |
| Produced | 2,006,896 events, 0 produce failures |
| Accounts | 86 prepaid accounts, active wallets, balance reset to 1,000,000 |
| Worker | 1 pod, 20 rating threads |
| Redis | 6 primaries + 6 replicas, 4 GB maxmemory, 2 cores each, 32 buckets |
| Sinks timed | `rated_event` and `wallet_line_item` journals |

Cleared before the run: ClickHouse `rated_event` and `usage_event`, Postgres `billing_pipeline_error__m`, rating-group backlog.

## Result

| | |
|---|---|
| Rated / errors / duplicates | 2,006,896 / 0 / 0 |
| Batches | 441 |
| First poll | 2026-12-19T14:20:00.248Z (+1.01 s after resume) |
| Last poll | 2026-12-19T14:20:38.775Z |
| Rating lag 0 | 2026-12-19T14:20:38.820Z |
| Journal drained | 2026-12-19T14:25:02.856Z |
| **Rating throughput** | **52,090 events/s** over 38.53 s |
| Drain tail after the last poll | 264.08 s |

Every produced event was rated. Pipeline errors were 0.

## Where the rating threads spent time

Busy time across the 20 threads was 695.5 s over the 38.53 s rating window (about 18 of 20 threads busy).

| Slice | Share |
|---|---|
| Rating loop | 27.6% |
| Redis debit wait | 71.1% |
| Journal enqueue and balance publish | 0.0% |

The debit wait is the Lua script. For each prepaid charge it writes a wallet line item hash (`wli:`) and a rated-event hash (`rev:`) in the same script that updates the wallet balance. Publish time is 0% because those writes already happened inside the debit.

## Drain

Right after rating finished, the two journals still held **7,252,238** pending entries. They reached 0 at 14:25:02, 264 s later. Wallet line items are written to Postgres through `mDataService.batchCreateMData`. That drain, not the wallet balance update, sets the length of the tail.

## What stops 100k rps on this path

1. **Rating (52k of 100k).** 71% of thread time is inside the Redis debit script, on the per-charge journal hashes.
2. **Drain tail (264 s).** The Postgres wallet-line-item drain cannot keep up with the journal the debit script writes.

The wallet balance itself is updated once per dirty wallet per chunk. It is not a per-event Redis write.
