# MPilot Governance Redis Cache

MPilot owns Gateway governance configuration. It writes changed governance
entities to the shared Redis namespace and, only after its database transaction
commits, publishes a tenant version event on
`mpilot:ai-gateway:governance:changed`.

Gateway lookup order is:

1. bounded, per-process LRU snapshot;
2. Redis entity hashes for the tenant;
3. tenant Postgres only when a tenant has no Redis namespace yet.

A notification refreshes the tenant's warm in-memory store from Redis. Every
`tenant_store.refresh_interval_seconds` (default 10s) the Gateway also compares
each warm tenant's applied version with Redis in one `MGET` and refreshes any
tenant that is behind, so a notification lost during a reconnect or failover is
applied within one interval. A snapshot whose version is already applied is not
rebuilt.

Redis does not carry user org-unit mappings, org/org-unit/user allowed-model
configs and provider access, or billing alert thresholds. Those are read from
the tenant database whenever a new Redis version is applied.

Rate-limit counters are owned by each Gateway process and carried across Redis
refreshes; Redis values never overwrite them.

Budget spend (`BudgetUsage.current_usage`) and wallet balances are live values in Redis.
MPilot rating moves them under `mpilot:rcounter:{<tenant_id>}:` and, with more than one bucket,
`mpilot:rcounter:{<tenant_id>:<b>}:` (see GOVERNANCE_REDIS_HANDOFF.md, "Redis balances"),
Postgres follows through the balance engine, and after each batch commits MPilot copies the
changed `balance`, `reserved_balance`, `available_balance`, `current_usage` and `last_reset`
fields into the governance envelopes and bumps the version, at most once per tenant per second.
Gateways that read live amounts do not need that copy: once all of them do, set
`APP_RATING_REDIS_COUNTER_PUBLISH_AMOUNTS_TO_GATEWAY=false` in MPilot. The
periodic Postgres spend read-back (`tenant_store.refresh_interval_seconds`) stays only for tenants
that MPilot has not moved to Redis balances. A tenant is on Redis balances when
`<balance key prefix>:{<tenant_id>}:seeded` exists (prefix: `governance_cache.balance_key_prefix`
on the Go side, default `mpilot:rcounter`). For such a tenant the Gateway does not read budget usages
from Postgres at all and does not persist budget period resets; MPilot rating owns both.

### Amount checks

For a tenant on Redis balances every request is checked against the amounts in Redis, not against the
in-memory copy. Governance reads all budgets that apply to the request and the prepaid wallet in one pipeline
(`cur`, `ps` of `b:<id>`; `bal`, `res` of `w:<id>`), before each attempt. Limits, soft-limit flags and account
links still come from the in-memory configuration. Routing rules that test `budget_used` and the billing alert
scan read the same live amounts.

- **Redis is unreachable** (no connection, no answer within 250 ms, or a server that is loading, failing over or
  full): the request passes without an amount check, whatever `fail_closed` says. Access, model and rate-limit
  checks still apply. Usage is published to Kafka as usual, and the request is also stored with its usage in the
  tenant's `billing_pipeline_error__m` table (`error_type = 'BalanceUnchecked'`, `status = 'UNCHECKED'`).
  Those rows are a record, not a queue: the usage is rated from Kafka. An alert scan is left to the next minute.
- **Redis answers with an error**, for example a missing ACL rule: the last loaded amounts are checked and the
  error is logged.
- **The amount is not in Redis** (a budget without a scoped account, or keys being moved to another
  `bucket-count`): the last loaded amount is checked.

A tenant whose amounts are owned by Postgres is always checked against the last loaded amounts.

### Budget holds

With `balance_redis` configured, the `billing-reservation` plugin also holds the estimated cost of a request on
every hard-limited budget it counts toward, for prepaid and postpaid accounts. A request is refused with
`402 budget_exceeded` when spend, holds of other requests and its own estimate exceed the limit, so parallel requests
cannot pass a limit together. The hold is placed directly in Redis (`budget-holds.lua`, a copy of MPilot's file)
under the request id. MPilot rating drops it in the same step that adds the real cost. A request that fails without
usage releases it at once, and any other hold lapses after `hold_ttl_seconds`, for example when the usage costs
nothing. A fallback attempt keeps, replaces or drops the hold of the attempt before it.

MPilot must run a release that knows budget holds before the gateway places them. An older rating leaves every hold
in place until it expires, which blocks budgets too early.

### Wallet holds

The `billing-reservation` plugin reserves and releases wallet holds directly in that Redis when
`balance_redis` is configured (`address`, `username`, `password`, `database`, `tls`, `key_prefix`,
`bucket_count`, `cluster`, `publish_timeout_ms`). It publishes the matching balance update to `m360.balance.update_<tenant>`
(`KAFKA_BALANCE_UPDATE_TOPIC_PREFIX`, the same variable MPilot reads; the older `KAFKA_BALANCE_TOPIC_PREFIX`
still works when it is unset) so Postgres follows, and falls back to the wallet-hold API for
tenants that are not seeded for the configured `bucket_count`. MPilot writes the bucket count as the
value of `{<tenant_id>}:seeded` and of every `{<tenant_id>:<b>}:seeded`; the reserve and release script
checks the marker of the bucket it writes. While MPilot moves a wallet to another bucket the script answers
`WALLET_MOVING`, and the plugin retries until its `timeout_ms`.

When Kafka does not take a hold update, the hold stands and the request passes: Redis enforces the balance. The
update waits in the hash `<key_prefix>:{<tenant_id>}:ho`, and MPilot's worker sends it later. For 5 seconds after a
failure the next updates of that tenant go straight to the hash, so an outage does not slow every request. Only when
Redis cannot keep the update either is the hold given up and `fail_closed` applies. MPilot must run a release with
`WalletHoldOutbox` first; without it, Postgres does not learn of these holds.

Usage that Kafka does not take is kept in the memory of the gateway instance that served the request and tried again
every 5 seconds until Kafka takes it. While a tenant has usage waiting, its new usage joins it. MPilot rates each
`externalTransactionId` once, so an event that is sent twice is charged once. Nothing is written to MPilot, so usage
is lost, and never billed, when:

- the instance crashes or is killed while usage waits. A normal shutdown tries once more for 10 seconds, then logs how
  many events are lost;
- more than 256 MiB waits in one instance, roughly 300,000 requests. Each event lost this way is logged.

Each hold goes on the wallet rating will debit: governance resolves the leaf billing account of the request's
organization and that account's wallet for the model's service, or its wallet without a service. Requests of a
postpaid account take no hold. `tenant_funding` is used only when the governance plugin is not loaded.

Usage that costs more than its hold is debited in full, so a wallet can go below zero (the estimate uses
catalog prices, not the customer's rate card). `allow_overage: false` makes rating reject such usage instead;
the request is then not debited.

Configuration lives at `tenant_store.governance_cache`:

```json
{
  "enabled": true,
  "address": "${AI_GATEWAY_REDIS_ADDRESS}",
  "password": "${AI_GATEWAY_REDIS_PASSWORD}",
  "tls": true,
  "key_prefix": "mpilot:ai-gateway:governance",
  "channel": "mpilot:ai-gateway:governance:changed",
  "lru_capacity": 2000,
  "lru_ttl_seconds": 300
}
```

### Redis Cluster

MPilot writes one tenant's governance keys in a single Lua script, so on a Redis Cluster they must
share a hash slot. Both services always wrap the tenant id in `{}`, on every Redis topology, and there
is no setting for it: `<prefix>:tenant:{<tenant_id>}:version`, `...:entities:<kind>` and so on.

`"cluster": true` connects the Gateway with a cluster client. `address` is then the comma separated
seed nodes, for example `"redis-0:6379,redis-1:6379,redis-2:6379"`; `database` is ignored.

An MPilot that still writes the plain names (`<prefix>:tenant:<tenant_id>:...`) does not work with this
Gateway, so deploy the matching MPilot release together with it. After the key names change, a tenant
reads as not seeded until MPilot reseeds it, and the gateway uses its Postgres fallback meanwhile.

`bucket_count` defaults to 48 in the gateway, as `app.rating.redis-counter.bucket-count` does in MPilot.
If MPilot uses another value, set the same one (1 for unbucketed) under `billing_reservation.balance_redis` so
wallet holds route to `{<tenant_id>:<b>}` alongside MPilot's rating debits; the governance plugin's
live-balance check (`<balance_key_prefix>:{<tenant_id>}:seeded`) stays unchanged.

Use a Redis ACL scoped to the configured key prefix and channel, plus read access to
`<balance_key_prefix>:*`. MPilot writes the live amounts and their `seeded` markers to the same Redis as the governance keys, and
the gateway does not apply a tenant's Redis snapshot while it cannot read the marker. `balance_redis` needs read
and write access to `<key_prefix>:*`. Redis data can
contain provider and virtual-key configuration; do not expose it through logs,
metrics, or general-purpose Redis clients.

The old fixed governance database refresh is disabled when this cache is
enabled. The rate-limit dump/reset worker remains active because it persists
locally accumulated request counters.
