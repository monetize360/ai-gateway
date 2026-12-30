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
When a Redis version is applied, spend and balances are taken from the Redis envelope. The
periodic Postgres spend read-back (`tenant_store.refresh_interval_seconds`) stays only for tenants
that MPilot has not moved to Redis balances. A tenant is on Redis balances when
`<balance key prefix>:{<tenant_id>}:seeded` exists (prefix: `governance_cache.balance_key_prefix`
on the Go side, default `mpilot:rcounter`). For such a tenant the Gateway does not read budget usages
from Postgres at all and does not persist budget period resets; MPilot rating owns both.

The `billing-reservation` plugin reserves and releases wallet holds directly in that Redis when
`balance_redis` is configured (`address`, `username`, `password`, `database`, `tls`, `key_prefix`,
`bucket_count`, `cluster`, `publish_timeout_ms`). It publishes the matching balance update to `m360.balance.update_<tenant>`
(`KAFKA_BALANCE_UPDATE_TOPIC_PREFIX`, the same variable MPilot reads; the older `KAFKA_BALANCE_TOPIC_PREFIX`
still works when it is unset) so Postgres follows, and falls back to the wallet-hold API for
tenants that are not seeded for the configured `bucket_count`. MPilot writes the bucket count as the
value of `{<tenant_id>}:seeded` and of every `{<tenant_id>:<b>}:seeded`; the reserve and release script
checks the marker of the bucket it writes. While MPilot moves a wallet to another bucket the script answers
`WALLET_MOVING`, and the plugin retries until its `timeout_ms`.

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
`<balance_key_prefix>:*:seeded`. MPilot writes that marker to the same Redis as the governance keys, and
the gateway does not apply a tenant's Redis snapshot while it cannot read it. `balance_redis` needs read
and write access to `<key_prefix>:*`. Redis data can
contain provider and virtual-key configuration; do not expose it through logs,
metrics, or general-purpose Redis clients.

The old fixed governance database refresh is disabled when this cache is
enabled. The rate-limit dump/reset worker remains active because it persists
locally accumulated request counters.
