# Operations

Running sharded counters in production: choosing a shard count, reading the telemetry, and knowing
what degrades when something breaks.

## Choosing a shard count

The useful heuristic is **roughly the number of concurrent writer processes**, not the request rate.

With instance-affinity selection (the default) each process owns one shard per counter, so shards
beyond the process count sit permanently at zero — costing read time and storage while absorbing no
contention. Shards below the process count mean processes share records and contend.

| Situation | Starting point |
| --- | --- |
| Single instance | 1–4 |
| Small service, 3–10 replicas | 16 (the default) |
| Large fleet, dozens of writers | 64–128 |
| Serverless, many short-lived workers | 32–64 with `Random` selection |

Start at the default and let adaptive sharding (ADR-0009) widen counters that actually contend.
Over-provisioning shards is the more common mistake: it looks free and it is not, because every
read pays for it.

### The two layout regimes

| Shape of your workload | `PartitionMode` | Why |
| --- | --- | --- |
| A few very hot counters | `Spread` (default) | Writes must escape the per-partition ceiling |
| Many warm counters | `Colocated` | Reads stay single-partition; batches can use transactions |

The mode is fixed per deployment. Changing it changes the physical key layout, so existing records
become unreadable under the new mode — a migration, not a config flip.

## Telemetry

Meter and activity source are both named `ShardedCounters`. Register them in the host's
OpenTelemetry configuration.

### The metric that tells you whether sharding is working

`shardedcounters.store.request_charge` — provider request units per operation. If sharding is
working, per-operation cost stays flat as write volume rises. If it is climbing, writes are
concentrating.

### What to alert on

| Signal | Meaning | Action |
| --- | --- | --- |
| `shard.conflicts` rising | Writers contending | Usually self-correcting via adaptive growth; if not, raise the shard count |
| `shard.sheds` non-zero and sustained | Contention bad enough to reroute writes | Shard count is too low for the writer count |
| `shard.growth` repeatedly firing | A counter keeps widening | Check whether it is approaching `MaxShardCount` |
| `cache.failures` non-zero | The cache is failing open | **Investigate.** Reads still succeed, so nothing else will tell you |
| `cache.misses` ≫ `hits` | TTL too short, or the counter is read too rarely to cache | Consider a longer TTL |
| `buffer.pending` high | A lot of data at risk from an ungraceful shutdown | Shorten the flush interval or reconsider write-behind |

`cache.failures` deserves the emphasis. Failing open is deliberate, but a cache failing every
request is indistinguishable from a cold one unless the failures are counted.

### Diagnosing skew

`GET /api/v1/counters/{ns}/{name}/shards` reports per-shard values and a `skew` figure — the largest
shard relative to the mean.

- **skew ≈ 1** — even distribution.
- **skew ≫ 1 with `Random` selection** — writes are concentrating; something is wrong.
- **skew ≫ 1 with `InstanceAffinity`** — usually expected. Fewer instances than shards means most
  shards stay at zero. Totals are exact regardless.

That second case catches people out: affinity produces skew *by design*, and the number looks alarming
if you expect uniformity.

### Diagnosing a hot partition in Cosmos

In the portal: **Insights → Throughput → Normalized RU Consumption (%) by PartitionKeyRangeId**. One
range consistently near 100% while others sit low means a hot physical partition. Under `Spread`
that should not happen; if it does, check that the shard count is not 1 and that selection is not
sending every writer to the same ordinal.

Note that splitting a physical partition does not help when a *single* logical partition key is hot,
since all data for that key stays together.

## Background jobs

Both timers live in the Functions host. Neither is on the request path — reads already ignore
expired records and superseded epochs — so a failed run costs storage, not accuracy.

| Job | Default schedule | Purpose |
| --- | --- | --- |
| `PurgeExpiredRecords` | every 15 minutes | Deletes records past their expiry. **Table Storage only**; a no-op on Cosmos, which expires items itself |
| `CompactSupersededEpochs` | hourly | Removes shard records from epochs a reset superseded |

Compaction needs to know which counter families exist, and enumerating every counter on a schedule
would cost more than the cleanup it enables. Targets are listed explicitly:

```
Maintenance__CompactionTargets__0 = orders|placed
Maintenance__CompactionTargets__1 = api|requests
```

**If you deploy on Table Storage with bucketed counters and do not run the purge job, storage grows
without bound.** The counters stay correct — expired records read as zero — but nothing reclaims
them.

## Failure behaviour

| Failure | What happens | What you should do |
| --- | --- | --- |
| Redis down | Reads fall through to the store; latency rises | Nothing urgent; watch `cache.failures` |
| One shard contended | Retried with jitter, then rerouted | Nothing; watch `shard.sheds` |
| Every shard contended | HTTP 503 | Raise the shard count |
| Store down | Errors propagate to the caller | Standard incident |
| Flush fails | Deltas return to the buffer, next tick retries | Watch `buffer.pending` |
| Graceful shutdown | Buffer drains | Nothing |
| SIGKILL / OOM | **Buffered deltas lost** | Only relevant under write-behind |
| Purge job stopped | Storage grows; counters stay correct | Restore the job |

## Configuration reference

Bound from the `ShardedCounters` section and validated at startup, so a misconfiguration fails the
rollout rather than the first write.

| Setting | Default | Notes |
| --- | --- | --- |
| `InitialShardCount` | 16 | Roughly the writer process count |
| `MaxShardCount` | 256 | Ceiling for adaptive growth |
| `EnableAdaptiveSharding` | `true` | |
| `ConflictRatioThreshold` | 0.10 | Conflict ratio that triggers growth |
| `AdaptiveSampleSize` | 50 | Writes observed before the ratio is trusted |
| `SelectionStrategy` | `InstanceAffinity` | Use `Random` for serverless |
| `PartitionMode` | `Spread` | Fixed per deployment |
| `Durability` | `Immediate` | `WriteBehind` trades durability for throughput |
| `Grain` | `None` | `Minute`/`Hour`/`Day`/`Month` for bucketed counters |
| `ItemTimeToLive` | unset | Native on Cosmos; purge job on Tables |
| `CacheTtl` | 5s | **Exactly the staleness bound of a cached read** |
| `CacheTtlJitter` | 0.2 | Stops many keys expiring together |
| `FlushInterval` | 1s | Write-behind only |
| `MaxBufferedCounters` | 10,000 | Past this the buffer degrades to write-through |
| `MaxShedAttempts` | 3 | Alternative shards tried under contention |
| `MaxContentionRetries` | 8 | Retries against one record before shedding |
| `IdempotencyRetention` | 24h | How long a key suppresses replays |
| `FloorAtZero` | `false` | Clamps the total on read; not an invariant |

## Capacity planning

```
shard records = shard count × live buckets × live epochs
```

Epochs are normally 1 once compaction has run. A counter at hourly grain with 32 shards and 90 days
retention holds 32 × 2,160 = 69,120 records.

Read cost scales with shard count, so a counter read far more often than written should be narrow
and cached, not wide.

## Upgrading a live deployment

Safe without coordination:

- Raising `InitialShardCount` — readers aggregate whatever records exist (ADR-0009)
- Raising `MaxShardCount`
- Changing `CacheTtl`, `FlushInterval`, contention settings
- Switching `Durability` (flush first if moving away from write-behind)

Requires care:

- **Changing `PartitionMode`** — changes physical keys; existing records become unreadable
- **Lowering `InitialShardCount`** — safe for correctness, but existing records on higher shards
  remain and are still read
- **Changing the namespace or name** — a different counter entirely
