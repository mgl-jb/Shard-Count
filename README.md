# Sharded Counters for .NET and Azure

A production-shaped implementation of the sharded counter pattern on .NET 10, with pluggable
storage (Azure Cosmos DB, Azure Table Storage, in-memory), a Redis total cache, idempotent and
batched writes, write-behind coalescing, adaptive shard counts, and time-bucketed counters.

## The problem

A counter is the simplest possible piece of shared mutable state, which is exactly what makes it
hard to scale. Every writer wants to modify the same row, and both Azure stores cap how fast one row
can be modified:

- **Cosmos DB** limits a single logical partition to **10,000 RU/s**. All data for one partition key
  lives on one physical partition, so every write to one counter funnels into that ceiling and then
  starts returning 429.
- **Table Storage** targets roughly **500 operations/sec** for one entity, guarded by an ETag.
  Concurrent writers do not queue — each reads, computes, writes, and all but one get 412.

Provisioning more throughput does not help. The ceiling is per partition, not per account.

The fix is to stop treating a counter as one row: split it into *N* shard records, write to one, and
read the sum. Measured against Azurite with 24 concurrent writers, an unsharded counter **refused
writes** while sharded ones did not:

| Configuration | Throughput | Writes refused |
| --- | ---: | ---: |
| 1 shard | 289/s | 5–8 |
| 16 shards | 566/s | 0 |
| 32 shards | 642/s | 0 |
| 32 shards + write-behind | 12,000–17,000/s | 0 |

Full methodology and caveats in [`docs/benchmarks.md`](docs/benchmarks.md).

## Quick start

```csharp
builder.Services.AddShardedCounters(options =>
{
    options.InitialShardCount = 16;      // roughly your concurrent writer count
    options.PartitionMode = PartitionMode.Spread;
})
.UseAzureTables(o => o.ServiceUri = new Uri("https://mystorage.table.core.windows.net"))
.UseRedisTotalCache(o => o.Configuration = "myredis.redis.cache.windows.net:6380,ssl=true");
```

```csharp
public sealed class OrderService(IShardedCounterClient counters)
{
    private static readonly CounterKey Placed = CounterKey.Create("orders", "placed");

    public Task RecordAsync(string orderId) =>
        counters.IncrementAsync(Placed, 1, new IncrementOptions { IdempotencyKey = orderId });

    public async Task<long> TotalAsync() =>
        (await counters.GetAsync(Placed)).Value;
}
```

### Running locally

```bash
npm install -g azurite
azurite-table --tableHost 127.0.0.1 --tablePort 10002 --silent &
redis-server --daemonize yes

dotnet run --project src/ShardedCounters.Api
# http://localhost:5080/scalar/v1
```

## Three things to know before using this

These are the trade-offs the pattern forces. They are deliberate, and none of them is hidden.

**1. A cached read may be stale, bounded by the cache TTL.**
`ReadConsistency.Cached` (the default) can lag by up to `CacheTtl` — 5 seconds out of the box. Ask
for `ReadConsistency.Fresh` when that matters. Even `Fresh` is a point-in-time snapshot: the shards
are not read atomically, so concurrent writers may land mid-read. For counters that is fine; if an
exact instantaneous value gates a decision, a sharded counter is the wrong tool.

**2. Write-behind loses buffered deltas if a process dies ungracefully.**
`Durability.WriteBehind` is the single biggest performance win here — roughly 20× over write-through
— because it collapses many increments into one backend write. Anything still buffered when a
process is killed without draining is gone. A rolling restart or SIGTERM drains cleanly; a SIGKILL,
OOM kill, or power loss does not. That is why it is opt-in.

**3. Idempotency keys give at-least-once, not exactly-once.**
A replay within the retention window (24 hours by default) is suppressed. But if a process dies
between applying a delta and committing its reservation, the lease expires and a later replay is
applied again. True exactly-once would need the counter write and the deduplication record to commit
atomically — a distributed transaction, which these stores do not offer across containers.

## Features

| | |
| --- | --- |
| **Storage** | Cosmos DB (server-side patch increments, native TTL), Table Storage (ETag with jittered retry, entity-group transactions), in-memory |
| **Caching** | Redis or in-process, always behind a fail-open decorator |
| **Consistency** | `Cached` (TTL-bounded) or `Fresh` per read |
| **Idempotency** | Reserve-then-apply on a caller-supplied key |
| **Batching** | Multi-counter increments and reads, coalesced per shard |
| **Write-behind** | Opt-in coalescing with drain on shutdown |
| **Adaptive sharding** | Contention grows the shard count; never shrinks inline |
| **Time buckets** | Minute, hour, day, month, with range queries and TTL |
| **Reset** | Epoch bump — O(1) and race-free |
| **Resilience** | Full-jitter retry, shard shedding, SDK-native throttle handling |
| **Observability** | OpenTelemetry metrics and traces via BCL primitives |
| **Security** | Managed identity everywhere; keys work only against emulators |

## Layout

```
src/
  ShardedCounters.Abstractions   contracts only, no Azure dependencies
  ShardedCounters.Core           engine, in-memory store, DI
  ShardedCounters.Cosmos         Cosmos DB provider
  ShardedCounters.Tables         Table Storage provider
  ShardedCounters.Redis          Redis total cache
  ShardedCounters.Api            Minimal API host
  ShardedCounters.Functions      isolated-worker host with maintenance timers
samples/ShardedCounters.LoadTest contention demonstration
tests/                           109 unit, 49 integration
infra/                           Bicep
docs/                            architecture, data model, ADRs, operations
```

## HTTP API

```
POST   /api/v1/counters/{ns}/{name}/increment    body {delta, idempotencyKey?, bucketAt?}
POST   /api/v1/counters/{ns}/{name}/decrement
GET    /api/v1/counters/{ns}/{name}?consistency=cached|fresh
GET    /api/v1/counters/{ns}/{name}/shards       per-shard values and load skew
GET    /api/v1/counters/{ns}/{name}/range?from=&to=&grain=hour
POST   /api/v1/counters:batch-increment
POST   /api/v1/counters:batch-get
DELETE /api/v1/counters/{ns}/{name}              reset
GET    /health/live | /health/ready
```

`Idempotency-Key` is accepted as a header on the write endpoints.

## Documentation

| Document | Contents |
| --- | --- |
| [architecture.md](docs/architecture.md) | Component and sequence diagrams, layering, consistency tiers, failure behaviour |
| [data-model.md](docs/data-model.md) | Record shapes, key formats, charset constraints, partition layouts |
| [adr/](docs/adr/README.md) | 17 architecture decision records |
| [operations.md](docs/operations.md) | Sizing, telemetry, alerting, background jobs, config reference |
| [benchmarks.md](docs/benchmarks.md) | Measured results and methodology |
| [plan.md](docs/plan.md) | The implementation plan this was built from |

## Testing

```bash
dotnet test tests/ShardedCounters.UnitTests          # no external dependencies

npm install -g azurite && azurite-table --tablePort 10002 --silent &
redis-server --daemonize yes
docker run -d -p 8081:8081 mcr.microsoft.com/cosmosdb/linux/azure-cosmos-emulator:vnext-preview

dotnet test tests/ShardedCounters.IntegrationTests   # skips cleanly for absent emulators
```

Integration tests skip rather than fail when a dependency is missing. A suite that goes red because
someone does not happen to have the Cosmos emulator running teaches people to ignore red.

## Deploying

```bash
az deployment group create \
  --resource-group rg-counters \
  --template-file infra/main.bicep \
  --parameters workloadName=shardcnt environmentName=prod counterProvider=Cosmos
```

Provisions Cosmos or Storage, Redis, Log Analytics and Application Insights, a shared user-assigned
managed identity with data-plane role assignments, a Container App for the API, and a Flex
Consumption Function App. Key-based access is disabled on both data stores.

## License

MIT.
