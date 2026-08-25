# ADR-0002: Put persistence behind a narrow `IShardStore` port

**Status:** Accepted

## Context

The interesting parts of the pattern — choosing a shard, coalescing writes, deduplicating, bucketing
by time, growing under contention — have nothing to do with any particular database. Meanwhile the
parts that *are* database-specific are exactly the parts that are slow and awkward to test.

## Decision

Define `IShardStore` with a deliberately small surface: increment, batch increment, sum, read
shards, read a bucket range, get and update the control record, purge stale epochs. Implement it
three times: Cosmos DB, Azure Table Storage, and in-memory.

Provider-specific advantages are exploited *inside* implementations rather than surfacing in the
interface. `SumAsync` says "aggregate this counter"; Cosmos satisfies it with a server-side `SUM`
and Table Storage with a partition query, and neither leaks upward.

## Consequences

The engine is tested at memory speed. The concurrency test that runs 64 threads × 10,000 increments
and asserts an exact total finishes in about a second against the in-memory store; the same test
against a real service would be too slow to run on every change.

The in-memory store is also the **reference oracle**. It uses `Interlocked.Add` and therefore cannot
lose an update. When a provider suite fails a correctness test the in-memory suite passes, the bug
is in the provider, not the pattern.

The cost is that the port is a lowest common denominator. Cosmos can increment server-side and Table
Storage cannot, so `IncrementAsync` cannot promise to be conflict-free — it promises the delta is
applied, and `ShardContentionException` exists for the provider that may fail to do so.
