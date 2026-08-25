# ADR-0006: Cache totals in Redis behind a fail-open decorator

**Status:** Accepted

## Context

ADR-0001 made writes cheap by making reads expensive. A total is now an aggregate over *N* shards,
and under `Spread` that aggregate crosses partitions. Read-heavy counters — the view counter on a
popular page, a live dashboard — would pay that cost on every request.

## Decision

Put a Redis cache in front of the aggregate, with a short TTL (5 seconds by default). Reads declare
what they need via `ReadConsistency`:

- `Cached` — serve from the cache; on a miss, aggregate and populate.
- `Fresh` — bypass the cache entirely.

Writes additionally adjust a warm entry so it stays current between refreshes. That adjustment runs
as a Lua script rather than a bare `INCRBY`, for two reasons that are easy to get wrong:

1. `INCRBY` on a missing key **creates** it at the delta value, publishing a total that omits every
   write before it. The script increments only if the key already exists.
2. Writing the key back would refresh its TTL, so a continuously written counter would never expire
   and never re-read the store — quietly turning a 5-second staleness bound into an unbounded one.
   The script preserves the remaining TTL.

Every cache is wrapped in `FailOpenTotalCache`.

## Consequences

**Staleness is bounded by exactly the TTL, and that is a documented part of the contract**, not an
implementation detail. Callers who cannot tolerate it ask for `Fresh`.

A cache that can make reads *fail* has made availability worse than having no cache. The fail-open
decorator absorbs every error, counts it on `shardedcounters.cache.failures`, and reports a miss, so
a Redis outage costs latency and nothing else. It deliberately does **not** absorb caller
cancellation, which would turn a shutdown into a silent miss.

The cache key includes the epoch (ADR-0011), so a reset cannot serve a pre-reset total.

Redis is never the system of record. If it and the store disagree, the store is right, and the next
TTL expiry reconciles them.
