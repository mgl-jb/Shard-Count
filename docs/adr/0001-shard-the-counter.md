# ADR-0001: Represent one logical counter as N physical shard records

**Status:** Accepted

## Context

A counter is the simplest possible piece of shared mutable state, and that is exactly what makes it
hard to scale. Every writer wants to modify the same row, and both Azure stores we target impose a
hard ceiling on how fast one row can be modified:

- **Cosmos DB** caps a single logical partition at **10,000 RU/s** and 20 GB. Because all data for
  one partition key lives on one physical partition, every write to one counter funnels into that
  ceiling regardless of how much throughput the account has provisioned. Past it, the service
  returns 429.
- **Azure Table Storage** targets roughly **500 operations/sec** for a single entity, and updates
  are guarded by an ETag. Concurrent writers do not queue politely: each reads, computes, and tries
  to write, and all but one get 412. Under load the useful throughput collapses well below the
  nominal limit because most of the work is discarded.

Provisioning more throughput does not help. The limit is per partition, not per account.

## Decision

Split each logical counter into *N* physical shard records. A write picks one shard and modifies
only that record. A read aggregates every shard belonging to the counter.

## Consequences

Writes spread across *N* records, so the per-record ceiling stops being the system's ceiling. Our
load test measures the effect directly: against Azurite, one shard sustained 151 increments/s while
32 shards sustained 665/s, with exact totals in both cases.

The costs are real and shape the rest of this design:

- **Reads become O(N).** A total is an aggregate, not a lookup. ADR-0006 buys this back with a
  cache and ADR-0013 with rollups.
- **A total is a point-in-time snapshot.** Under concurrent writes the shards are not read
  atomically, so the answer is a value the counter genuinely held at some instant, not the value at
  the moment the call returned. For counters this is almost always fine; for anything where an
  exact instantaneous value gates a decision, it is not.
- **Storage grows with N.** Each counter costs *N* records rather than one, which matters when
  counters are numerous rather than hot. ADR-0003 exists because those two cases want opposite
  layouts.
