# Architecture

This document describes how the sharded counter system is put together and why. Individual
decisions and their trade-offs live in [`adr/`](adr/README.md); the record numbers are referenced
throughout.

## The problem

A counter is the simplest possible piece of shared mutable state, which is exactly what makes it
hard to scale. Every writer wants to modify the same row, and both target stores cap how fast one
row can be modified: a Cosmos logical partition is limited to **10,000 RU/s**, and a Table Storage
entity to roughly **500 operations/sec** under an ETag that concurrent writers fight over.

Provisioning more throughput does not help — the ceiling is per partition, not per account.

The fix is to stop treating a counter as one row. Split it into *N* shard records, write to one,
and read the sum. Writes fan out; reads get more expensive, and the rest of the design is about
buying that back.

## Layering

```mermaid
graph TD
    subgraph Hosts
        API["ShardedCounters.Api<br/><i>Minimal API</i>"]
        FN["ShardedCounters.Functions<br/><i>isolated worker</i>"]
        APP["Your application"]
    end

    subgraph Library
        CORE["ShardedCounters.Core<br/><i>selection, buffering, dedupe,<br/>bucketing, adaptation</i>"]
        ABS["ShardedCounters.Abstractions<br/><i>contracts only, no Azure</i>"]
    end

    subgraph Providers
        COSMOS["ShardedCounters.Cosmos"]
        TABLES["ShardedCounters.Tables"]
        REDIS["ShardedCounters.Redis"]
        MEM["InMemory<br/><i>in Core</i>"]
    end

    subgraph Azure
        CDB[("Cosmos DB")]
        TS[("Table Storage")]
        RC[("Redis")]
    end

    API --> CORE
    FN --> CORE
    APP --> CORE
    CORE --> ABS
    COSMOS -.implements.-> ABS
    TABLES -.implements.-> ABS
    REDIS -.implements.-> ABS
    MEM -.implements.-> ABS
    COSMOS --> CDB
    TABLES --> TS
    REDIS --> RC
```

The dependency rule is one-directional: `Abstractions` ← `Core` ← providers ← hosts. Neither
`Abstractions` nor `Core` references any Azure package, so the engine is usable — and testable — with
no cloud account at all (ADR-0002).

Three ports separate the engine from infrastructure:

| Port | Responsibility |
| --- | --- |
| `IShardStore` | Persist and aggregate shard records, control records, bucket ranges |
| `ITotalCache` | Cache aggregated totals; always optional, always fail-open |
| `IIdempotencyStore` | Claim and release deduplication keys |

## The increment path

```mermaid
sequenceDiagram
    participant C as Caller
    participant SC as ShardedCounterClient
    participant R as ShardCountRegistry
    participant I as IIdempotencyStore
    participant B as WriteBehindBuffer
    participant S as IShardStore
    participant $ as ITotalCache

    C->>SC: IncrementAsync(key, delta, options)
    SC->>SC: resolve time bucket from grain
    SC->>R: shard count and epoch (cached ~30s)

    opt Idempotency-Key supplied
        SC->>I: reserve key
        I-->>SC: Reserved | InFlight | AlreadyApplied
        Note over SC: anything but Reserved returns deduplicated
    end

    SC->>SC: select shard

    alt write-behind, no idempotency key
        SC->>B: accumulate delta
        Note over B: flushed on interval<br/>or drained on shutdown
    else immediate
        SC->>S: apply delta to shard
        alt shard contended
            S-->>SC: ShardContentionException
            SC->>SC: probe next shard, record conflict
            SC->>R: maybe grow shard count
        end
    end

    opt reservation held
        SC->>I: commit
    end

    SC->>$: adjust warm entry (no-op on miss)
    SC-->>C: IncrementResult
```

Two details in that flow carry most of the weight:

**Shard selection is instance-affine by default.** A process hashes its own identity together with
the counter id, so it writes to one shard per counter for its whole lifetime. No two processes
contend for the same record, and conflicts drop to near zero (ADR-0004).

**A deduplicated write always bypasses the buffer.** Committing a reservation for a delta still
sitting in memory would mark the operation applied when it might never reach storage (ADR-0007).

## The read path

```mermaid
sequenceDiagram
    participant C as Caller
    participant SC as ShardedCounterClient
    participant $ as ITotalCache
    participant S as IShardStore

    C->>SC: GetAsync(key, consistency)
    SC->>SC: cache key = counterId + epoch

    alt Cached
        SC->>$: lookup
        alt hit
            $-->>SC: total
            SC-->>C: Source = Cache
        else miss or cache error
            Note over $,SC: errors are absorbed and<br/>reported as a miss
            SC->>S: aggregate shards
            SC->>$: store with jittered TTL
            SC-->>C: Source = Store
        end
    else Fresh
        SC->>S: aggregate shards
        SC->>$: store with jittered TTL
        SC-->>C: Source = Store
    end
```

Cosmos aggregates with a server-side `SUM`, so only the total crosses the wire. Table Storage reads
the shard records and sums them client-side.

### Consistency tiers

| Tier | Staleness | Cost |
| --- | --- | --- |
| `Fresh` | Point-in-time snapshot; concurrent writers may land mid-read | Aggregate over *N* shards; cross-partition under `Spread` |
| `Cached` | Bounded by the cache TTL — 5 seconds by default | One cache lookup |
| Rollup | Bounded by the rollup interval | One point read — **not implemented** (ADR-0013) |

Even `Fresh` is a snapshot rather than an instantaneous truth: the shards are not read atomically.
For counters that is nearly always fine. For anything where an exact instantaneous value gates a
decision, a sharded counter is the wrong tool.

## The partition-layout trade-off

This is the decision that determines whether sharding helps at all (ADR-0003).

```mermaid
graph LR
    subgraph SP["Spread — default"]
        direction TB
        SPW["writes fan out across partitions<br/><b>scales past the per-partition cap</b>"]
        SPR["reads aggregate across partitions<br/><i>cross-partition query</i>"]
    end

    subgraph CO["Colocated"]
        direction TB
        COW["writes land in one partition<br/><i>capped at one partition's throughput</i>"]
        COR["reads hit one partition<br/><b>cheap single-partition query</b>"]
    end
```

**One very hot counter → `Spread`. Many warm counters → `Colocated`.** The mode is fixed per
deployment; changing it changes the physical key layout, so existing records become unreadable
under the new mode.

## Write-behind coalescing

```mermaid
graph LR
    W1["writer"] --> BUF
    W2["writer"] --> BUF
    W3["writer"] --> BUF
    BUF["in-memory buffer<br/><i>one slot per counter+shard+epoch</i>"] -->|"flush interval,<br/>capacity, or shutdown"| STORE[("store")]
```

A thousand increments within one flush interval become one backend write. In the load test this took
32 shards from 665 increments/s to 6,502 — a 43× improvement over the unsharded baseline.

The cost is durability: **anything still buffered when a process dies ungracefully is lost.** A
rolling restart or SIGTERM drains cleanly; a SIGKILL or OOM kill does not. Hence opt-in (ADR-0008).

Draining while writes continue is the subtle part. Slots are explicitly *retired* under a lock, so a
concurrent increment either joins the batch being flushed or opens a fresh slot for the next one.
Taking a value and then removing the slot — or the reverse — loses deltas in the window between.

## Adaptive sharding and reset

Both rest on the same property: **readers aggregate every shard record they find rather than
iterating `0..shardCount`.**

```mermaid
stateDiagram-v2
    [*] --> Initial: first write, no control record
    Initial --> Grown: conflict ratio over threshold
    Grown --> Grown: sustained contention, up to the ceiling
    Initial --> Epoch2: reset
    Grown --> Epoch2: reset
    Epoch2 --> [*]: old-epoch records purged by compaction
```

Because readers do not depend on the shard count, a writer holding a stale count cannot orphan a
value, so growth needs no coordination (ADR-0009). And because readers filter by epoch, a reset is
a single increment of that epoch — O(1), and immune to the race where an in-flight writer recreates
a record just after a delete (ADR-0011).

## Failure behaviour

| Failure | Behaviour |
| --- | --- |
| Redis unavailable | Absorbed; reads fall through to the store and a counter is incremented |
| Shard contended | Retried with full jitter, then rerouted to another shard |
| All shards contended | `ShardContentionException`, surfaced as HTTP 503 |
| Store unavailable | Propagates; the caller decides |
| Flush fails | Deltas return to the buffer and the next tick retries |
| Process killed gracefully | Buffer drains |
| Process killed abruptly | **Buffered deltas are lost** |
| Increment overflows | `CounterOverflowException`, surfaced as HTTP 409 |

## What this is not

- **Not a distributed lock or a reservation system.** `FloorAtZero` clamps a total on read; it
  cannot enforce "never below zero", which would require serialising writers — the exact thing this
  design exists to avoid.
- **Not exactly-once.** Idempotency keys give at-least-once with a deduplication window (ADR-0007).
- **Not a source of instantaneous truth.** Every total is a snapshot.
