# ADR-0015: Emit telemetry through BCL primitives, not an SDK

**Status:** Accepted

## Context

A sharded counter can fail quietly. Contention shows up as latency, skew shows up as one shard doing
all the work, and an over-wide counter shows up as read cost — none of which raise errors. Without
instrumentation the first symptom is a throttling incident.

But a reusable library that hard-depends on a telemetry SDK forces that SDK on every consumer.

## Decision

Instrument with `System.Diagnostics.Metrics.Meter` and `ActivitySource` from the base class library.
Hosts opt in by naming `CounterTelemetry.MeterName` and `ActivitySourceName` in their own
OpenTelemetry configuration.

The instruments are chosen to answer the questions this pattern actually raises:

| Instrument | Question it answers |
| --- | --- |
| `shardedcounters.shard.conflicts` | Are writers contending? Drives adaptive growth. |
| `shardedcounters.shard.sheds` | Is contention bad enough to reroute writes? |
| `shardedcounters.shard.growth` | Is a counter widening under load? |
| `shardedcounters.store.request_charge` | **Is sharding working?** RU/s per operation is the direct measure. |
| `shardedcounters.cache.hits` / `.misses` | Is the cache absorbing read cost? |
| `shardedcounters.cache.failures` | Is the cache silently failing open? |
| `shardedcounters.flush.batch_size` | What coalescing ratio is write-behind achieving? |
| `shardedcounters.buffer.pending` | How much is at risk from an ungraceful shutdown? |

## Consequences

`ShardedCounters.Core` takes no OpenTelemetry dependency, so a consumer using a different backend —
or none — pays nothing.

`cache.failures` matters more than it looks. Failing open is deliberate, but a cache that is failing
every request is indistinguishable from one that is merely cold unless the failures are counted.

`buffer.pending` is the write-behind risk gauge: it is exactly the number of counters that would
lose data if the process were killed right now.
