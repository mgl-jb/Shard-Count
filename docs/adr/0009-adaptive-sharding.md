# ADR-0009: Grow shard counts automatically, never shrink inline

**Status:** Accepted

## Context

The right shard count depends on load, and load changes. Too few shards and writers contend; too
many and every read pays to aggregate mostly-empty records. Asking operators to pick correctly in
advance, per counter, forever, is not realistic.

## Decision

Track a conflict ratio per counter family. When it crosses a threshold over a large enough sample,
multiply the shard count and persist it to the counter's control record. **The count only ever
grows.**

Shrinking is never done inline. A separate compaction job removes records from superseded epochs.

## Consequences

The property that makes unsynchronised growth safe is that **readers aggregate every shard record
they find, rather than iterating `0..shardCount`**. A writer holding a stale, smaller count writes
to a shard the reader still sees; a writer holding a larger one writes to a shard that simply did
not exist yet. Neither can orphan a value, so the shard count needs no coordination — it is a hint,
not a contract.

Control-record updates are a max-merge on both fields, so two instances growing at once cannot
shrink each other and losing the race is always safe.

Shrinking inline would break the safety property: values on the removed shards would still exist but
readers would have no reason to look for them. That is why it is offline work under an epoch guard.

A counter that never grows writes **no control record at all** and runs on the configured initial
count. That keeps the common path free of an extra write, at the cost of instances disagreeing about
the initial count if their configuration drifts — harmless, for the reason above.

Records accumulate as counters widen. That is a storage cost, paid to avoid a correctness risk.
