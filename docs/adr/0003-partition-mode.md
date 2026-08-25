# ADR-0003: Make the shard-to-partition layout an explicit option

**Status:** Accepted

## Context

Sharding trades read cost for write throughput, but *how much* it trades depends entirely on where
the shards physically live. Two layouts are defensible and they are almost opposites:

- Put every shard in its own partition, and writes scale past the per-partition ceiling while reads
  must query across partitions.
- Put all of a counter's shards in one partition, and reads stay a cheap single-partition query
  while writes are capped by that one partition.

There is no universally correct answer. A service with one blazing-hot counter wants the first; a
service with a hundred thousand warm counters wants the second.

## Decision

Expose `PartitionMode` as a first-class option rather than hiding a choice inside the providers.

| Mode | Cosmos partition key | Table PartitionKey / RowKey | Write scale | Total read |
| --- | --- | --- | --- | --- |
| `Spread` (default) | `counterId\|shard` | `counterId\|shard` / `e{epoch}s{shard}` | past the per-partition ceiling | cross-partition aggregate |
| `Colocated` | `counterId` | `counterId` / `e{epoch}s{shard}` | one partition's worth | single-partition query |

`Colocated` additionally unlocks Table Storage entity-group transactions, since a batch then targets
one partition.

## Consequences

Callers have to make a decision, which is a real cost — an option nobody understands is worse than
no option. It is mitigated by defaulting to `Spread` (the layout that solves the problem people came
here for) and by documenting the rule of thumb in `docs/operations.md`: **one very hot counter →
`Spread`; many warm counters → `Colocated`.**

The mode is fixed per deployment, not per counter. Changing it changes the physical key layout, so
existing records become unreadable under the new mode. Switching requires a migration, and there is
no support for that in this codebase.
