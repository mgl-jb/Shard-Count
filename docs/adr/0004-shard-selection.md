# ADR-0004: Default to instance-affinity shard selection

**Status:** Accepted

## Context

Sharding only helps if writers actually spread across the shards. The obvious approach is to pick a
shard at random per write, which spreads perfectly in a statistical sense.

But random selection means every process writes to every shard, so any two processes can collide on
any record. On a store with optimistic concurrency, collisions are the entire cost being avoided.

## Decision

Offer three strategies and default to `InstanceAffinity`, which hashes the process identity
(machine name plus process id) together with the counter id:

- **`InstanceAffinity`** (default) — one process, one shard per counter.
- **`Random`** — uniformly random per write.
- **`KeyHash`** — hashes a caller-supplied key, for a stable shard per business key.

Hashing uses FNV-1a rather than `string.GetHashCode()`, which is randomised per process: routing
built on it would send a counter to a different shard in every process and after every restart.

## Consequences

Instance affinity is the highest-leverage decision in the library. If a process only ever touches
its own shard, **no two processes contend for the same record**, and conditional-write conflicts
drop to approximately zero. Combined with write-behind (ADR-0008) each process contributes one
write per counter per flush interval, which is what produced the 43× measurement in
`docs/benchmarks.md`.

The counter id is mixed into the hash deliberately. Without it, one process would land on the same
shard ordinal for every counter it touches, and a fleet would concentrate all traffic on a handful
of ordinals across every counter at once.

Two costs follow. Skew is expected: with fewer instances than shards, some shards stay at zero.
That is harmless — totals are exact regardless — but it makes the `/shards` skew figure look alarming
if you expect uniformity. And the strategy assumes processes live long enough to own a shard, which
is why the Functions host defaults to `Random` instead.
