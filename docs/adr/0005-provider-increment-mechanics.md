# ADR-0005: Use each provider's native increment mechanism

**Status:** Accepted

## Context

"Add a number to a stored number" looks like one operation, but the two target services implement
it in fundamentally different ways, and pretending otherwise would mean adopting the weaker of the
two everywhere.

## Decision

**Cosmos DB** uses `PatchOperation.Increment("/value", delta)`. The addition happens in the service:
one round trip, no read, no ETag, no conflict. A 404 means the shard does not exist yet, so the
document is created; a 409 on that create means another writer won the race, and the patch is
retried — which is safe precisely because a patch is an addition rather than a write of a
client-computed value.

**Table Storage** has no server-side arithmetic, so an increment is read → compute → conditional
write with `If-Match`. A 412 means someone else committed in between. Retries use **full jitter**:
the entire backoff interval is randomised, not just a component of it. Fixed or merely capped
backoff leaves contending writers synchronised so they collide again on the next attempt.

When a shard stays contended past the retry budget, the store raises `ShardContentionException` and
the client **sheds to a different shard**, probing successive ordinals rather than re-rolling at
random.

**In-memory** uses `Interlocked.Add`.

## Consequences

Each provider performs as well as it can rather than as well as the weakest. Cosmos increments never
conflict at all; Table increments conflict rarely thanks to instance affinity and recover when they
do.

Shedding matters more than it first appears. Retrying the same contended record is how a hot shard
becomes a livelock: every writer backs off and returns to the same conflict. Moving to a different
record resolves the contention immediately, and the recorded conflict feeds adaptive growth
(ADR-0009) so a counter under sustained pressure widens.

Probing successive shards rather than re-rolling was a correction, not a refinement: random shedding
was observed repeatedly landing back on contended shards, exhausting the budget, and surfacing as a
spurious failure.

**Key charset.** Both services reject `/`, `\`, `#`, `?` and control characters in keys, so
`CounterKey` validates segments up front. A caller gets a 400 naming the offending field instead of
an opaque failure from the storage service.
