# ADR-0010: Bucket on an injected clock; accept asymmetric TTL

**Status:** Accepted

## Context

Many counters are questions about a window, not about all time: requests this minute, sign-ups
today, spend this month. Answering those from a lifetime counter is impossible after the fact.

## Decision

Give counters an optional `TimeGrain`. A bucketed counter's key carries a label — `2026-08-25T14`
for hourly — derived from an injected `TimeProvider`. `GetRangeAsync` reads a half-open UTC interval
and returns per-bucket totals plus their sum.

Every label is UTC and fixed-width, so **labels of one grain sort lexicographically in chronological
order**. Storage layers rely on this: a range query becomes a string range predicate the service
evaluates, rather than a scan filtered on the client.

Callers may supply `BucketAt` to route a late-arriving event into the bucket it belongs to.

## Consequences

The injected clock makes boundary behaviour testable. Month rollovers, year rollovers, and leap days
are asserted against a fake clock rather than hoped for.

Normalising to UTC before bucketing is not cosmetic. Bucketing on local time would scatter one
logical hour across two buckets depending on the writer's time zone.

**Expiry is asymmetric between providers, and this is the sharpest edge in the design:**

- **Cosmos** sets a per-item `ttl` and the service deletes expired items itself.
- **Table Storage has no TTL.** The provider records an expiry, *enforces it on read* so expired
  records stop counting immediately, and relies on a Functions timer to reclaim the space. An
  expired record that is written again restarts from zero rather than resurrecting its stale value.

So on Table Storage, "expired" is honoured immediately for correctness but lazily for storage. If
the purge job is not deployed, old buckets accumulate forever while still reading as zero.

Empty buckets are omitted from a range rather than returned as zeros, so a sparse year-long query
does not return 8,760 rows of nothing.
