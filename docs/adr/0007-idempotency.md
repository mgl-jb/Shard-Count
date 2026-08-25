# ADR-0007: Deduplicate with reserve-then-apply, at-least-once

**Status:** Accepted

## Context

Clients retry. A request times out, the caller resends, and the original may or may not have been
applied — the caller cannot tell. For a counter this is worse than for most operations, because a
duplicated increment is silently absorbed into a number nobody can audit afterwards.

## Decision

Accept a caller-supplied `Idempotency-Key` and run a reserve-then-apply protocol:

1. **Reserve** the key by *creating* a record. Both stores answer a colliding create with 409, which
   makes the claim atomic across processes with no coordination. An upsert would not.
2. **Apply** the increment.
3. **Commit** the reservation, extending its lifetime from a short lease to the full retention
   window (24 hours by default).

A reservation that is still within its lease but uncommitted reports `InFlight`; a committed one
reports `AlreadyApplied`. Both suppress the write. If the write fails, the reservation is
*abandoned* so a retry is not blocked for the remainder of the lease.

## Consequences

**This is at-least-once with a deduplication window, not exactly-once, and the documentation says so
plainly.** If a process dies between applying the delta and committing the reservation, the lease
expires and a later replay is applied a second time. Genuine exactly-once would require the counter
write and the deduplication record to commit atomically — that is a distributed transaction, and it
is not available across the stores we target.

The window is bounded by retention, so replays after 24 hours are applied again. That is the right
default for client retries and the wrong one for replaying a month-old event log.

A deduplicated write is always written through, even when write-behind is configured (ADR-0008).
Committing a reservation for a delta still sitting in a buffer would mark the operation applied when
it might never reach storage.

Keys are hashed into fixed-width addresses. Caller keys are arbitrary text that can exceed key
length limits and contain characters the stores reject; the leading hash byte also spreads
reservations across 256 partitions so a burst of distinct keys does not pile onto one.
