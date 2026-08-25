# ADR-0008: Make write-behind opt-in and state its durability cost

**Status:** Accepted

## Context

Even after sharding, every increment is a separate round trip. A counter taking a thousand
increments a second from one process makes a thousand backend calls a second to change one number.

Coalescing them in memory and flushing periodically is dramatically cheaper. It is also the only
mechanism here that can lose data.

## Decision

Offer `Durability.WriteBehind` as an **opt-in** alternative to the `Immediate` default. Deltas
accumulate per shard record and flush on an interval (1 second by default) or when the buffer hits
capacity. A `BackgroundService` drains the buffer on `ApplicationStopping`, and the client drains
again on disposal.

At capacity the buffer refuses new keys and the caller writes through, so it degrades into
write-through under pressure rather than growing without bound.

## Consequences

This is the largest cost reduction available. In our load test it took 32 shards from 665
increments/s to 6,502 — a 43× improvement over the unsharded baseline.

**Anything still buffered when a process dies ungracefully is lost.** A rolling restart, a scale-in,
or a SIGTERM all give the host time to drain. A SIGKILL, an OOM kill, or a power loss do not. That
is why the feature is opt-in and why this trade-off is repeated in the README, the XML docs, and the
options themselves rather than buried here.

**Draining concurrently with writes is where this gets subtle.** The obvious implementation — take
a slot's value, then remove it from the map — loses any delta added in between; reversing the order
only moves the window. Each slot is therefore explicitly *retired* under its own lock: retirement
takes the value and permanently closes the slot, so a concurrent add either commits before
retirement and joins the batch, or is refused and retries into a fresh slot. This was a real bug
caught by a test that flushes continuously while eight writers increment; it lost 237 of 40,000
updates before the fix.

A failed flush restores the deltas to the buffer rather than dropping them, so the next tick retries.

Buffer keys include the epoch, so a reset mid-buffer cannot let pre-reset deltas land on the
post-reset epoch.
