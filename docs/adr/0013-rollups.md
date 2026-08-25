# ADR-0013: Precompute rollups for counters too wide to read live

**Status:** Proposed — not implemented

## Context

Under `Spread` with a large shard count, a cold `Fresh` read is the worst case in the system: a
cross-partition aggregate over every shard. The cache (ADR-0006) hides this for hot counters, but a
counter read rarely and written constantly misses the cache almost every time and pays full price.

## Decision

Periodically compute each wide counter's total into a **rollup record** stored alongside its shards,
and let reads serve from that record as a point read. `TotalSource.Rollup` already exists in the API
surface to report it.

Two mechanisms are plausible: a timer job that recomputes on a schedule, or a Cosmos change-feed
trigger that maintains the rollup as shards change.

## Status and consequences

**This is not implemented.** `TotalSource.Rollup` is defined and never returned; the Functions host
ships expiry and compaction timers but no rollup job. It is recorded here because the enum value is
visible in the public API and would otherwise look like an oversight.

If implemented, it adds a third consistency tier — rollup ≤ cache ≤ store — and every tier needs its
staleness characteristics documented or the read contract becomes unpredictable. That is the main
reason it is not in yet: two tiers with clear semantics beat three with vague ones.

The change-feed variant is more attractive than the timer for Cosmos specifically, because it does
work proportional to change rather than to counter count.
