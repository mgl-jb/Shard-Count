# ADR-0012: Signed 64-bit values, floor on read, checked overflow

**Status:** Accepted

## Context

"Counter" suggests something that only goes up and never goes negative. Real ones do neither: stock
levels go down, credits get refunded, corrections get applied.

## Decision

- Values are **signed `long`**, and negative deltas are first-class.
- `FloorAtZero` is an opt-in policy applied **to the aggregate on read**, never to individual
  shards.
- Overflow is **checked and reported** as `CounterOverflowException` rather than wrapping silently.
- Every key carries a `Namespace`, so multi-tenancy is structural rather than a naming convention.

## Consequences

Flooring must be a read-side operation. Under `Spread`, individual shards legitimately hold negative
values — a process that only ever decrements owns a shard that only goes down — while the total
stays positive. Clamping per shard would corrupt the aggregate.

`FloorAtZero` hides a negative total rather than preventing one. It is presentation, not an
invariant: the library cannot enforce "never below zero" without serialising writers, which is
precisely what sharding exists to avoid. Anything needing a true non-negative invariant needs a
reservation pattern, not a counter.

Overflow checking is enforced by the in-memory and Table stores, which read the current value before
writing. **Cosmos increments server-side and cannot check**, and its JSON numbers are IEEE 754
doubles, so values are exact only to 2^53 rather than the full `long` range. Roughly nine
quadrillion — unreachable in practice, but a lower ceiling than the API's type suggests.
