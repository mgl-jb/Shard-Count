# ADR-0011: Reset by advancing an epoch rather than deleting

**Status:** Accepted

## Context

Resetting a counter to zero sounds like deleting its records. With concurrent writers it is not.

Deleting shard records races every in-flight write. A writer that read the shard count before the
reset and commits after it recreates a record holding a pre-reset delta, and the counter comes back
from zero holding a fragment of its old value. There is no ordering that fixes this without locking
every writer out.

A reset also costs *N* deletes, which grows with shard count exactly when a counter is most active.

## Decision

Give each counter family an **epoch**. Every shard record is stamped with the epoch it was written
under, and readers only aggregate records matching the current epoch. A reset increments the epoch.

The cached total's key includes the epoch, so a reset cannot serve a pre-reset value from cache.
Under write-behind the buffer is flushed before the epoch advances, so deltas the caller was already
told were accepted are not silently discarded.

## Consequences

A reset is **O(1) and race-free**. An in-flight writer holding the old epoch writes to a record
readers now ignore. Its delta is not lost so much as rendered irrelevant, which is exactly what a
reset means.

Old records linger until compaction removes them. They cost storage and nothing else — no read path
looks at them.

A useful side effect: the pre-reset value remains on disk under the old epoch until compaction runs,
so an accidental reset is recoverable within that window. Nothing in the API surfaces that today.
