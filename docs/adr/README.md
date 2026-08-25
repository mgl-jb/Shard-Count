# Architecture decision records

Each record states the problem, the decision, and what the decision costs. They are written in past
tense and are not revised when circumstances change — a superseded decision gets a new record that
supersedes it, so the reasoning behind the current design stays traceable.

| ADR | Decision | Status |
| --- | --- | --- |
| [0001](0001-shard-the-counter.md) | Represent one logical counter as N physical shard records | Accepted |
| [0002](0002-storage-port.md) | Put persistence behind a narrow `IShardStore` port | Accepted |
| [0003](0003-partition-mode.md) | Make the shard-to-partition layout an explicit option | Accepted |
| [0004](0004-shard-selection.md) | Default to instance-affinity shard selection | Accepted |
| [0005](0005-provider-increment-mechanics.md) | Use each provider's native increment mechanism | Accepted |
| [0006](0006-total-cache.md) | Cache totals in Redis behind a fail-open decorator | Accepted |
| [0007](0007-idempotency.md) | Deduplicate with reserve-then-apply, at-least-once | Accepted |
| [0008](0008-write-behind.md) | Make write-behind opt-in and state its durability cost | Accepted |
| [0009](0009-adaptive-sharding.md) | Grow shard counts automatically, never shrink inline | Accepted |
| [0010](0010-time-bucketing.md) | Bucket on an injected clock; accept asymmetric TTL | Accepted |
| [0011](0011-reset-by-epoch.md) | Reset by advancing an epoch rather than deleting | Accepted |
| [0012](0012-value-semantics.md) | Signed 64-bit values, floor on read, checked overflow | Accepted |
| [0013](0013-rollups.md) | Precompute rollups for counters too wide to read live | Proposed |
| [0014](0014-resilience.md) | Layer Polly pipelines over SDK-native retry | Accepted |
| [0015](0015-observability.md) | Emit telemetry through BCL primitives, not an SDK | Accepted |
| [0016](0016-managed-identity.md) | Managed identity everywhere; keys only for emulators | Accepted |
| [0017](0017-net10-and-cpm.md) | Single `net10.0` target with central package management | Accepted |
