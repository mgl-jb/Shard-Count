# Data model

Record shapes, key formats, and the constraints behind them. Decisions are argued in
[`adr/`](adr/README.md).

## Key format

A counter is identified by a namespace, a name, and an optional time bucket, joined with `|`:

```
orders|placed                       lifetime counter
orders|placed|2026-08-25T14         hourly bucketed counter
```

The namespace and name come from the caller. The bucket is generated.

### Reserved characters

Both Cosmos ids and Table Storage `PartitionKey`/`RowKey` values reject the same set, so
`CounterKey.Create` validates before anything reaches storage:

| Character | Why |
| --- | --- |
| `/` `\` `#` `?` | Rejected by both services |
| Control characters (U+0000–U+001F, U+007F–U+009F) | Rejected by both services |
| `\|` | Reserved as the segment separator |

Segments are capped at 128 characters. `:` is legal in both services, which is why minute buckets
can use `2026-08-25T14:37`.

A rejected key surfaces as HTTP 400 naming the offending field, rather than as an opaque failure
from the storage service (ADR-0005).

### Bucket labels

| Grain | Format | Example |
| --- | --- | --- |
| `Minute` | `yyyy-MM-ddTHH:mm` | `2026-08-25T14:37` |
| `Hour` | `yyyy-MM-ddTHH` | `2026-08-25T14` |
| `Day` | `yyyy-MM-dd` | `2026-08-25` |
| `Month` | `yyyy-MM` | `2026-08` |

Every label is UTC and fixed-width, so **labels of one grain sort lexicographically in chronological
order**. Range queries depend on this: they become string range predicates the service evaluates
rather than scans filtered on the client (ADR-0010).

## Cosmos DB

Container `counters`, partition key `/pk`, `DefaultTimeToLive = -1`.

### Shard document

```json
{
  "id":        "orders|placed|2026-08-25T14|e0000000000000000000s000007",
  "pk":        "orders|placed|2026-08-25T14|000007",
  "docType":   "shard",
  "counterId": "orders|placed|2026-08-25T14",
  "family":    "orders|placed",
  "bucket":    "2026-08-25T14",
  "epoch":     0,
  "shard":     7,
  "value":     41231,
  "updatedAt": "2026-08-25T14:37:42.1234567+00:00",
  "ttl":       7776000
}
```

| Field | Purpose |
| --- | --- |
| `pk` | Shape depends on `PartitionMode`: `counterId\|shard` under `Spread`, `counterId` under `Colocated` |
| `docType` | Discriminator, so shard and control records share a container without a query ever matching the wrong shape |
| `counterId` / `family` | Denormalised because every read filters on one of them; deriving them from `id` at query time would prevent index use |
| `epoch` | Readers ignore records from superseded epochs (ADR-0011) |
| `value` | Modified only by server-side `PatchOperation.Increment` — never a client-computed write |
| `ttl` | Per-item lifetime in seconds; the service deletes the record itself |

Both the id and the partition key pad numbers to fixed width (`e{epoch:D19}s{shard:D6}`) so records
sort predictably.

> **`value` is a reserved word in the Cosmos SQL dialect.** Queries must reach it with bracket
> notation — `SUM(c["value"])`. Written as `c.value` the query is rejected outright as a syntax
> error, which breaks every read. This was a real defect, caught only by running the provider suite
> against the emulator.

### Control document

```json
{
  "id":         "$meta|orders|placed",
  "pk":         "$meta|orders|placed",
  "docType":    "metadata",
  "family":     "orders|placed",
  "shardCount": 32,
  "epoch":      1,
  "updatedAt":  "2026-08-25T14:00:00.0000000+00:00"
}
```

One per counter *family*, so shard count and epoch apply across every bucket of a series rather than
per bucket. Written with a max-merge under an ETag, so concurrent growth cannot shrink the count and
losing the race is harmless (ADR-0009).

A counter that has never grown has **no control document at all** and runs on the configured initial
shard count.

### Deduplication document

```json
{
  "id":         "3f2a…64 hex characters",
  "pk":         "3f2a…64 hex characters",
  "committed":  true,
  "reservedAt": "2026-08-25T14:37:42+00:00",
  "ttl":        86400
}
```

Stored in a separate `dedupe` container. The id is a SHA-256 of the caller's key, because
idempotency keys are arbitrary text that can exceed length limits and contain rejected characters.
Expiry rides entirely on the per-item TTL, so leases and retention windows clean themselves up with
no sweeper (ADR-0007).

### Indexing

Only the properties reads filter on are indexed: `counterId`, `family`, `epoch`, `bucket`,
`docType`. Everything else is excluded. Indexing the whole document would add RU/s to every
increment — the hot path — to speed up nothing. The dedupe container indexes nothing at all, since
its records are only ever point-read by id.

## Azure Table Storage

Table `shardedcounters`.

### Shard entity

| Column | Type | Notes |
| --- | --- | --- |
| `PartitionKey` | string | `counterId\|shard` under `Spread`; `counterId` under `Colocated` |
| `RowKey` | string | `e{epoch:D19}s{shard:D6}` — fixed width, epoch first, so one epoch's shards form a contiguous row range |
| `Value` | int64 | Read-modify-written under an ETag |
| `CounterId` | string | Filter for cross-partition sums under `Spread` |
| `Family` | string | Filter for range reads |
| `Bucket` | string | Range predicate for bucketed reads |
| `Epoch` | int64 | Readers filter to the current epoch |
| `Shard` | int32 | Diagnostics |
| `UpdatedAt` | datetime | Diagnostics |
| `ExpiresAt` | datetime | Present only when a TTL is configured |

### Control entity

`PartitionKey` is `{family}|$meta` and `RowKey` is `meta`. Giving each family its own partition
avoids the hot partition that a single shared `$meta` partition would create. It cannot collide with
a shard entity, because a shard's partition key suffix is always numeric.

### Deduplication entity

In table `shardedcountersdedupe`. `PartitionKey` is the first byte of the key hash as hex —
spreading reservations across 256 partitions so a burst of distinct keys does not pile onto one —
and `RowKey` is the full hash. Columns are `Committed` and `ExpiresAt`.

### No TTL

**Table Storage has no expiry mechanism.** The provider records `ExpiresAt`, *enforces it on read*
so expired records stop counting immediately, and relies on the `PurgeExpiredRecords` timer to
reclaim the space. An expired record that is written again restarts from zero rather than
resurrecting its stale value.

If the purge job is not deployed, old buckets accumulate indefinitely while still reading as zero:
correct, but unbounded in storage (ADR-0010).

## Redis

| Key | Value | Lifetime |
| --- | --- | --- |
| `{prefix}{counterId}\|e{epoch}` | Aggregated total as a string integer | The configured cache TTL, jittered |

The epoch is part of the key, so a reset cannot serve a pre-reset total from cache.

Warm entries are adjusted through a Lua script rather than `INCRBY`, which would create a missing
key at the delta value — publishing a total that omits every earlier write — and would refresh the
TTL on every write, quietly unbounding the staleness window (ADR-0006).

## Record counts

For a counter with *N* shards, *B* buckets in retention, and *E* live epochs:

```
shard records    = N × B × E
control records  = 1 per counter family
dedupe records   = one per idempotency key within the retention window
```

Compaction removes records from superseded epochs, so *E* is normally 1. Storage grows with shard
count, which is the main reason not to set the initial count far higher than the writer count.
