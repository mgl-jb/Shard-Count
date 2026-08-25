namespace ShardedCounters;

/// <summary>Granularity of a time-bucketed counter (ADR-0010).</summary>
public enum TimeGrain
{
    /// <summary>Lifetime counter, never bucketed.</summary>
    None = 0,

    /// <summary>One bucket per UTC minute, labelled <c>yyyy-MM-ddTHH:mm</c>.</summary>
    Minute = 1,

    /// <summary>One bucket per UTC hour, labelled <c>yyyy-MM-ddTHH</c>.</summary>
    Hour = 2,

    /// <summary>One bucket per UTC day, labelled <c>yyyy-MM-dd</c>.</summary>
    Day = 3,

    /// <summary>One bucket per UTC month, labelled <c>yyyy-MM</c>.</summary>
    Month = 4,
}

/// <summary>How fresh a total needs to be (ADR-0006).</summary>
public enum ReadConsistency
{
    /// <summary>
    /// Serve from the total cache when warm. Staleness is bounded by the configured cache TTL.
    /// </summary>
    Cached = 0,

    /// <summary>
    /// Bypass the cache and aggregate the shards from the store. Still only a point-in-time
    /// snapshot: concurrent writers may land between the first and last shard read.
    /// </summary>
    Fresh = 1,
}

/// <summary>
/// How shard records are distributed across physical partitions (ADR-0003).
/// This is the central trade-off of the whole pattern.
/// </summary>
public enum PartitionMode
{
    /// <summary>
    /// Every shard is its own logical partition. Writes scale past the per-partition ceiling;
    /// reading a total becomes a cross-partition aggregate. Correct for a few very hot counters.
    /// </summary>
    Spread = 0,

    /// <summary>
    /// All shards of a counter share one logical partition. Reading a total is a cheap
    /// single-partition query and batches can use transactions, but writes are capped at the
    /// throughput of one physical partition. Correct for many warm counters.
    /// </summary>
    Colocated = 1,
}

/// <summary>How a writer picks which shard to increment (ADR-0004).</summary>
public enum ShardSelectionStrategy
{
    /// <summary>
    /// Hash of the process instance id. Combined with write-behind this gives each process sole
    /// ownership of one shard, which drives write conflicts to near zero. The default.
    /// </summary>
    InstanceAffinity = 0,

    /// <summary>Uniformly random shard per write. Best statistical spread for ephemeral writers.</summary>
    Random = 1,

    /// <summary>Hash of a caller-supplied affinity key, for a stable shard per business key.</summary>
    KeyHash = 2,
}

/// <summary>When an increment reaches durable storage (ADR-0008).</summary>
public enum Durability
{
    /// <summary>Every increment is written through to the store before the call completes.</summary>
    Immediate = 0,

    /// <summary>
    /// Increments accumulate in memory and are flushed periodically. Dramatically cheaper, but
    /// buffered deltas are lost if the process dies without a graceful shutdown.
    /// </summary>
    WriteBehind = 1,
}

/// <summary>Result of attempting to reserve an idempotency key (ADR-0007).</summary>
public enum IdempotencyOutcome
{
    /// <summary>First time this key has been seen; the caller owns the reservation and should apply the write.</summary>
    Reserved = 0,

    /// <summary>This key was already applied. The write must be skipped.</summary>
    AlreadyApplied = 1,

    /// <summary>
    /// A reservation exists but has not been committed and its lease has not expired. Another
    /// writer is mid-flight; the write must be skipped.
    /// </summary>
    InFlight = 2,
}
