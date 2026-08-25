namespace ShardedCounters;

/// <summary>A pending change to one shard of one counter.</summary>
/// <param name="Key">Counter the shard belongs to.</param>
/// <param name="Shard">Zero-based shard ordinal.</param>
/// <param name="Delta">Signed amount to add.</param>
public sealed record ShardDelta(CounterKey Key, int Shard, long Delta);

/// <summary>The stored value of a single shard, as returned by diagnostics reads.</summary>
/// <param name="Shard">Zero-based shard ordinal.</param>
/// <param name="Value">Current value of this shard. May legitimately be negative.</param>
/// <param name="UpdatedAt">When the shard was last written.</param>
public sealed record ShardValue(int Shard, long Value, DateTimeOffset UpdatedAt);

/// <summary>An aggregated counter total.</summary>
/// <param name="Key">Counter that was read.</param>
/// <param name="Value">Sum across all shards of the current epoch.</param>
/// <param name="ShardCount">Shard count in effect when the total was computed.</param>
/// <param name="AsOf">When the total was computed.</param>
/// <param name="Source">Where the value came from.</param>
public sealed record CounterTotal(
    CounterKey Key,
    long Value,
    int ShardCount,
    DateTimeOffset AsOf,
    TotalSource Source);

/// <summary>Where an aggregated total was served from.</summary>
public enum TotalSource
{
    /// <summary>Aggregated directly from the shard records.</summary>
    Store = 0,

    /// <summary>Served from the total cache, bounded stale by the cache TTL.</summary>
    Cache = 1,

    /// <summary>Served from a precomputed rollup record.</summary>
    Rollup = 2,
}

/// <summary>Total for one time bucket.</summary>
/// <param name="Bucket">Bucket label, for example <c>2026-08-25T14</c>.</param>
/// <param name="Start">Inclusive UTC start of the bucket.</param>
/// <param name="Value">Sum across the bucket's shards.</param>
public sealed record BucketTotal(string Bucket, DateTimeOffset Start, long Value);

/// <summary>A contiguous range of bucketed totals.</summary>
/// <param name="Key">Counter family that was read.</param>
/// <param name="Grain">Bucket granularity.</param>
/// <param name="From">Inclusive UTC lower bound.</param>
/// <param name="To">Exclusive UTC upper bound.</param>
/// <param name="Buckets">Buckets that hold data, ordered chronologically. Empty buckets are omitted.</param>
public sealed record CounterRange(
    CounterKey Key,
    TimeGrain Grain,
    DateTimeOffset From,
    DateTimeOffset To,
    IReadOnlyList<BucketTotal> Buckets)
{
    /// <summary>Sum across every bucket in the range.</summary>
    public long Total => Buckets.Sum(b => b.Value);
}

/// <summary>
/// Per-counter-family control record holding the adaptive shard count and the reset epoch.
/// </summary>
/// <param name="Family">Counter family, always without a bucket.</param>
/// <param name="ShardCount">Current shard count. Only ever grows (ADR-0009).</param>
/// <param name="Epoch">Current epoch. Incremented by a reset (ADR-0011).</param>
/// <param name="UpdatedAt">When the record was last written.</param>
public sealed record CounterMetadata(CounterKey Family, int ShardCount, long Epoch, DateTimeOffset UpdatedAt);

/// <summary>Outcome of a single increment.</summary>
/// <param name="Key">Counter that was incremented.</param>
/// <param name="Shard">Shard the delta was routed to.</param>
/// <param name="Delta">Signed amount applied.</param>
/// <param name="Deduplicated">
/// <see langword="true"/> when an idempotency key suppressed the write because it had already
/// been applied or was in flight.
/// </param>
/// <param name="Buffered">
/// <see langword="true"/> when the delta was accepted into the write-behind buffer rather than
/// written through to the store.
/// </param>
public sealed record IncrementResult(
    CounterKey Key,
    int Shard,
    long Delta,
    bool Deduplicated,
    bool Buffered)
{
    /// <summary><see langword="true"/> when the delta actually changed counter state.</summary>
    public bool Applied => !Deduplicated;
}

/// <summary>One entry in a batch increment.</summary>
/// <param name="Key">Counter to increment.</param>
/// <param name="Delta">Signed amount to add.</param>
/// <param name="AffinityKey">Optional routing key, used only by <see cref="ShardSelectionStrategy.KeyHash"/>.</param>
public sealed record CounterIncrement(CounterKey Key, long Delta, string? AffinityKey = null);
