namespace ShardedCounters;

/// <summary>
/// The façade callers use. Hides shard selection, buffering, deduplication, caching and
/// adaptation behind counter-level operations.
/// </summary>
public interface IShardedCounterClient
{
    /// <summary>Adds <paramref name="delta"/> to a counter.</summary>
    /// <param name="key">Counter to increment. Pass a family key to let the configured grain bucket it.</param>
    /// <param name="delta">Signed amount. Negative values decrement.</param>
    /// <param name="options">Per-call overrides such as an idempotency key or explicit timestamp.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    Task<IncrementResult> IncrementAsync(
        CounterKey key,
        long delta = 1,
        IncrementOptions? options = null,
        CancellationToken cancellationToken = default);

    /// <summary>Applies many increments, coalescing them per counter and batching per partition.</summary>
    Task<IReadOnlyList<IncrementResult>> IncrementBatchAsync(
        IReadOnlyCollection<CounterIncrement> increments,
        IncrementOptions? options = null,
        CancellationToken cancellationToken = default);

    /// <summary>Reads a counter total.</summary>
    Task<CounterTotal> GetAsync(
        CounterKey key,
        ReadConsistency consistency = ReadConsistency.Cached,
        CancellationToken cancellationToken = default);

    /// <summary>Reads several totals concurrently.</summary>
    Task<IReadOnlyList<CounterTotal>> GetBatchAsync(
        IReadOnlyCollection<CounterKey> keys,
        ReadConsistency consistency = ReadConsistency.Cached,
        CancellationToken cancellationToken = default);

    /// <summary>
    /// Reads the shard count and epoch currently in effect for a counter family.
    /// </summary>
    /// <remarks>
    /// Reports the values the client is actually routing by, which is not always what is stored:
    /// a counter that has never grown has no persisted control record and runs on the configured
    /// initial shard count. Exposed because the shard count is the first thing you need when
    /// diagnosing skew or deciding whether a counter is wide enough.
    /// </remarks>
    Task<CounterMetadata> GetMetadataAsync(CounterKey family, CancellationToken cancellationToken = default);

    /// <summary>Reads individual shard values, for skew and contention diagnostics.</summary>
    Task<IReadOnlyList<ShardValue>> GetShardsAsync(CounterKey key, CancellationToken cancellationToken = default);

    /// <summary>Reads per-bucket totals over a half-open UTC interval.</summary>
    Task<CounterRange> GetRangeAsync(
        CounterKey family,
        TimeGrain grain,
        DateTimeOffset from,
        DateTimeOffset to,
        CancellationToken cancellationToken = default);

    /// <summary>
    /// Resets a counter family to zero by advancing its epoch. Race-free against concurrent
    /// writers, and O(1) regardless of shard count (ADR-0011).
    /// </summary>
    Task ResetAsync(CounterKey family, CancellationToken cancellationToken = default);

    /// <summary>
    /// Drains the write-behind buffer. A no-op under <see cref="Durability.Immediate"/>.
    /// </summary>
    Task FlushAsync(CancellationToken cancellationToken = default);
}

/// <summary>Per-call overrides for an increment.</summary>
public sealed record IncrementOptions
{
    /// <summary>
    /// Deduplication key. When set, a replay within the retention window is suppressed.
    /// Honoured only under <see cref="Durability.Immediate"/>; see ADR-0008.
    /// </summary>
    public string? IdempotencyKey { get; init; }

    /// <summary>Routing hint for <see cref="ShardSelectionStrategy.KeyHash"/>.</summary>
    public string? AffinityKey { get; init; }

    /// <summary>
    /// Timestamp deciding which time bucket receives the delta. Defaults to now. Supplying an
    /// older instant lets late-arriving events land in the bucket they belong to.
    /// </summary>
    public DateTimeOffset? BucketAt { get; init; }

    /// <summary>Forces write-through for this call even when write-behind is configured.</summary>
    public bool ForceImmediate { get; init; }
}
