namespace ShardedCounters;

/// <summary>
/// Persistence port for shard records and the per-family control record (ADR-0002).
/// </summary>
/// <remarks>
/// Deliberately narrow: everything interesting about the pattern — shard selection, buffering,
/// idempotency, bucketing, adaptation — lives above this interface so it can be tested at memory
/// speed. Provider-specific advantages such as Cosmos server-side <c>SUM</c> or Table
/// entity-group transactions are exploited inside implementations, not surfaced here.
/// <para>
/// Implementations must be thread-safe and must treat a missing shard record as a zero value that
/// is created on first write.
/// </para>
/// </remarks>
public interface IShardStore
{
    /// <summary>Short provider name, used in logs, metrics and diagnostics.</summary>
    string Name { get; }

    /// <summary>Applies a signed delta to one shard, creating the record if absent.</summary>
    Task IncrementAsync(ShardDelta delta, long epoch, TimeSpan? ttl, CancellationToken cancellationToken = default);

    /// <summary>
    /// Applies many deltas. Implementations should group by physical partition and use the
    /// provider's native batch or bulk facility.
    /// </summary>
    Task IncrementBatchAsync(
        IReadOnlyCollection<ShardDelta> deltas,
        long epoch,
        TimeSpan? ttl,
        CancellationToken cancellationToken = default);

    /// <summary>Aggregates every shard of <paramref name="key"/> at <paramref name="epoch"/>.</summary>
    Task<long> SumAsync(CounterKey key, long epoch, CancellationToken cancellationToken = default);

    /// <summary>Reads individual shard values, for skew diagnostics and compaction.</summary>
    Task<IReadOnlyList<ShardValue>> ReadShardsAsync(
        CounterKey key,
        long epoch,
        CancellationToken cancellationToken = default);

    /// <summary>
    /// Reads per-bucket totals for a counter family over a half-open UTC interval.
    /// Buckets with no data are omitted.
    /// </summary>
    Task<IReadOnlyList<BucketTotal>> ReadRangeAsync(
        CounterKey family,
        TimeGrain grain,
        DateTimeOffset from,
        DateTimeOffset to,
        long epoch,
        CancellationToken cancellationToken = default);

    /// <summary>
    /// Reads the control record, returning defaults when the counter has never been written.
    /// </summary>
    Task<CounterMetadata> GetMetadataAsync(CounterKey family, CancellationToken cancellationToken = default);

    /// <summary>
    /// Conditionally writes the control record. Returns the record actually in effect afterwards,
    /// which may be another writer's if this update lost the race — shard count only grows and
    /// epoch only advances, so losing the race is always safe.
    /// </summary>
    Task<CounterMetadata> UpdateMetadataAsync(
        CounterKey family,
        int shardCount,
        long epoch,
        CancellationToken cancellationToken = default);

    /// <summary>
    /// Permanently removes shard records for epochs older than <paramref name="olderThanEpoch"/>.
    /// Called by compaction, never on the request path.
    /// </summary>
    Task<int> PurgeStaleEpochsAsync(
        CounterKey family,
        long olderThanEpoch,
        CancellationToken cancellationToken = default);
}
