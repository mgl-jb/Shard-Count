using ShardedCounters.Stores;

namespace ShardedCounters.UnitTests;

/// <summary>
/// Wraps a real store and injects contention on a chosen shard, so shedding and adaptive growth
/// can be exercised without a live Azure service.
/// </summary>
internal sealed class ContendedShardStore : IShardStore
{
    private readonly IShardStore _inner;
    private readonly Func<int, bool> _shouldConflict;
    private int _conflicts;

    internal ContendedShardStore(IShardStore inner, Func<int, bool> shouldConflict)
    {
        _inner = inner;
        _shouldConflict = shouldConflict;
    }

    internal int Conflicts => Volatile.Read(ref _conflicts);

    public string Name => "Contended";

    public Task IncrementAsync(ShardDelta delta, long epoch, TimeSpan? ttl, CancellationToken cancellationToken = default)
    {
        if (_shouldConflict(delta.Shard))
        {
            Interlocked.Increment(ref _conflicts);
            throw new ShardContentionException(delta.Key, attempts: 8);
        }

        return _inner.IncrementAsync(delta, epoch, ttl, cancellationToken);
    }

    public Task IncrementBatchAsync(
        IReadOnlyCollection<ShardDelta> deltas, long epoch, TimeSpan? ttl, CancellationToken cancellationToken = default) =>
        _inner.IncrementBatchAsync(deltas, epoch, ttl, cancellationToken);

    public Task<long> SumAsync(CounterKey key, long epoch, CancellationToken cancellationToken = default) =>
        _inner.SumAsync(key, epoch, cancellationToken);

    public Task<IReadOnlyList<ShardValue>> ReadShardsAsync(CounterKey key, long epoch, CancellationToken cancellationToken = default) =>
        _inner.ReadShardsAsync(key, epoch, cancellationToken);

    public Task<IReadOnlyList<BucketTotal>> ReadRangeAsync(
        CounterKey family, TimeGrain grain, DateTimeOffset from, DateTimeOffset to, long epoch,
        CancellationToken cancellationToken = default) =>
        _inner.ReadRangeAsync(family, grain, from, to, epoch, cancellationToken);

    public Task<CounterMetadata> GetMetadataAsync(CounterKey family, CancellationToken cancellationToken = default) =>
        _inner.GetMetadataAsync(family, cancellationToken);

    public Task<CounterMetadata> UpdateMetadataAsync(
        CounterKey family, int shardCount, long epoch, CancellationToken cancellationToken = default) =>
        _inner.UpdateMetadataAsync(family, shardCount, epoch, cancellationToken);

    public Task<int> PurgeStaleEpochsAsync(CounterKey family, long olderThanEpoch, CancellationToken cancellationToken = default) =>
        _inner.PurgeStaleEpochsAsync(family, olderThanEpoch, cancellationToken);
}

/// <summary>Counts store calls, so tests can assert that coalescing actually reduced write volume.</summary>
internal sealed class CountingShardStore : IShardStore
{
    private readonly IShardStore _inner;
    private int _increments;
    private int _batches;
    private int _batchedDeltas;

    internal CountingShardStore(IShardStore inner) => _inner = inner;

    internal int Increments => Volatile.Read(ref _increments);

    internal int Batches => Volatile.Read(ref _batches);

    internal int BatchedDeltas => Volatile.Read(ref _batchedDeltas);

    public string Name => "Counting";

    public Task IncrementAsync(ShardDelta delta, long epoch, TimeSpan? ttl, CancellationToken cancellationToken = default)
    {
        Interlocked.Increment(ref _increments);
        return _inner.IncrementAsync(delta, epoch, ttl, cancellationToken);
    }

    public Task IncrementBatchAsync(
        IReadOnlyCollection<ShardDelta> deltas, long epoch, TimeSpan? ttl, CancellationToken cancellationToken = default)
    {
        Interlocked.Increment(ref _batches);
        Interlocked.Add(ref _batchedDeltas, deltas.Count);
        return _inner.IncrementBatchAsync(deltas, epoch, ttl, cancellationToken);
    }

    public Task<long> SumAsync(CounterKey key, long epoch, CancellationToken cancellationToken = default) =>
        _inner.SumAsync(key, epoch, cancellationToken);

    public Task<IReadOnlyList<ShardValue>> ReadShardsAsync(CounterKey key, long epoch, CancellationToken cancellationToken = default) =>
        _inner.ReadShardsAsync(key, epoch, cancellationToken);

    public Task<IReadOnlyList<BucketTotal>> ReadRangeAsync(
        CounterKey family, TimeGrain grain, DateTimeOffset from, DateTimeOffset to, long epoch,
        CancellationToken cancellationToken = default) =>
        _inner.ReadRangeAsync(family, grain, from, to, epoch, cancellationToken);

    public Task<CounterMetadata> GetMetadataAsync(CounterKey family, CancellationToken cancellationToken = default) =>
        _inner.GetMetadataAsync(family, cancellationToken);

    public Task<CounterMetadata> UpdateMetadataAsync(
        CounterKey family, int shardCount, long epoch, CancellationToken cancellationToken = default) =>
        _inner.UpdateMetadataAsync(family, shardCount, epoch, cancellationToken);

    public Task<int> PurgeStaleEpochsAsync(CounterKey family, long olderThanEpoch, CancellationToken cancellationToken = default) =>
        _inner.PurgeStaleEpochsAsync(family, olderThanEpoch, cancellationToken);
}

/// <summary>Fails every operation, standing in for a cache outage.</summary>
internal sealed class BrokenTotalCache : ITotalCache
{
    public string Name => "Broken";

    public ValueTask<long?> TryGetAsync(string counterId, CancellationToken cancellationToken = default) =>
        throw new InvalidOperationException("Cache is down.");

    public ValueTask SetAsync(string counterId, long value, TimeSpan ttl, CancellationToken cancellationToken = default) =>
        throw new InvalidOperationException("Cache is down.");

    public ValueTask AdjustAsync(string counterId, long delta, CancellationToken cancellationToken = default) =>
        throw new InvalidOperationException("Cache is down.");

    public ValueTask RemoveAsync(string counterId, CancellationToken cancellationToken = default) =>
        throw new InvalidOperationException("Cache is down.");
}

/// <summary>A store whose writes always fail, used to prove a failed flush does not lose deltas.</summary>
internal sealed class FailingShardStore : IShardStore
{
    private readonly InMemoryShardStore _inner = new();

    internal bool Fail { get; set; } = true;

    public string Name => "Failing";

    public Task IncrementAsync(ShardDelta delta, long epoch, TimeSpan? ttl, CancellationToken cancellationToken = default) =>
        Fail ? throw new InvalidOperationException("Store is down.") : _inner.IncrementAsync(delta, epoch, ttl, cancellationToken);

    public Task IncrementBatchAsync(
        IReadOnlyCollection<ShardDelta> deltas, long epoch, TimeSpan? ttl, CancellationToken cancellationToken = default) =>
        Fail ? throw new InvalidOperationException("Store is down.") : _inner.IncrementBatchAsync(deltas, epoch, ttl, cancellationToken);

    public Task<long> SumAsync(CounterKey key, long epoch, CancellationToken cancellationToken = default) =>
        _inner.SumAsync(key, epoch, cancellationToken);

    public Task<IReadOnlyList<ShardValue>> ReadShardsAsync(CounterKey key, long epoch, CancellationToken cancellationToken = default) =>
        _inner.ReadShardsAsync(key, epoch, cancellationToken);

    public Task<IReadOnlyList<BucketTotal>> ReadRangeAsync(
        CounterKey family, TimeGrain grain, DateTimeOffset from, DateTimeOffset to, long epoch,
        CancellationToken cancellationToken = default) =>
        _inner.ReadRangeAsync(family, grain, from, to, epoch, cancellationToken);

    public Task<CounterMetadata> GetMetadataAsync(CounterKey family, CancellationToken cancellationToken = default) =>
        _inner.GetMetadataAsync(family, cancellationToken);

    public Task<CounterMetadata> UpdateMetadataAsync(
        CounterKey family, int shardCount, long epoch, CancellationToken cancellationToken = default) =>
        _inner.UpdateMetadataAsync(family, shardCount, epoch, cancellationToken);

    public Task<int> PurgeStaleEpochsAsync(CounterKey family, long olderThanEpoch, CancellationToken cancellationToken = default) =>
        _inner.PurgeStaleEpochsAsync(family, olderThanEpoch, cancellationToken);
}
