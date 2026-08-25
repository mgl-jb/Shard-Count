using System.Collections.Concurrent;

namespace ShardedCounters.Stores;

/// <summary>
/// Process-local <see cref="IShardStore"/>. The default store, the reference oracle for tests,
/// and a legitimate production choice for counters that do not need to outlive the process.
/// </summary>
/// <remarks>
/// Increments use <see cref="Interlocked"/>, so this store never reports a conflict. That makes it
/// the baseline the Azure stores are compared against: a concurrency test that sums correctly here
/// and not there has found a real bug in the provider.
/// </remarks>
public sealed class InMemoryShardStore : IShardStore
{
    private readonly ConcurrentDictionary<string, ConcurrentDictionary<ShardAddress, Record>> _shards = new(StringComparer.Ordinal);
    private readonly ConcurrentDictionary<string, CounterMetadata> _metadata = new(StringComparer.Ordinal);
    private readonly TimeProvider _timeProvider;

    /// <summary>Creates the store using the system clock.</summary>
    public InMemoryShardStore() : this(TimeProvider.System)
    {
    }

    /// <summary>Creates the store with an injected clock, so TTL expiry is testable.</summary>
    public InMemoryShardStore(TimeProvider timeProvider)
    {
        ArgumentNullException.ThrowIfNull(timeProvider);
        _timeProvider = timeProvider;
    }

    /// <inheritdoc />
    public string Name => "InMemory";

    /// <inheritdoc />
    public Task IncrementAsync(ShardDelta delta, long epoch, TimeSpan? ttl, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(delta);
        cancellationToken.ThrowIfCancellationRequested();

        Apply(delta, epoch, ttl);
        return Task.CompletedTask;
    }

    /// <inheritdoc />
    public Task IncrementBatchAsync(
        IReadOnlyCollection<ShardDelta> deltas,
        long epoch,
        TimeSpan? ttl,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(deltas);
        cancellationToken.ThrowIfCancellationRequested();

        foreach (var delta in deltas)
        {
            Apply(delta, epoch, ttl);
        }

        return Task.CompletedTask;
    }

    /// <inheritdoc />
    public Task<long> SumAsync(CounterKey key, long epoch, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(key);
        cancellationToken.ThrowIfCancellationRequested();

        if (!_shards.TryGetValue(key.CounterId, out var byShard))
        {
            return Task.FromResult(0L);
        }

        var now = _timeProvider.GetUtcNow();
        var total = 0L;

        foreach (var (address, record) in byShard)
        {
            if (address.Epoch == epoch && !record.IsExpired(now))
            {
                total += Interlocked.Read(ref record.Value);
            }
        }

        return Task.FromResult(total);
    }

    /// <inheritdoc />
    public Task<IReadOnlyList<ShardValue>> ReadShardsAsync(
        CounterKey key,
        long epoch,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(key);
        cancellationToken.ThrowIfCancellationRequested();

        if (!_shards.TryGetValue(key.CounterId, out var byShard))
        {
            return Task.FromResult<IReadOnlyList<ShardValue>>([]);
        }

        var now = _timeProvider.GetUtcNow();

        var values = byShard
            .Where(pair => pair.Key.Epoch == epoch && !pair.Value.IsExpired(now))
            .OrderBy(pair => pair.Key.Shard)
            .Select(pair => new ShardValue(pair.Key.Shard, Interlocked.Read(ref pair.Value.Value), pair.Value.UpdatedAt))
            .ToList();

        return Task.FromResult<IReadOnlyList<ShardValue>>(values);
    }

    /// <inheritdoc />
    public Task<IReadOnlyList<BucketTotal>> ReadRangeAsync(
        CounterKey family,
        TimeGrain grain,
        DateTimeOffset from,
        DateTimeOffset to,
        long epoch,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(family);
        cancellationToken.ThrowIfCancellationRequested();

        var prefix = family.CounterId + CounterKey.Separator;
        var now = _timeProvider.GetUtcNow();
        var results = new List<BucketTotal>();

        foreach (var (counterId, byShard) in _shards)
        {
            if (!counterId.StartsWith(prefix, StringComparison.Ordinal))
            {
                continue;
            }

            var bucket = counterId[prefix.Length..];

            if (!TimeBucketResolver.TryParse(grain, bucket, out var start) || start < from || start >= to)
            {
                continue;
            }

            var total = byShard
                .Where(pair => pair.Key.Epoch == epoch && !pair.Value.IsExpired(now))
                .Sum(pair => Interlocked.Read(ref pair.Value.Value));

            results.Add(new BucketTotal(bucket, start, total));
        }

        results.Sort((left, right) => left.Start.CompareTo(right.Start));
        return Task.FromResult<IReadOnlyList<BucketTotal>>(results);
    }

    /// <inheritdoc />
    public Task<CounterMetadata> GetMetadataAsync(CounterKey family, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(family);
        cancellationToken.ThrowIfCancellationRequested();

        return Task.FromResult(
            _metadata.TryGetValue(family.CounterId, out var found)
                ? found
                : new CounterMetadata(family, ShardCount: 0, Epoch: 0, UpdatedAt: _timeProvider.GetUtcNow()));
    }

    /// <inheritdoc />
    public Task<CounterMetadata> UpdateMetadataAsync(
        CounterKey family,
        int shardCount,
        long epoch,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(family);
        cancellationToken.ThrowIfCancellationRequested();

        var proposed = new CounterMetadata(family, shardCount, epoch, _timeProvider.GetUtcNow());

        // Shard count only grows and epoch only advances, so a merge that keeps the maximum of each
        // is always safe and makes the update commutative under concurrency (ADR-0009, ADR-0011).
        var effective = _metadata.AddOrUpdate(
            family.CounterId,
            proposed,
            (_, existing) => new CounterMetadata(
                family,
                Math.Max(existing.ShardCount, shardCount),
                Math.Max(existing.Epoch, epoch),
                _timeProvider.GetUtcNow()));

        return Task.FromResult(effective);
    }

    /// <inheritdoc />
    public Task<int> PurgeStaleEpochsAsync(
        CounterKey family,
        long olderThanEpoch,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(family);
        cancellationToken.ThrowIfCancellationRequested();

        var prefix = family.CounterId;
        var removed = 0;

        foreach (var (counterId, byShard) in _shards)
        {
            if (!counterId.Equals(prefix, StringComparison.Ordinal) &&
                !counterId.StartsWith(prefix + CounterKey.Separator, StringComparison.Ordinal))
            {
                continue;
            }

            foreach (var address in byShard.Keys.Where(a => a.Epoch < olderThanEpoch).ToList())
            {
                if (byShard.TryRemove(address, out _))
                {
                    removed++;
                }
            }
        }

        return Task.FromResult(removed);
    }

    private void Apply(ShardDelta delta, long epoch, TimeSpan? ttl)
    {
        var byShard = _shards.GetOrAdd(delta.Key.CounterId, static _ => new ConcurrentDictionary<ShardAddress, Record>());
        var now = _timeProvider.GetUtcNow();

        var record = byShard.GetOrAdd(
            new ShardAddress(epoch, delta.Shard),
            _ => new Record { UpdatedAt = now, ExpiresAt = ttl is null ? null : now + ttl.Value });

        // A record that already expired is reused as a fresh zero rather than resurrecting a stale
        // total, which is what a TTL-honouring store would do.
        if (record.IsExpired(now))
        {
            Interlocked.Exchange(ref record.Value, 0);
        }

        checked
        {
            var current = Interlocked.Read(ref record.Value);

            if ((delta.Delta > 0 && current > long.MaxValue - delta.Delta) ||
                (delta.Delta < 0 && current < long.MinValue - delta.Delta))
            {
                throw new CounterOverflowException(delta.Key, current, delta.Delta);
            }
        }

        Interlocked.Add(ref record.Value, delta.Delta);
        record.UpdatedAt = now;

        if (ttl is not null)
        {
            record.ExpiresAt = now + ttl.Value;
        }
    }

    private readonly record struct ShardAddress(long Epoch, int Shard);

    private sealed class Record
    {
        internal long Value;

        internal DateTimeOffset UpdatedAt { get; set; }

        internal DateTimeOffset? ExpiresAt { get; set; }

        internal bool IsExpired(DateTimeOffset now) => ExpiresAt is { } expiry && now >= expiry;
    }
}
