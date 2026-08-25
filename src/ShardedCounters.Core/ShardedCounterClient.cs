using System.Diagnostics;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using ShardedCounters.Internal;

namespace ShardedCounters;

/// <summary>
/// The sharded counter engine. Turns counter-level operations into shard-level storage calls,
/// applying shard selection, deduplication, buffering, caching and adaptive sharding along the way.
/// </summary>
public sealed class ShardedCounterClient : IShardedCounterClient, IAsyncDisposable
{
    private readonly IShardStore _store;
    private readonly IShardSelector _selector;
    private readonly ITotalCache _cache;
    private readonly IIdempotencyStore _idempotency;
    private readonly ShardCountRegistry _registry;
    private readonly WriteBehindBuffer? _buffer;
    private readonly ShardedCounterOptions _options;
    private readonly CounterTelemetry _telemetry;
    private readonly TimeProvider _timeProvider;
    private readonly ILogger<ShardedCounterClient> _logger;

    /// <summary>Creates the client. Normally resolved from dependency injection.</summary>
    public ShardedCounterClient(
        IShardStore store,
        IShardSelector selector,
        ITotalCache cache,
        IIdempotencyStore idempotency,
        IOptions<ShardedCounterOptions> options,
        CounterTelemetry telemetry,
        TimeProvider timeProvider,
        ILoggerFactory loggerFactory)
    {
        ArgumentNullException.ThrowIfNull(store);
        ArgumentNullException.ThrowIfNull(selector);
        ArgumentNullException.ThrowIfNull(cache);
        ArgumentNullException.ThrowIfNull(idempotency);
        ArgumentNullException.ThrowIfNull(options);
        ArgumentNullException.ThrowIfNull(telemetry);
        ArgumentNullException.ThrowIfNull(timeProvider);
        ArgumentNullException.ThrowIfNull(loggerFactory);

        _store = store;
        _selector = selector;
        _cache = cache;
        _idempotency = idempotency;
        _options = options.Value;
        _telemetry = telemetry;
        _timeProvider = timeProvider;
        _logger = loggerFactory.CreateLogger<ShardedCounterClient>();

        _options.Validate();

        _registry = new ShardCountRegistry(
            store, options, telemetry, timeProvider, loggerFactory.CreateLogger<ShardCountRegistry>());

        if (_options.Durability == Durability.WriteBehind)
        {
            _buffer = new WriteBehindBuffer(_options.MaxBufferedCounters);
            _telemetry.TrackPendingCounters(() => _buffer.PendingCount);
        }
    }

    /// <inheritdoc />
    public async Task<IncrementResult> IncrementAsync(
        CounterKey key,
        long delta = 1,
        IncrementOptions? options = null,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(key);

        var started = _timeProvider.GetTimestamp();
        var resolved = Resolve(key, options?.BucketAt);
        var family = resolved.Family;

        using var activity = CounterTelemetry.ActivitySource.StartActivity("ShardedCounters.Increment");
        activity?.SetTag("counter.id", resolved.CounterId);
        activity?.SetTag("counter.namespace", resolved.Namespace);
        activity?.SetTag("counter.delta", delta);

        var metadata = await _registry.GetAsync(family, cancellationToken).ConfigureAwait(false);
        activity?.SetTag("counter.epoch", metadata.Epoch);
        activity?.SetTag("counter.shard_count", metadata.ShardCount);

        // A zero delta still costs a round trip and changes nothing, so short-circuit it.
        if (delta == 0)
        {
            return new IncrementResult(resolved, Shard: -1, Delta: 0, Deduplicated: false, Buffered: false);
        }

        var dedupeKey = options?.IdempotencyKey is { Length: > 0 } idempotencyKey
            ? BuildDedupeKey(family, idempotencyKey)
            : null;

        if (dedupeKey is not null)
        {
            var outcome = await _idempotency
                .TryReserveAsync(dedupeKey, _options.IdempotencyLease, _options.IdempotencyRetention, cancellationToken)
                .ConfigureAwait(false);

            if (outcome != IdempotencyOutcome.Reserved)
            {
                _telemetry.Deduplicated.Add(
                    1,
                    new KeyValuePair<string, object?>("counter", resolved.Name),
                    new KeyValuePair<string, object?>("outcome", outcome.ToString()));

                activity?.SetTag("counter.deduplicated", true);

                return new IncrementResult(resolved, Shard: -1, delta, Deduplicated: true, Buffered: false);
            }
        }

        var shard = _selector.Select(resolved, metadata.ShardCount, options?.AffinityKey);
        var buffered = false;

        try
        {
            // Deduplicated writes must be durable before the reservation is committed, so an
            // idempotency key always forces write-through regardless of the durability setting.
            var useBuffer = _buffer is not null
                && options?.ForceImmediate != true
                && dedupeKey is null;

            if (useBuffer && _buffer!.TryAdd(resolved, shard, metadata.Epoch, delta))
            {
                buffered = true;
            }
            else
            {
                shard = await WriteWithSheddingAsync(
                    resolved, family, shard, delta, metadata, cancellationToken).ConfigureAwait(false);
            }

            if (dedupeKey is not null)
            {
                await _idempotency
                    .CommitAsync(dedupeKey, _options.IdempotencyRetention, cancellationToken)
                    .ConfigureAwait(false);
            }
        }
        catch
        {
            if (dedupeKey is not null)
            {
                // Release the reservation so a retry is not blocked for the whole lease window.
                await _idempotency.AbandonAsync(dedupeKey, CancellationToken.None).ConfigureAwait(false);
            }

            throw;
        }

        await _cache.AdjustAsync(CacheKey(resolved, metadata.Epoch), delta, cancellationToken).ConfigureAwait(false);

        _telemetry.Increments.Add(
            1,
            new KeyValuePair<string, object?>("counter", resolved.Name),
            new KeyValuePair<string, object?>("namespace", resolved.Namespace),
            new KeyValuePair<string, object?>("buffered", buffered));

        _telemetry.DeltaApplied.Add(Math.Abs(delta), new KeyValuePair<string, object?>("counter", resolved.Name));
        _telemetry.IncrementDuration.Record(_timeProvider.GetElapsedTime(started).TotalMilliseconds);

        activity?.SetTag("counter.shard", shard);
        activity?.SetTag("counter.buffered", buffered);

        return new IncrementResult(resolved, shard, delta, Deduplicated: false, buffered);
    }

    /// <inheritdoc />
    public async Task<IReadOnlyList<IncrementResult>> IncrementBatchAsync(
        IReadOnlyCollection<CounterIncrement> increments,
        IncrementOptions? options = null,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(increments);

        if (increments.Count == 0)
        {
            return [];
        }

        using var activity = CounterTelemetry.ActivitySource.StartActivity("ShardedCounters.IncrementBatch");
        activity?.SetTag("counter.batch_size", increments.Count);

        // Coalesce before touching storage: a batch that hits the same counter many times should
        // cost one shard write, not one per entry.
        var coalesced = new Dictionary<(string CounterId, int Shard, long Epoch), Accumulator>();
        var results = new List<IncrementResult>(increments.Count);

        foreach (var increment in increments)
        {
            var resolved = Resolve(increment.Key, options?.BucketAt);
            var metadata = await _registry.GetAsync(resolved.Family, cancellationToken).ConfigureAwait(false);

            if (increment.Delta == 0)
            {
                results.Add(new IncrementResult(resolved, -1, 0, Deduplicated: false, Buffered: false));
                continue;
            }

            var shard = _selector.Select(resolved, metadata.ShardCount, increment.AffinityKey);
            var slot = (resolved.CounterId, shard, metadata.Epoch);

            if (coalesced.TryGetValue(slot, out var existing))
            {
                existing.Delta += increment.Delta;
            }
            else
            {
                coalesced[slot] = new Accumulator(resolved, increment.Delta);
            }

            results.Add(new IncrementResult(resolved, shard, increment.Delta, Deduplicated: false, Buffered: false));
        }

        foreach (var group in coalesced.GroupBy(pair => pair.Key.Epoch))
        {
            var deltas = group
                .Select(pair => new ShardDelta(pair.Value.Key, pair.Key.Shard, pair.Value.Delta))
                .ToList();

            await _store
                .IncrementBatchAsync(deltas, group.Key, _options.ItemTimeToLive, cancellationToken)
                .ConfigureAwait(false);

            foreach (var delta in deltas)
            {
                await _cache
                    .AdjustAsync(CacheKey(delta.Key, group.Key), delta.Delta, cancellationToken)
                    .ConfigureAwait(false);
            }
        }

        _telemetry.Increments.Add(increments.Count, new KeyValuePair<string, object?>("mode", "batch"));
        return results;
    }

    /// <inheritdoc />
    public async Task<CounterTotal> GetAsync(
        CounterKey key,
        ReadConsistency consistency = ReadConsistency.Cached,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(key);

        var started = _timeProvider.GetTimestamp();
        var resolved = Resolve(key, bucketAt: null);
        var metadata = await _registry.GetAsync(resolved.Family, cancellationToken).ConfigureAwait(false);

        using var activity = CounterTelemetry.ActivitySource.StartActivity("ShardedCounters.Get");
        activity?.SetTag("counter.id", resolved.CounterId);
        activity?.SetTag("counter.consistency", consistency.ToString());

        var cacheKey = CacheKey(resolved, metadata.Epoch);

        if (consistency == ReadConsistency.Cached)
        {
            var cached = await _cache.TryGetAsync(cacheKey, cancellationToken).ConfigureAwait(false);

            if (cached is { } hit)
            {
                _telemetry.CacheHits.Add(1, new KeyValuePair<string, object?>("counter", resolved.Name));
                _telemetry.ReadDuration.Record(_timeProvider.GetElapsedTime(started).TotalMilliseconds);
                activity?.SetTag("counter.cache_hit", true);

                return new CounterTotal(
                    resolved, Floor(hit), metadata.ShardCount, _timeProvider.GetUtcNow(), TotalSource.Cache);
            }

            _telemetry.CacheMisses.Add(1, new KeyValuePair<string, object?>("counter", resolved.Name));
        }

        var total = await _store.SumAsync(resolved, metadata.Epoch, cancellationToken).ConfigureAwait(false);
        await _cache.SetAsync(cacheKey, total, JitteredCacheTtl(), cancellationToken).ConfigureAwait(false);

        _telemetry.ReadDuration.Record(_timeProvider.GetElapsedTime(started).TotalMilliseconds);
        activity?.SetTag("counter.cache_hit", false);
        activity?.SetTag("counter.total", total);

        return new CounterTotal(
            resolved, Floor(total), metadata.ShardCount, _timeProvider.GetUtcNow(), TotalSource.Store);
    }

    /// <inheritdoc />
    public async Task<IReadOnlyList<CounterTotal>> GetBatchAsync(
        IReadOnlyCollection<CounterKey> keys,
        ReadConsistency consistency = ReadConsistency.Cached,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(keys);

        if (keys.Count == 0)
        {
            return [];
        }

        var reads = keys.Select(key => GetAsync(key, consistency, cancellationToken));
        return await Task.WhenAll(reads).ConfigureAwait(false);
    }

    /// <inheritdoc />
    public async Task<CounterMetadata> GetMetadataAsync(
        CounterKey family,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(family);

        return await _registry.GetAsync(family.Family, cancellationToken).ConfigureAwait(false);
    }

    /// <inheritdoc />
    public async Task<IReadOnlyList<ShardValue>> GetShardsAsync(
        CounterKey key,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(key);

        var resolved = Resolve(key, bucketAt: null);
        var metadata = await _registry.GetAsync(resolved.Family, cancellationToken).ConfigureAwait(false);

        return await _store.ReadShardsAsync(resolved, metadata.Epoch, cancellationToken).ConfigureAwait(false);
    }

    /// <inheritdoc />
    public async Task<CounterRange> GetRangeAsync(
        CounterKey family,
        TimeGrain grain,
        DateTimeOffset from,
        DateTimeOffset to,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(family);

        if (grain == TimeGrain.None)
        {
            throw new ArgumentException("A range read needs a bucketed grain.", nameof(grain));
        }

        if (to <= from)
        {
            throw new ArgumentException("The range end must be after its start.", nameof(to));
        }

        var root = family.Family;
        var metadata = await _registry.GetAsync(root, cancellationToken).ConfigureAwait(false);

        using var activity = CounterTelemetry.ActivitySource.StartActivity("ShardedCounters.GetRange");
        activity?.SetTag("counter.id", root.CounterId);
        activity?.SetTag("counter.grain", grain.ToString());

        var buckets = await _store
            .ReadRangeAsync(root, grain, from, to, metadata.Epoch, cancellationToken)
            .ConfigureAwait(false);

        if (_options.FloorAtZero)
        {
            buckets = buckets.Select(b => b with { Value = Floor(b.Value) }).ToList();
        }

        return new CounterRange(root, grain, from, to, buckets);
    }

    /// <inheritdoc />
    public async Task ResetAsync(CounterKey family, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(family);

        var root = family.Family;
        var previous = await _registry.GetAsync(root, cancellationToken).ConfigureAwait(false);

        // Flush first so buffered pre-reset deltas are not silently discarded by the epoch bump.
        await FlushAsync(cancellationToken).ConfigureAwait(false);

        var updated = await _registry.BumpEpochAsync(root, cancellationToken).ConfigureAwait(false);

        await _cache.RemoveAsync(CacheKey(root, previous.Epoch), cancellationToken).ConfigureAwait(false);
        await _cache.RemoveAsync(CacheKey(root, updated.Epoch), cancellationToken).ConfigureAwait(false);

        _logger.LogInformation(
            "Reset counter {CounterId} by advancing epoch {Previous} to {Current}.",
            root.CounterId,
            previous.Epoch,
            updated.Epoch);
    }

    /// <inheritdoc />
    public async Task FlushAsync(CancellationToken cancellationToken = default)
    {
        if (_buffer is null)
        {
            return;
        }

        var batches = _buffer.Drain();

        if (batches.Count == 0)
        {
            return;
        }

        using var activity = CounterTelemetry.ActivitySource.StartActivity("ShardedCounters.Flush");

        foreach (var batch in batches)
        {
            try
            {
                await _store
                    .IncrementBatchAsync(batch.Deltas, batch.Epoch, _options.ItemTimeToLive, cancellationToken)
                    .ConfigureAwait(false);

                _telemetry.FlushBatchSize.Record(batch.Deltas.Count);
            }
            catch
            {
                // Put the deltas back so the next tick retries them rather than losing them.
                _buffer.Restore(batch);
                throw;
            }
        }

        activity?.SetTag("counter.flush_batches", batches.Count);
    }

    /// <inheritdoc />
    public async ValueTask DisposeAsync()
    {
        try
        {
            await FlushAsync(CancellationToken.None).ConfigureAwait(false);
        }
        catch (Exception ex)
        {
            _logger.LogError(ex, "Final write-behind flush failed during disposal; buffered deltas were lost.");
        }
    }

    /// <summary>
    /// Writes a shard, moving to a different shard when one proves too contended.
    /// </summary>
    /// <remarks>
    /// Shedding matters because retrying the same contended record is what turns a hot shard into a
    /// livelock: every writer backs off and returns to the same conflict. Moving to another shard
    /// resolves the contention immediately, and the recorded conflict feeds adaptive growth so the
    /// counter widens if the pressure persists.
    /// </remarks>
    private async Task<int> WriteWithSheddingAsync(
        CounterKey key,
        CounterKey family,
        int shard,
        long delta,
        CounterMetadata metadata,
        CancellationToken cancellationToken)
    {
        var attempt = 0;

        while (true)
        {
            try
            {
                await _store
                    .IncrementAsync(new ShardDelta(key, shard, delta), metadata.Epoch, _options.ItemTimeToLive, cancellationToken)
                    .ConfigureAwait(false);

                _registry.RecordSuccess(family);
                await _registry.MaybeGrowAsync(family, cancellationToken).ConfigureAwait(false);
                return shard;
            }
            catch (ShardContentionException) when (attempt < _options.MaxShedAttempts && metadata.ShardCount > 1)
            {
                attempt++;
                _registry.RecordConflict(family);

                _telemetry.Sheds.Add(
                    1,
                    new KeyValuePair<string, object?>("counter", key.Name),
                    new KeyValuePair<string, object?>("attempt", attempt));

                // Probe the next shard rather than re-rolling at random. A random retry can land
                // back on a shard that is already hot — repeatedly — whereas probing visits a
                // distinct record every attempt, so a counter with any uncontended shard within
                // the shed budget is guaranteed to find one.
                shard = (shard + 1) % metadata.ShardCount;

                _logger.LogDebug(
                    "Shed write for {CounterId} to shard {Shard} after contention (attempt {Attempt}).",
                    key.CounterId,
                    shard,
                    attempt);

                await _registry.MaybeGrowAsync(family, cancellationToken).ConfigureAwait(false);
            }
            catch (ShardContentionException)
            {
                _registry.RecordConflict(family);
                await _registry.MaybeGrowAsync(family, cancellationToken).ConfigureAwait(false);
                throw;
            }
        }
    }

    /// <summary>Applies the configured grain to a key that does not already carry a bucket.</summary>
    private CounterKey Resolve(CounterKey key, DateTimeOffset? bucketAt)
    {
        if (_options.Grain == TimeGrain.None || key.Bucket is not null)
        {
            return key;
        }

        var instant = bucketAt ?? _timeProvider.GetUtcNow();
        return key.WithBucket(_options.Grain, TimeBucketResolver.Format(_options.Grain, instant));
    }

    /// <summary>
    /// Builds the cache key. The epoch is part of it so a reset cannot serve a pre-reset total
    /// from cache (ADR-0011).
    /// </summary>
    private static string CacheKey(CounterKey key, long epoch) => $"{key.CounterId}|e{epoch}";

    /// <summary>
    /// Scopes a deduplication key to the counter family rather than the bucket, so a client retry
    /// that crosses a bucket boundary is still recognised as the same logical operation.
    /// </summary>
    private static string BuildDedupeKey(CounterKey family, string idempotencyKey) =>
        $"{family.CounterId}|{idempotencyKey}";

    private long Floor(long value) => _options.FloorAtZero && value < 0 ? 0 : value;

    private TimeSpan JitteredCacheTtl()
    {
        if (_options.CacheTtlJitter <= 0)
        {
            return _options.CacheTtl;
        }

        var jitter = 1.0 + (Random.Shared.NextDouble() * _options.CacheTtlJitter);
        return TimeSpan.FromTicks((long)(_options.CacheTtl.Ticks * jitter));
    }

    private sealed class Accumulator(CounterKey key, long delta)
    {
        internal CounterKey Key { get; } = key;

        internal long Delta { get; set; } = delta;
    }
}
