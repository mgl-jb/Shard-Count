using System.Collections.Concurrent;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

namespace ShardedCounters.Internal;

/// <summary>
/// Owns each counter family's shard count and epoch, caches them, and grows the shard count when
/// contention says the current one is too small (ADR-0009, ADR-0011).
/// </summary>
/// <remarks>
/// The safety property that makes adaptive sharding workable: <b>the shard count only ever grows,
/// and readers aggregate every shard record they find rather than iterating <c>0..shardCount</c></b>.
/// A writer holding a stale, smaller count therefore writes to a shard the reader will still see,
/// and a writer holding a stale, larger count writes to a shard that simply did not exist yet.
/// Neither can lose a value, so the count needs no coordination.
/// </remarks>
internal sealed class ShardCountRegistry
{
    private readonly IShardStore _store;
    private readonly ShardedCounterOptions _options;
    private readonly CounterTelemetry _telemetry;
    private readonly TimeProvider _timeProvider;
    private readonly ILogger<ShardCountRegistry> _logger;
    private readonly ConcurrentDictionary<string, Entry> _cache = new(StringComparer.Ordinal);

    internal ShardCountRegistry(
        IShardStore store,
        IOptions<ShardedCounterOptions> options,
        CounterTelemetry telemetry,
        TimeProvider timeProvider,
        ILogger<ShardCountRegistry> logger)
    {
        _store = store;
        _options = options.Value;
        _telemetry = telemetry;
        _timeProvider = timeProvider;
        _logger = logger;
    }

    /// <summary>
    /// Returns the shard count and epoch in effect for a counter family, reading through to the
    /// store when the cached copy has aged out.
    /// </summary>
    internal async ValueTask<CounterMetadata> GetAsync(CounterKey family, CancellationToken cancellationToken)
    {
        var now = _timeProvider.GetUtcNow();

        if (_cache.TryGetValue(family.CounterId, out var cached) && now < cached.ExpiresAt)
        {
            return cached.Metadata;
        }

        var stored = await _store.GetMetadataAsync(family, cancellationToken).ConfigureAwait(false);

        // A counter that has never been written has no control record; seed it lazily rather than
        // requiring an explicit create step.
        if (stored.ShardCount <= 0)
        {
            stored = stored with { ShardCount = _options.InitialShardCount };
        }

        Cache(family, stored, now);
        return stored;
    }

    /// <summary>Records a successful write, which dilutes the observed conflict ratio.</summary>
    internal void RecordSuccess(CounterKey family) => Sample(family, conflicted: false);

    /// <summary>Records a conflicted write, the signal that may trigger growth.</summary>
    internal void RecordConflict(CounterKey family)
    {
        _telemetry.Conflicts.Add(
            1,
            new KeyValuePair<string, object?>("counter", family.Name),
            new KeyValuePair<string, object?>("namespace", family.Namespace));

        Sample(family, conflicted: true);
    }

    /// <summary>
    /// Grows the shard count if the sampled conflict ratio has crossed the configured threshold.
    /// Safe to call on every write: it exits immediately unless a full sample has accumulated.
    /// </summary>
    internal async ValueTask MaybeGrowAsync(CounterKey family, CancellationToken cancellationToken)
    {
        if (!_options.EnableAdaptiveSharding)
        {
            return;
        }

        if (!_cache.TryGetValue(family.CounterId, out var entry))
        {
            return;
        }

        var (writes, conflicts) = entry.Counters.Snapshot();

        if (writes < _options.AdaptiveSampleSize)
        {
            return;
        }

        var current = entry.Metadata.ShardCount;

        // Reset the window whether or not we grow, so one bad burst cannot trigger repeated growth.
        entry.Counters.Reset();

        if (current >= _options.MaxShardCount)
        {
            return;
        }

        if ((double)conflicts / writes < _options.ConflictRatioThreshold)
        {
            return;
        }

        var grown = Math.Min(_options.MaxShardCount, current * _options.GrowthFactor);

        if (grown <= current)
        {
            return;
        }

        var updated = await _store
            .UpdateMetadataAsync(family, grown, entry.Metadata.Epoch, cancellationToken)
            .ConfigureAwait(false);

        Cache(family, updated, _timeProvider.GetUtcNow());

        _telemetry.ShardGrowth.Add(
            1,
            new KeyValuePair<string, object?>("counter", family.Name),
            new KeyValuePair<string, object?>("namespace", family.Namespace));

        _logger.LogInformation(
            "Grew shard count for {CounterId} from {Previous} to {Current} after {Conflicts}/{Writes} conflicted writes.",
            family.CounterId,
            current,
            updated.ShardCount,
            conflicts,
            writes);
    }

    /// <summary>
    /// Advances the epoch, which is how a reset zeroes a counter without racing writers or
    /// touching a single shard record (ADR-0011).
    /// </summary>
    internal async ValueTask<CounterMetadata> BumpEpochAsync(CounterKey family, CancellationToken cancellationToken)
    {
        var current = await GetAsync(family, cancellationToken).ConfigureAwait(false);

        var updated = await _store
            .UpdateMetadataAsync(family, current.ShardCount, current.Epoch + 1, cancellationToken)
            .ConfigureAwait(false);

        Cache(family, updated, _timeProvider.GetUtcNow());
        return updated;
    }

    /// <summary>Drops cached control records, forcing the next read to go to the store.</summary>
    internal void Invalidate(CounterKey family) => _cache.TryRemove(family.CounterId, out _);

    private void Sample(CounterKey family, bool conflicted)
    {
        if (_cache.TryGetValue(family.CounterId, out var entry))
        {
            entry.Counters.Record(conflicted);
        }
    }

    private void Cache(CounterKey family, CounterMetadata metadata, DateTimeOffset now)
    {
        _cache.AddOrUpdate(
            family.CounterId,
            _ => new Entry(metadata, now + _options.MetadataCacheTtl, new ContentionWindow()),
            // The contention window is carried across refreshes: it measures the writer's recent
            // experience, which does not become irrelevant just because the record was re-read.
            (_, existing) => existing with { Metadata = metadata, ExpiresAt = now + _options.MetadataCacheTtl });
    }

    private sealed record Entry(CounterMetadata Metadata, DateTimeOffset ExpiresAt, ContentionWindow Counters);

    private sealed class ContentionWindow
    {
        private long _writes;
        private long _conflicts;

        internal void Record(bool conflicted)
        {
            Interlocked.Increment(ref _writes);

            if (conflicted)
            {
                Interlocked.Increment(ref _conflicts);
            }
        }

        internal (long Writes, long Conflicts) Snapshot() =>
            (Interlocked.Read(ref _writes), Interlocked.Read(ref _conflicts));

        internal void Reset()
        {
            Interlocked.Exchange(ref _writes, 0);
            Interlocked.Exchange(ref _conflicts, 0);
        }
    }
}
