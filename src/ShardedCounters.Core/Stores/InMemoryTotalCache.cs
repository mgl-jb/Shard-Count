using System.Collections.Concurrent;

namespace ShardedCounters.Stores;

/// <summary>
/// Process-local total cache. Useful on its own for a single-instance deployment and as the
/// fallback when no distributed cache is configured.
/// </summary>
public sealed class InMemoryTotalCache : ITotalCache
{
    private readonly ConcurrentDictionary<string, Entry> _entries = new(StringComparer.Ordinal);
    private readonly TimeProvider _timeProvider;

    /// <summary>Creates the cache using the system clock.</summary>
    public InMemoryTotalCache() : this(TimeProvider.System)
    {
    }

    /// <summary>Creates the cache with an injected clock, so expiry is testable.</summary>
    public InMemoryTotalCache(TimeProvider timeProvider)
    {
        ArgumentNullException.ThrowIfNull(timeProvider);
        _timeProvider = timeProvider;
    }

    /// <inheritdoc />
    public string Name => "InMemory";

    /// <inheritdoc />
    public ValueTask<long?> TryGetAsync(string counterId, CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(counterId);

        if (!_entries.TryGetValue(counterId, out var entry))
        {
            return ValueTask.FromResult<long?>(null);
        }

        if (_timeProvider.GetUtcNow() >= entry.ExpiresAt)
        {
            _entries.TryRemove(new KeyValuePair<string, Entry>(counterId, entry));
            return ValueTask.FromResult<long?>(null);
        }

        return ValueTask.FromResult<long?>(Interlocked.Read(ref entry.Value));
    }

    /// <inheritdoc />
    public ValueTask SetAsync(string counterId, long value, TimeSpan ttl, CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(counterId);

        var entry = new Entry { ExpiresAt = _timeProvider.GetUtcNow() + ttl };
        Interlocked.Exchange(ref entry.Value, value);
        _entries[counterId] = entry;
        return ValueTask.CompletedTask;
    }

    /// <inheritdoc />
    public ValueTask AdjustAsync(string counterId, long delta, CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(counterId);

        // Deliberately a no-op on a miss. Seeding an entry from a delta alone would publish a
        // total that omits every write before this one.
        if (_entries.TryGetValue(counterId, out var entry) && _timeProvider.GetUtcNow() < entry.ExpiresAt)
        {
            Interlocked.Add(ref entry.Value, delta);
        }

        return ValueTask.CompletedTask;
    }

    /// <inheritdoc />
    public ValueTask RemoveAsync(string counterId, CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(counterId);
        _entries.TryRemove(counterId, out _);
        return ValueTask.CompletedTask;
    }

    private sealed class Entry
    {
        internal long Value;

        internal DateTimeOffset ExpiresAt { get; init; }
    }
}
