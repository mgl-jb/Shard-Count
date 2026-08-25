namespace ShardedCounters;

/// <summary>
/// Cache port for aggregated totals (ADR-0006).
/// </summary>
/// <remarks>
/// A cache, never a system of record. Implementations are wrapped in a fail-open decorator, so
/// every method may throw and the caller will degrade to a store read rather than surface an error.
/// </remarks>
public interface ITotalCache
{
    /// <summary>Short provider name, used in logs and metrics.</summary>
    string Name { get; }

    /// <summary>Returns the cached total, or <see langword="null"/> on a miss.</summary>
    ValueTask<long?> TryGetAsync(string counterId, CancellationToken cancellationToken = default);

    /// <summary>Stores a freshly computed total with an absolute expiry.</summary>
    ValueTask SetAsync(string counterId, long value, TimeSpan ttl, CancellationToken cancellationToken = default);

    /// <summary>
    /// Adds <paramref name="delta"/> to an already-cached total so it stays warm between refreshes.
    /// Must be a no-op on a miss: seeding a total from a delta alone would invent a wrong value.
    /// </summary>
    ValueTask AdjustAsync(string counterId, long delta, CancellationToken cancellationToken = default);

    /// <summary>Evicts a cached total, for example after a reset.</summary>
    ValueTask RemoveAsync(string counterId, CancellationToken cancellationToken = default);
}
