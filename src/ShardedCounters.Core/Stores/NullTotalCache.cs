namespace ShardedCounters.Stores;

/// <summary>
/// Cache that stores nothing. Registered when caching is switched off, so the read path needs no
/// null checks and a <see cref="ReadConsistency.Cached"/> read simply behaves like a fresh one.
/// </summary>
public sealed class NullTotalCache : ITotalCache
{
    /// <summary>Shared instance.</summary>
    public static NullTotalCache Instance { get; } = new();

    /// <inheritdoc />
    public string Name => "None";

    /// <inheritdoc />
    public ValueTask<long?> TryGetAsync(string counterId, CancellationToken cancellationToken = default) =>
        ValueTask.FromResult<long?>(null);

    /// <inheritdoc />
    public ValueTask SetAsync(string counterId, long value, TimeSpan ttl, CancellationToken cancellationToken = default) =>
        ValueTask.CompletedTask;

    /// <inheritdoc />
    public ValueTask AdjustAsync(string counterId, long delta, CancellationToken cancellationToken = default) =>
        ValueTask.CompletedTask;

    /// <inheritdoc />
    public ValueTask RemoveAsync(string counterId, CancellationToken cancellationToken = default) =>
        ValueTask.CompletedTask;
}
