using Microsoft.Extensions.Logging;

namespace ShardedCounters.Stores;

/// <summary>
/// Wraps a cache so that its failures never reach the caller (ADR-0006).
/// </summary>
/// <remarks>
/// A cache exists to make reads cheaper. If it can also make reads <em>fail</em>, it has made
/// availability worse than having no cache at all. Every operation here absorbs the error, counts
/// it, and reports a miss, so a cache outage degrades latency and nothing else.
/// </remarks>
public sealed class FailOpenTotalCache : ITotalCache
{
    private readonly ITotalCache _inner;
    private readonly CounterTelemetry _telemetry;
    private readonly ILogger<FailOpenTotalCache> _logger;

    /// <summary>Creates the decorator.</summary>
    public FailOpenTotalCache(ITotalCache inner, CounterTelemetry telemetry, ILogger<FailOpenTotalCache> logger)
    {
        ArgumentNullException.ThrowIfNull(inner);
        ArgumentNullException.ThrowIfNull(telemetry);
        ArgumentNullException.ThrowIfNull(logger);

        _inner = inner;
        _telemetry = telemetry;
        _logger = logger;
    }

    /// <inheritdoc />
    public string Name => _inner.Name;

    /// <inheritdoc />
    public async ValueTask<long?> TryGetAsync(string counterId, CancellationToken cancellationToken = default)
    {
        try
        {
            return await _inner.TryGetAsync(counterId, cancellationToken).ConfigureAwait(false);
        }
        catch (Exception ex) when (ShouldAbsorb(ex, cancellationToken))
        {
            Absorb(ex, nameof(TryGetAsync), counterId);
            return null;
        }
    }

    /// <inheritdoc />
    public async ValueTask SetAsync(string counterId, long value, TimeSpan ttl, CancellationToken cancellationToken = default)
    {
        try
        {
            await _inner.SetAsync(counterId, value, ttl, cancellationToken).ConfigureAwait(false);
        }
        catch (Exception ex) when (ShouldAbsorb(ex, cancellationToken))
        {
            Absorb(ex, nameof(SetAsync), counterId);
        }
    }

    /// <inheritdoc />
    public async ValueTask AdjustAsync(string counterId, long delta, CancellationToken cancellationToken = default)
    {
        try
        {
            await _inner.AdjustAsync(counterId, delta, cancellationToken).ConfigureAwait(false);
        }
        catch (Exception ex) when (ShouldAbsorb(ex, cancellationToken))
        {
            Absorb(ex, nameof(AdjustAsync), counterId);
        }
    }

    /// <inheritdoc />
    public async ValueTask RemoveAsync(string counterId, CancellationToken cancellationToken = default)
    {
        try
        {
            await _inner.RemoveAsync(counterId, cancellationToken).ConfigureAwait(false);
        }
        catch (Exception ex) when (ShouldAbsorb(ex, cancellationToken))
        {
            Absorb(ex, nameof(RemoveAsync), counterId);
        }
    }

    // A caller-requested cancellation is not a cache fault and must propagate, otherwise a
    // shutdown would be silently swallowed and reported as a cache miss.
    private static bool ShouldAbsorb(Exception ex, CancellationToken cancellationToken) =>
        ex is not OperationCanceledException || !cancellationToken.IsCancellationRequested;

    private void Absorb(Exception ex, string operation, string counterId)
    {
        _telemetry.CacheFailures.Add(1, new KeyValuePair<string, object?>("cache", _inner.Name));
        _logger.LogWarning(
            ex,
            "Total cache {Cache} failed during {Operation} for {CounterId}; falling back to the store.",
            _inner.Name,
            operation,
            counterId);
    }
}
