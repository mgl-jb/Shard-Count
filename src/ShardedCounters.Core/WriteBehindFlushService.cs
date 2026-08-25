using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

namespace ShardedCounters;

/// <summary>
/// Flushes the write-behind buffer on a timer and drains it on shutdown (ADR-0008).
/// </summary>
/// <remarks>
/// The shutdown drain is what makes write-behind acceptable for a normal deployment: a rolling
/// restart, a scale-in, or a SIGTERM all give the host time to persist what is buffered. It cannot
/// help with a SIGKILL, an OOM kill, or a power loss, and the documentation says so plainly.
/// </remarks>
public sealed class WriteBehindFlushService : BackgroundService
{
    private readonly IShardedCounterClient _client;
    private readonly ShardedCounterOptions _options;
    private readonly TimeProvider _timeProvider;
    private readonly ILogger<WriteBehindFlushService> _logger;

    /// <summary>Creates the flush service.</summary>
    public WriteBehindFlushService(
        IShardedCounterClient client,
        IOptions<ShardedCounterOptions> options,
        TimeProvider timeProvider,
        ILogger<WriteBehindFlushService> logger)
    {
        ArgumentNullException.ThrowIfNull(client);
        ArgumentNullException.ThrowIfNull(options);
        ArgumentNullException.ThrowIfNull(timeProvider);
        ArgumentNullException.ThrowIfNull(logger);

        _client = client;
        _options = options.Value;
        _timeProvider = timeProvider;
        _logger = logger;
    }

    /// <inheritdoc />
    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        if (_options.Durability != Durability.WriteBehind)
        {
            return;
        }

        _logger.LogInformation(
            "Write-behind flushing every {Interval}. Buffered deltas are lost on an ungraceful shutdown.",
            _options.FlushInterval);

        using var timer = new PeriodicTimer(_options.FlushInterval, _timeProvider);

        try
        {
            while (await timer.WaitForNextTickAsync(stoppingToken).ConfigureAwait(false))
            {
                await FlushSafelyAsync(stoppingToken).ConfigureAwait(false);
            }
        }
        catch (OperationCanceledException)
        {
            // Expected on shutdown; the final drain happens in StopAsync.
        }
    }

    /// <inheritdoc />
    public override async Task StopAsync(CancellationToken cancellationToken)
    {
        await base.StopAsync(cancellationToken).ConfigureAwait(false);

        if (_options.Durability != Durability.WriteBehind)
        {
            return;
        }

        _logger.LogInformation("Draining the write-behind buffer before shutdown.");

        // Not passing the host's token on purpose: it is already cancelled by the time StopAsync
        // runs, and using it would abandon exactly the data this drain exists to save.
        await FlushSafelyAsync(CancellationToken.None).ConfigureAwait(false);
    }

    private async Task FlushSafelyAsync(CancellationToken cancellationToken)
    {
        try
        {
            await _client.FlushAsync(cancellationToken).ConfigureAwait(false);
        }
        catch (Exception ex)
        {
            // A failed flush must not kill the timer loop, or every later delta would be stranded.
            // The buffer restores unflushed deltas, so the next tick retries them.
            _logger.LogError(ex, "Write-behind flush failed; buffered deltas will be retried on the next tick.");
        }
    }
}
