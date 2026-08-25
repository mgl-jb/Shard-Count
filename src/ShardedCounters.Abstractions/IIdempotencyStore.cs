namespace ShardedCounters;

/// <summary>
/// Deduplication port backing the reserve-then-apply protocol (ADR-0007).
/// </summary>
/// <remarks>
/// The guarantee is at-least-once with a dedupe window, not exactly-once. A crash between
/// <see cref="TryReserveAsync"/> and <see cref="CommitAsync"/> leaves a reservation that expires
/// after its lease, at which point the delta may be applied a second time.
/// </remarks>
public interface IIdempotencyStore
{
    /// <summary>
    /// Attempts to claim <paramref name="key"/>. Only an <see cref="IdempotencyOutcome.Reserved"/>
    /// result grants the caller permission to apply the write.
    /// </summary>
    /// <param name="key">Fully-qualified deduplication key.</param>
    /// <param name="lease">How long an uncommitted reservation blocks other writers.</param>
    /// <param name="retention">How long a committed reservation continues to suppress replays.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    Task<IdempotencyOutcome> TryReserveAsync(
        string key,
        TimeSpan lease,
        TimeSpan retention,
        CancellationToken cancellationToken = default);

    /// <summary>Marks a reservation applied so replays are suppressed for the retention window.</summary>
    Task CommitAsync(string key, TimeSpan retention, CancellationToken cancellationToken = default);

    /// <summary>
    /// Releases a reservation whose write failed, so a retry is not blocked until the lease expires.
    /// </summary>
    Task AbandonAsync(string key, CancellationToken cancellationToken = default);
}
