using System.Collections.Concurrent;

namespace ShardedCounters.Stores;

/// <summary>
/// Process-local deduplication store (ADR-0007). Correct for a single-process deployment and for
/// tests; a multi-process deployment needs a shared store, otherwise each process deduplicates
/// only against its own history.
/// </summary>
public sealed class InMemoryIdempotencyStore : IIdempotencyStore
{
    private readonly ConcurrentDictionary<string, Reservation> _entries = new(StringComparer.Ordinal);
    private readonly TimeProvider _timeProvider;

    /// <summary>Creates the store using the system clock.</summary>
    public InMemoryIdempotencyStore() : this(TimeProvider.System)
    {
    }

    /// <summary>Creates the store with an injected clock, so lease expiry is testable.</summary>
    public InMemoryIdempotencyStore(TimeProvider timeProvider)
    {
        ArgumentNullException.ThrowIfNull(timeProvider);
        _timeProvider = timeProvider;
    }

    /// <inheritdoc />
    public Task<IdempotencyOutcome> TryReserveAsync(
        string key,
        TimeSpan lease,
        TimeSpan retention,
        CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(key);
        cancellationToken.ThrowIfCancellationRequested();

        var now = _timeProvider.GetUtcNow();
        var outcome = IdempotencyOutcome.Reserved;

        _entries.AddOrUpdate(
            key,
            _ => new Reservation(Committed: false, ExpiresAt: now + lease),
            (_, existing) =>
            {
                if (now >= existing.ExpiresAt)
                {
                    // Lease or retention lapsed. Treating this as a fresh reservation is exactly the
                    // point at which the guarantee degrades from "once" to "at least once".
                    outcome = IdempotencyOutcome.Reserved;
                    return new Reservation(Committed: false, ExpiresAt: now + lease);
                }

                outcome = existing.Committed ? IdempotencyOutcome.AlreadyApplied : IdempotencyOutcome.InFlight;
                return existing;
            });

        return Task.FromResult(outcome);
    }

    /// <inheritdoc />
    public Task CommitAsync(string key, TimeSpan retention, CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(key);
        cancellationToken.ThrowIfCancellationRequested();

        var expiresAt = _timeProvider.GetUtcNow() + retention;
        _entries[key] = new Reservation(Committed: true, ExpiresAt: expiresAt);
        return Task.CompletedTask;
    }

    /// <inheritdoc />
    public Task AbandonAsync(string key, CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(key);
        cancellationToken.ThrowIfCancellationRequested();

        // Only drop an uncommitted reservation: a committed one must keep suppressing replays.
        if (_entries.TryGetValue(key, out var existing) && !existing.Committed)
        {
            _entries.TryRemove(new KeyValuePair<string, Reservation>(key, existing));
        }

        return Task.CompletedTask;
    }

    private readonly record struct Reservation(bool Committed, DateTimeOffset ExpiresAt);
}
