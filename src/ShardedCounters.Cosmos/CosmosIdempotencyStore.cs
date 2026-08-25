using System.Globalization;
using System.Net;
using System.Security.Cryptography;
using System.Text;
using Microsoft.Azure.Cosmos;

namespace ShardedCounters.Cosmos;

/// <summary>
/// Cosmos DB implementation of the reserve-then-apply deduplication protocol (ADR-0007).
/// </summary>
/// <remarks>
/// The reservation is a create, not an upsert: Cosmos answers a colliding create with 409, which
/// makes the claim atomic across processes with no coordination. Expiry rides on the native
/// per-item TTL, so leases and retention windows clean themselves up with no sweeper.
/// </remarks>
public sealed class CosmosIdempotencyStore : IIdempotencyStore
{
    private readonly Container _container;
    private readonly TimeProvider _timeProvider;

    /// <summary>Creates the store.</summary>
    public CosmosIdempotencyStore(Container container, TimeProvider timeProvider)
    {
        ArgumentNullException.ThrowIfNull(container);
        ArgumentNullException.ThrowIfNull(timeProvider);

        _container = container;
        _timeProvider = timeProvider;
    }

    /// <inheritdoc />
    public async Task<IdempotencyOutcome> TryReserveAsync(
        string key,
        TimeSpan lease,
        TimeSpan retention,
        CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(key);

        var id = Hash(key);
        var partitionKey = new PartitionKey(id);

        try
        {
            await _container
                .CreateItemAsync(
                    new IdempotencyDocument
                    {
                        Id = id,
                        PartitionKey = id,
                        Committed = false,
                        ReservedAt = _timeProvider.GetUtcNow(),
                        TimeToLiveSeconds = Seconds(lease),
                    },
                    partitionKey,
                    cancellationToken: cancellationToken)
                .ConfigureAwait(false);

            return IdempotencyOutcome.Reserved;
        }
        catch (CosmosException ex) when (ex.StatusCode == HttpStatusCode.Conflict)
        {
            // A live record exists. Cosmos has already removed anything past its TTL, so the mere
            // fact that this conflicted means the reservation is still within its window.
        }

        try
        {
            var existing = await _container
                .ReadItemAsync<IdempotencyDocument>(id, partitionKey, cancellationToken: cancellationToken)
                .ConfigureAwait(false);

            return existing.Resource.Committed ? IdempotencyOutcome.AlreadyApplied : IdempotencyOutcome.InFlight;
        }
        catch (CosmosException ex) when (ex.StatusCode == HttpStatusCode.NotFound)
        {
            // Expired between the create and the read, so the key is free after all.
            return IdempotencyOutcome.Reserved;
        }
    }

    /// <inheritdoc />
    public async Task CommitAsync(string key, TimeSpan retention, CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(key);

        var id = Hash(key);

        // Committing extends the record's TTL from the short lease to the full retention window,
        // which is what turns "someone is working on this" into "this was already applied".
        await _container
            .UpsertItemAsync(
                new IdempotencyDocument
                {
                    Id = id,
                    PartitionKey = id,
                    Committed = true,
                    ReservedAt = _timeProvider.GetUtcNow(),
                    TimeToLiveSeconds = Seconds(retention),
                },
                new PartitionKey(id),
                cancellationToken: cancellationToken)
            .ConfigureAwait(false);
    }

    /// <inheritdoc />
    public async Task AbandonAsync(string key, CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(key);

        var id = Hash(key);
        var partitionKey = new PartitionKey(id);

        try
        {
            var existing = await _container
                .ReadItemAsync<IdempotencyDocument>(id, partitionKey, cancellationToken: cancellationToken)
                .ConfigureAwait(false);

            // Never drop a committed reservation: it still has replays to suppress.
            if (existing.Resource.Committed)
            {
                return;
            }

            await _container
                .DeleteItemAsync<IdempotencyDocument>(
                    id,
                    partitionKey,
                    new ItemRequestOptions { IfMatchEtag = existing.ETag },
                    cancellationToken)
                .ConfigureAwait(false);
        }
        catch (CosmosException ex) when (ex.StatusCode is HttpStatusCode.NotFound or HttpStatusCode.PreconditionFailed)
        {
            // Already gone, or committed since we read it. Nothing to abandon either way.
        }
    }

    /// <summary>
    /// Hashes an arbitrary caller key into a valid document id. Idempotency keys are free text and
    /// may contain characters Cosmos rejects in an id, or exceed its length limit.
    /// </summary>
    private static string Hash(string key) =>
        Convert.ToHexStringLower(SHA256.HashData(Encoding.UTF8.GetBytes(key)));

    private static int Seconds(TimeSpan value) =>
        (int)Math.Clamp(Math.Ceiling(value.TotalSeconds), 1, int.MaxValue);
}
