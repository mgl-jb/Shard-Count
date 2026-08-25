using System.Globalization;
using System.Security.Cryptography;
using System.Text;
using Azure;
using Azure.Data.Tables;

namespace ShardedCounters.Tables;

/// <summary>
/// Table Storage implementation of the reserve-then-apply deduplication protocol (ADR-0007).
/// </summary>
/// <remarks>
/// The reservation is an insert, not an upsert: Table Storage answers a colliding insert with 409,
/// which is what makes the claim atomic across processes without any coordination.
/// </remarks>
public sealed class TableIdempotencyStore : IIdempotencyStore
{
    private const string CommittedColumn = "Committed";
    private const string ExpiresAtColumn = "ExpiresAt";

    private readonly TableClient _table;
    private readonly TimeProvider _timeProvider;

    /// <summary>Creates the store.</summary>
    public TableIdempotencyStore(TableClient table, TimeProvider timeProvider)
    {
        ArgumentNullException.ThrowIfNull(table);
        ArgumentNullException.ThrowIfNull(timeProvider);

        _table = table;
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

        var (partitionKey, rowKey) = Address(key);
        var now = _timeProvider.GetUtcNow();

        try
        {
            await _table
                .AddEntityAsync(Build(partitionKey, rowKey, committed: false, now + lease), cancellationToken)
                .ConfigureAwait(false);

            return IdempotencyOutcome.Reserved;
        }
        catch (RequestFailedException ex) when (ex.Status == 409)
        {
            // Something already holds this key. Whether it blocks us depends on its state and age.
        }

        TableEntity existing;

        try
        {
            existing = (await _table
                .GetEntityAsync<TableEntity>(partitionKey, rowKey, cancellationToken: cancellationToken)
                .ConfigureAwait(false)).Value;
        }
        catch (RequestFailedException ex) when (ex.Status == 404)
        {
            // Deleted between the failed insert and this read; treat the key as free.
            return IdempotencyOutcome.Reserved;
        }

        var expiresAt = existing.GetDateTimeOffset(ExpiresAtColumn) ?? DateTimeOffset.MinValue;

        if (now < expiresAt)
        {
            return existing.GetBoolean(CommittedColumn) == true
                ? IdempotencyOutcome.AlreadyApplied
                : IdempotencyOutcome.InFlight;
        }

        // Expired. Reclaiming it here is exactly where the guarantee degrades from "once" to
        // "at least once": the original writer may have applied its delta and then died.
        try
        {
            await _table
                .UpdateEntityAsync(
                    Build(partitionKey, rowKey, committed: false, now + lease),
                    existing.ETag,
                    TableUpdateMode.Replace,
                    cancellationToken)
                .ConfigureAwait(false);

            return IdempotencyOutcome.Reserved;
        }
        catch (RequestFailedException ex) when (ex.Status is 409 or 412)
        {
            // Another writer reclaimed it first; let them own it.
            return IdempotencyOutcome.InFlight;
        }
    }

    /// <inheritdoc />
    public async Task CommitAsync(string key, TimeSpan retention, CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(key);

        var (partitionKey, rowKey) = Address(key);
        var expiresAt = _timeProvider.GetUtcNow() + retention;

        await _table
            .UpsertEntityAsync(
                Build(partitionKey, rowKey, committed: true, expiresAt),
                TableUpdateMode.Replace,
                cancellationToken)
            .ConfigureAwait(false);
    }

    /// <inheritdoc />
    public async Task AbandonAsync(string key, CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(key);

        var (partitionKey, rowKey) = Address(key);

        try
        {
            var existing = (await _table
                .GetEntityAsync<TableEntity>(partitionKey, rowKey, cancellationToken: cancellationToken)
                .ConfigureAwait(false)).Value;

            // Never drop a committed reservation: it still has replays to suppress.
            if (existing.GetBoolean(CommittedColumn) == true)
            {
                return;
            }

            await _table
                .DeleteEntityAsync(partitionKey, rowKey, existing.ETag, cancellationToken)
                .ConfigureAwait(false);
        }
        catch (RequestFailedException ex) when (ex.Status is 404 or 412)
        {
            // Already gone, or committed since we read it. Either way there is nothing to abandon.
        }
    }

    /// <summary>Deletes deduplication records whose retention window has closed.</summary>
    public async Task<int> PurgeExpiredAsync(CancellationToken cancellationToken = default)
    {
        var now = _timeProvider.GetUtcNow();
        var filter = $"{ExpiresAtColumn} lt datetime'{now.UtcDateTime:yyyy-MM-ddTHH:mm:ss.fffffffZ}'";
        var removed = 0;

        await foreach (var entity in _table.QueryAsync<TableEntity>(filter, cancellationToken: cancellationToken)
                           .ConfigureAwait(false))
        {
            try
            {
                await _table
                    .DeleteEntityAsync(entity.PartitionKey, entity.RowKey, entity.ETag, cancellationToken)
                    .ConfigureAwait(false);

                removed++;
            }
            catch (RequestFailedException ex) when (ex.Status is 404 or 412)
            {
                // Already removed or rewritten.
            }
        }

        return removed;
    }

    private static TableEntity Build(string partitionKey, string rowKey, bool committed, DateTimeOffset expiresAt) =>
        new(partitionKey, rowKey)
        {
            { CommittedColumn, committed },
            { ExpiresAtColumn, expiresAt },
        };

    /// <summary>
    /// Hashes the key into a fixed-width address.
    /// </summary>
    /// <remarks>
    /// Caller-supplied idempotency keys are arbitrary text: they can exceed the 1 KiB key limit and
    /// can contain characters Table Storage rejects. Hashing sidesteps both, and the leading byte
    /// spreads reservations over 256 partitions so a burst of distinct keys does not pile onto one.
    /// </remarks>
    private static (string PartitionKey, string RowKey) Address(string key)
    {
        var hash = SHA256.HashData(Encoding.UTF8.GetBytes(key));

        return (
            hash[0].ToString("x2", CultureInfo.InvariantCulture),
            Convert.ToHexStringLower(hash));
    }
}
