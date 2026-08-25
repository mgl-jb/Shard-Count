using System.Globalization;
using Azure;
using Azure.Data.Tables;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

namespace ShardedCounters.Tables;

/// <summary>
/// Azure Table Storage implementation of <see cref="IShardStore"/>.
/// </summary>
/// <remarks>
/// Table Storage has no server-side arithmetic, so every increment is a read-modify-write guarded
/// by the entity's ETag: the service rejects the update with 412 if anything changed in between.
/// That is precisely the contention sharding exists to spread — an unsharded counter serialises
/// every writer onto one ETag, and throughput collapses to the rate at which one entity can be
/// rewritten.
/// <para>
/// Retries here use <b>full jitter</b>. Equal backoff makes contending writers retry in lockstep
/// and collide again; randomising the whole interval breaks up the convoy. After the retry budget
/// is spent the store raises <see cref="ShardContentionException"/> and the client sheds to a
/// different shard rather than continuing to fight for this one.
/// </para>
/// <para>
/// Table Storage also has no TTL. Expiry is recorded on the entity and enforced on read, with a
/// background purge doing the deletion (ADR-0010).
/// </para>
/// </remarks>
public sealed class TableShardStore : IShardStore
{
    private const string MetadataPartitionSuffix = "|$meta";
    private const string MetadataRowKey = "meta";

    private readonly TableClient _table;
    private readonly ShardedCounterOptions _options;
    private readonly TimeProvider _timeProvider;
    private readonly ILogger<TableShardStore> _logger;

    /// <summary>Creates the store.</summary>
    public TableShardStore(
        TableClient table,
        IOptions<ShardedCounterOptions> options,
        TimeProvider timeProvider,
        ILogger<TableShardStore> logger)
    {
        ArgumentNullException.ThrowIfNull(table);
        ArgumentNullException.ThrowIfNull(options);
        ArgumentNullException.ThrowIfNull(timeProvider);
        ArgumentNullException.ThrowIfNull(logger);

        _table = table;
        _options = options.Value;
        _timeProvider = timeProvider;
        _logger = logger;
    }

    /// <inheritdoc />
    public string Name => "AzureTables";

    /// <inheritdoc />
    public async Task IncrementAsync(
        ShardDelta delta,
        long epoch,
        TimeSpan? ttl,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(delta);

        var partitionKey = ShardPartitionKey(delta.Key, delta.Shard);
        var rowKey = ShardRowKey(epoch, delta.Shard);

        for (var attempt = 0; attempt <= _options.MaxContentionRetries; attempt++)
        {
            try
            {
                await ApplyOnceAsync(delta, epoch, ttl, partitionKey, rowKey, cancellationToken).ConfigureAwait(false);
                return;
            }
            catch (RequestFailedException ex) when (IsConcurrencyConflict(ex))
            {
                if (attempt == _options.MaxContentionRetries)
                {
                    _logger.LogDebug(
                        "Shard {Shard} of {CounterId} stayed contended for {Attempts} attempts; shedding.",
                        delta.Shard,
                        delta.Key.CounterId,
                        attempt + 1);

                    throw new ShardContentionException(delta.Key, attempt + 1);
                }

                await Task.Delay(FullJitterBackoff(attempt), _timeProvider, cancellationToken).ConfigureAwait(false);
            }
        }
    }

    /// <inheritdoc />
    public async Task IncrementBatchAsync(
        IReadOnlyCollection<ShardDelta> deltas,
        long epoch,
        TimeSpan? ttl,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(deltas);

        if (deltas.Count == 0)
        {
            return;
        }

        // Entity-group transactions require one partition and at most 100 entities. Under
        // Colocated that describes a counter's whole shard set, so a batch becomes one request
        // instead of one per shard. Under Spread every shard is its own partition and there is
        // nothing to group, so the per-entity path is the only option.
        foreach (var group in deltas.GroupBy(d => ShardPartitionKey(d.Key, d.Shard)))
        {
            var entries = group.ToList();

            if (entries.Count > 1 && entries.Count <= 100)
            {
                if (await TryBatchAsync(group.Key, entries, epoch, ttl, cancellationToken).ConfigureAwait(false))
                {
                    continue;
                }
            }

            foreach (var delta in entries)
            {
                await IncrementAsync(delta, epoch, ttl, cancellationToken).ConfigureAwait(false);
            }
        }
    }

    /// <inheritdoc />
    public async Task<long> SumAsync(CounterKey key, long epoch, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(key);

        var total = 0L;

        await foreach (var entity in QueryShardsAsync(key, epoch, cancellationToken).ConfigureAwait(false))
        {
            total += entity.GetInt64(Columns.Value) ?? 0;
        }

        return total;
    }

    /// <inheritdoc />
    public async Task<IReadOnlyList<ShardValue>> ReadShardsAsync(
        CounterKey key,
        long epoch,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(key);

        var values = new List<ShardValue>();

        await foreach (var entity in QueryShardsAsync(key, epoch, cancellationToken).ConfigureAwait(false))
        {
            values.Add(new ShardValue(
                entity.GetInt32(Columns.Shard) ?? 0,
                entity.GetInt64(Columns.Value) ?? 0,
                entity.GetDateTimeOffset(Columns.UpdatedAt) ?? entity.Timestamp ?? default));
        }

        values.Sort((left, right) => left.Shard.CompareTo(right.Shard));
        return values;
    }

    /// <inheritdoc />
    public async Task<IReadOnlyList<BucketTotal>> ReadRangeAsync(
        CounterKey family,
        TimeGrain grain,
        DateTimeOffset from,
        DateTimeOffset to,
        long epoch,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(family);

        var (low, high) = TimeBucketResolver.LabelBounds(grain, from, to);

        // Bucket labels are fixed-width and sort chronologically, so the window is a plain string
        // range predicate the service can evaluate rather than a scan filtered on the client.
        var filter =
            $"{Columns.Family} eq '{Escape(family.CounterId)}' and " +
            $"{Columns.Epoch} eq {epoch.ToString(CultureInfo.InvariantCulture)}L and " +
            $"{Columns.Bucket} ge '{Escape(low)}' and {Columns.Bucket} lt '{Escape(high)}'";

        var now = _timeProvider.GetUtcNow();
        var totals = new Dictionary<string, long>(StringComparer.Ordinal);

        await foreach (var entity in _table.QueryAsync<TableEntity>(filter, cancellationToken: cancellationToken)
                           .ConfigureAwait(false))
        {
            if (IsExpired(entity, now))
            {
                continue;
            }

            var bucket = entity.GetString(Columns.Bucket);

            if (string.IsNullOrEmpty(bucket))
            {
                continue;
            }

            totals[bucket] = totals.GetValueOrDefault(bucket) + (entity.GetInt64(Columns.Value) ?? 0);
        }

        var results = new List<BucketTotal>(totals.Count);

        foreach (var (bucket, value) in totals)
        {
            if (TimeBucketResolver.TryParse(grain, bucket, out var start) && start >= from && start < to)
            {
                results.Add(new BucketTotal(bucket, start, value));
            }
        }

        results.Sort((left, right) => left.Start.CompareTo(right.Start));
        return results;
    }

    /// <inheritdoc />
    public async Task<CounterMetadata> GetMetadataAsync(CounterKey family, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(family);

        try
        {
            var response = await _table
                .GetEntityAsync<TableEntity>(family.CounterId + MetadataPartitionSuffix, MetadataRowKey, cancellationToken: cancellationToken)
                .ConfigureAwait(false);

            return new CounterMetadata(
                family,
                response.Value.GetInt32(Columns.ShardCount) ?? 0,
                response.Value.GetInt64(Columns.Epoch) ?? 0,
                response.Value.Timestamp ?? _timeProvider.GetUtcNow());
        }
        catch (RequestFailedException ex) when (ex.Status == 404)
        {
            return new CounterMetadata(family, ShardCount: 0, Epoch: 0, _timeProvider.GetUtcNow());
        }
    }

    /// <inheritdoc />
    public async Task<CounterMetadata> UpdateMetadataAsync(
        CounterKey family,
        int shardCount,
        long epoch,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(family);

        var partitionKey = family.CounterId + MetadataPartitionSuffix;

        for (var attempt = 0; attempt <= _options.MaxContentionRetries; attempt++)
        {
            try
            {
                TableEntity? existing = null;

                try
                {
                    existing = (await _table
                        .GetEntityAsync<TableEntity>(partitionKey, MetadataRowKey, cancellationToken: cancellationToken)
                        .ConfigureAwait(false)).Value;
                }
                catch (RequestFailedException ex) when (ex.Status == 404)
                {
                    // First write for this counter family.
                }

                // Merge by taking the maximum of each field. Shard count only grows and epoch only
                // advances, so concurrent updates commute and a lost race is harmless (ADR-0009).
                var mergedShardCount = Math.Max(shardCount, existing?.GetInt32(Columns.ShardCount) ?? 0);
                var mergedEpoch = Math.Max(epoch, existing?.GetInt64(Columns.Epoch) ?? 0);

                var entity = new TableEntity(partitionKey, MetadataRowKey)
                {
                    { Columns.Family, family.CounterId },
                    { Columns.ShardCount, mergedShardCount },
                    { Columns.Epoch, mergedEpoch },
                    { Columns.UpdatedAt, _timeProvider.GetUtcNow() },
                };

                if (existing is null)
                {
                    await _table.AddEntityAsync(entity, cancellationToken).ConfigureAwait(false);
                }
                else
                {
                    await _table
                        .UpdateEntityAsync(entity, existing.ETag, TableUpdateMode.Merge, cancellationToken)
                        .ConfigureAwait(false);
                }

                return new CounterMetadata(family, mergedShardCount, mergedEpoch, _timeProvider.GetUtcNow());
            }
            catch (RequestFailedException ex) when (IsConcurrencyConflict(ex) && attempt < _options.MaxContentionRetries)
            {
                await Task.Delay(FullJitterBackoff(attempt), _timeProvider, cancellationToken).ConfigureAwait(false);
            }
        }

        // Every attempt lost the race, which means other writers succeeded. Their record is at
        // least as advanced as ours would have been, so reporting it is correct.
        return await GetMetadataAsync(family, cancellationToken).ConfigureAwait(false);
    }

    /// <inheritdoc />
    public async Task<int> PurgeStaleEpochsAsync(
        CounterKey family,
        long olderThanEpoch,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(family);

        var filter =
            $"{Columns.Family} eq '{Escape(family.CounterId)}' and " +
            $"{Columns.Epoch} lt {olderThanEpoch.ToString(CultureInfo.InvariantCulture)}L";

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
                // Someone else already removed or rewrote it; nothing to do.
            }
        }

        return removed;
    }

    /// <summary>
    /// Deletes shard records whose recorded expiry has passed. Stands in for the TTL that Table
    /// Storage does not provide; reads already ignore expired records, so this only reclaims space.
    /// </summary>
    public async Task<int> PurgeExpiredAsync(CancellationToken cancellationToken = default)
    {
        var now = _timeProvider.GetUtcNow();
        var filter = $"{Columns.ExpiresAt} lt datetime'{now.UtcDateTime:yyyy-MM-ddTHH:mm:ss.fffffffZ}'";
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
                // Already gone or rewritten since the query.
            }
        }

        return removed;
    }

    private async Task ApplyOnceAsync(
        ShardDelta delta,
        long epoch,
        TimeSpan? ttl,
        string partitionKey,
        string rowKey,
        CancellationToken cancellationToken)
    {
        var now = _timeProvider.GetUtcNow();
        TableEntity? existing = null;

        try
        {
            existing = (await _table
                .GetEntityAsync<TableEntity>(partitionKey, rowKey, cancellationToken: cancellationToken)
                .ConfigureAwait(false)).Value;
        }
        catch (RequestFailedException ex) when (ex.Status == 404)
        {
            // First write to this shard.
        }

        // An expired record restarts from zero rather than resurrecting a stale total, matching
        // what a store with native TTL would have done before the purge caught up.
        var current = existing is null || IsExpired(existing, now) ? 0 : existing.GetInt64(Columns.Value) ?? 0;

        if ((delta.Delta > 0 && current > long.MaxValue - delta.Delta) ||
            (delta.Delta < 0 && current < long.MinValue - delta.Delta))
        {
            throw new CounterOverflowException(delta.Key, current, delta.Delta);
        }

        var entity = BuildShardEntity(delta.Key, delta.Shard, epoch, partitionKey, rowKey, current + delta.Delta, now, ttl);

        if (existing is null)
        {
            // A concurrent creator surfaces as 409, which the caller treats as contention.
            await _table.AddEntityAsync(entity, cancellationToken).ConfigureAwait(false);
        }
        else
        {
            await _table
                .UpdateEntityAsync(entity, existing.ETag, TableUpdateMode.Merge, cancellationToken)
                .ConfigureAwait(false);
        }
    }

    private async Task<bool> TryBatchAsync(
        string partitionKey,
        IReadOnlyList<ShardDelta> deltas,
        long epoch,
        TimeSpan? ttl,
        CancellationToken cancellationToken)
    {
        try
        {
            var now = _timeProvider.GetUtcNow();
            var existing = new Dictionary<string, TableEntity>(StringComparer.Ordinal);

            await foreach (var entity in _table
                               .QueryAsync<TableEntity>(e => e.PartitionKey == partitionKey, cancellationToken: cancellationToken)
                               .ConfigureAwait(false))
            {
                existing[entity.RowKey] = entity;
            }

            var actions = new List<TableTransactionAction>(deltas.Count);

            foreach (var delta in deltas)
            {
                var rowKey = ShardRowKey(epoch, delta.Shard);
                existing.TryGetValue(rowKey, out var found);

                var current = found is null || IsExpired(found, now) ? 0 : found.GetInt64(Columns.Value) ?? 0;
                var entity = BuildShardEntity(
                    delta.Key, delta.Shard, epoch, partitionKey, rowKey, current + delta.Delta, now, ttl);

                if (found is null)
                {
                    actions.Add(new TableTransactionAction(TableTransactionActionType.Add, entity));
                }
                else
                {
                    // ETag-guarded, so the whole transaction fails rather than clobbering a
                    // concurrent write. The caller then falls back to per-entity increments.
                    entity.ETag = found.ETag;
                    actions.Add(new TableTransactionAction(TableTransactionActionType.UpdateMerge, entity, found.ETag));
                }
            }

            await _table.SubmitTransactionAsync(actions, cancellationToken).ConfigureAwait(false);
            return true;
        }
        catch (TableTransactionFailedException ex)
        {
            _logger.LogDebug(ex, "Entity-group transaction on {PartitionKey} failed; falling back to individual writes.", partitionKey);
            return false;
        }
        catch (RequestFailedException ex) when (IsConcurrencyConflict(ex))
        {
            _logger.LogDebug(ex, "Entity-group transaction on {PartitionKey} conflicted; falling back to individual writes.", partitionKey);
            return false;
        }
    }

    private TableEntity BuildShardEntity(
        CounterKey key,
        int shard,
        long epoch,
        string partitionKey,
        string rowKey,
        long value,
        DateTimeOffset now,
        TimeSpan? ttl)
    {
        var entity = new TableEntity(partitionKey, rowKey)
        {
            { Columns.Value, value },
            { Columns.CounterId, key.CounterId },
            { Columns.Family, key.Family.CounterId },
            { Columns.Bucket, key.Bucket ?? string.Empty },
            { Columns.Epoch, epoch },
            { Columns.Shard, shard },
            { Columns.UpdatedAt, now },
        };

        if (ttl is { } lifetime)
        {
            entity[Columns.ExpiresAt] = now + lifetime;
        }

        return entity;
    }

    private async IAsyncEnumerable<TableEntity> QueryShardsAsync(
        CounterKey key,
        long epoch,
        [System.Runtime.CompilerServices.EnumeratorCancellation] CancellationToken cancellationToken)
    {
        var epochLiteral = epoch.ToString(CultureInfo.InvariantCulture);

        // Colocated keeps every shard in one partition, so the read is a single-partition query.
        // Spread trades that away for write throughput: the shards are scattered and the query has
        // to run across partitions. This is the read cost of ADR-0003 made concrete.
        var filter = _options.PartitionMode == PartitionMode.Colocated
            ? $"PartitionKey eq '{Escape(key.CounterId)}' and {Columns.Epoch} eq {epochLiteral}L"
            : $"{Columns.CounterId} eq '{Escape(key.CounterId)}' and {Columns.Epoch} eq {epochLiteral}L";

        var now = _timeProvider.GetUtcNow();

        await foreach (var entity in _table.QueryAsync<TableEntity>(filter, cancellationToken: cancellationToken)
                           .ConfigureAwait(false))
        {
            if (!IsExpired(entity, now))
            {
                yield return entity;
            }
        }
    }

    private string ShardPartitionKey(CounterKey key, int shard) =>
        _options.PartitionMode == PartitionMode.Colocated
            ? key.CounterId
            : $"{key.CounterId}{CounterKey.Separator}{shard.ToString("D6", CultureInfo.InvariantCulture)}";

    // Fixed-width and epoch-first so a counter's shards for one epoch form a contiguous row range.
    private static string ShardRowKey(long epoch, int shard) =>
        string.Create(
            CultureInfo.InvariantCulture,
            $"e{epoch:D19}s{shard:D6}");

    private static bool IsExpired(TableEntity entity, DateTimeOffset now) =>
        entity.GetDateTimeOffset(Columns.ExpiresAt) is { } expiresAt && now >= expiresAt;

    // 409 means a concurrent create won, 412 means a concurrent update won. Both are contention.
    private static bool IsConcurrencyConflict(RequestFailedException ex) => ex.Status is 409 or 412;

    /// <summary>
    /// Full-jitter backoff. Fixed or merely capped backoff leaves contending writers synchronised,
    /// so they collide again on every retry; randomising the entire interval breaks the convoy.
    /// </summary>
    private TimeSpan FullJitterBackoff(int attempt)
    {
        var exponential = _options.ContentionBackoff.TotalMilliseconds * Math.Pow(2, Math.Min(attempt, 10));
        var capped = Math.Min(exponential, TimeSpan.FromSeconds(2).TotalMilliseconds);

        return TimeSpan.FromMilliseconds(Random.Shared.NextDouble() * capped);
    }

    // OData string literals escape a single quote by doubling it.
    private static string Escape(string value) => value.Replace("'", "''", StringComparison.Ordinal);

    private static class Columns
    {
        internal const string Value = "Value";
        internal const string CounterId = "CounterId";
        internal const string Family = "Family";
        internal const string Bucket = "Bucket";
        internal const string Epoch = "Epoch";
        internal const string Shard = "Shard";
        internal const string ShardCount = "ShardCount";
        internal const string UpdatedAt = "UpdatedAt";
        internal const string ExpiresAt = "ExpiresAt";
    }
}
