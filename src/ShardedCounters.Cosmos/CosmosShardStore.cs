using System.Globalization;
using System.Net;
using System.Text.Json.Serialization;
using Microsoft.Azure.Cosmos;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

namespace ShardedCounters.Cosmos;

/// <summary>
/// Azure Cosmos DB implementation of <see cref="IShardStore"/>.
/// </summary>
/// <remarks>
/// Cosmos can add to a numeric property server-side via <see cref="PatchOperation.Increment(string, long)"/>,
/// so an increment is one round trip with no read, no ETag, and no conflict — unlike Table Storage,
/// which must read-modify-write under optimistic concurrency. Sharding is still essential: a single
/// logical partition is capped at 10,000 RU/s no matter how cheap each write is, and every write to
/// one counter would land in that one partition.
/// <para>
/// Reads use the server-side <c>SUM</c> aggregate so the shard values are added in the service
/// rather than shipped to the client. Under <see cref="PartitionMode.Spread"/> the query still
/// fans out across partitions, which is the read cost that ADR-0003 trades for write throughput.
/// </para>
/// <para>
/// <b>Precision.</b> Cosmos stores JSON numbers as IEEE 754 doubles, so counter values are exact
/// only up to 2^53. That is roughly nine quadrillion — unreachable for any real counter — but it
/// is a lower ceiling than the <see cref="long"/> the API exposes, and worth knowing about.
/// </para>
/// </remarks>
public sealed class CosmosShardStore : IShardStore
{
    private const string MetadataPrefix = "$meta";

    private readonly Container _container;
    private readonly ShardedCounterOptions _options;
    private readonly CounterTelemetry _telemetry;
    private readonly TimeProvider _timeProvider;
    private readonly ILogger<CosmosShardStore> _logger;

    /// <summary>Creates the store.</summary>
    public CosmosShardStore(
        Container container,
        IOptions<ShardedCounterOptions> options,
        CounterTelemetry telemetry,
        TimeProvider timeProvider,
        ILogger<CosmosShardStore> logger)
    {
        ArgumentNullException.ThrowIfNull(container);
        ArgumentNullException.ThrowIfNull(options);
        ArgumentNullException.ThrowIfNull(telemetry);
        ArgumentNullException.ThrowIfNull(timeProvider);
        ArgumentNullException.ThrowIfNull(logger);

        _container = container;
        _options = options.Value;
        _telemetry = telemetry;
        _timeProvider = timeProvider;
        _logger = logger;
    }

    /// <inheritdoc />
    public string Name => "CosmosDb";

    /// <inheritdoc />
    public async Task IncrementAsync(
        ShardDelta delta,
        long epoch,
        TimeSpan? ttl,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(delta);

        var id = ShardId(delta.Key, epoch, delta.Shard);
        var partitionKey = new PartitionKey(ShardPartitionKey(delta.Key, delta.Shard));

        try
        {
            var response = await _container
                .PatchItemAsync<ShardDocument>(
                    id,
                    partitionKey,
                    [PatchOperation.Increment("/value", delta.Delta)],
                    cancellationToken: cancellationToken)
                .ConfigureAwait(false);

            RecordCharge(response.RequestCharge, "patch");
            return;
        }
        catch (CosmosException ex) when (ex.StatusCode == HttpStatusCode.NotFound)
        {
            // First write to this shard: the document has to exist before it can be patched.
        }

        try
        {
            var response = await _container
                .CreateItemAsync(
                    BuildDocument(delta.Key, delta.Shard, epoch, delta.Delta, ttl),
                    partitionKey,
                    cancellationToken: cancellationToken)
                .ConfigureAwait(false);

            RecordCharge(response.RequestCharge, "create");
        }
        catch (CosmosException ex) when (ex.StatusCode == HttpStatusCode.Conflict)
        {
            // Another writer created it first. Patch now succeeds, and because the patch is a
            // server-side add rather than a write of a computed value, neither delta is lost.
            var response = await _container
                .PatchItemAsync<ShardDocument>(
                    id,
                    partitionKey,
                    [PatchOperation.Increment("/value", delta.Delta)],
                    cancellationToken: cancellationToken)
                .ConfigureAwait(false);

            RecordCharge(response.RequestCharge, "patch-after-conflict");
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

        foreach (var group in deltas.GroupBy(d => ShardPartitionKey(d.Key, d.Shard)))
        {
            var entries = group.ToList();

            if (entries.Count > 1 && entries.Count <= 100)
            {
                if (await TryTransactionalBatchAsync(group.Key, entries, epoch, cancellationToken).ConfigureAwait(false))
                {
                    continue;
                }
            }

            // With bulk mode enabled the SDK regroups these concurrent calls by physical partition
            // itself, so issuing them together is still far cheaper than a serial loop.
            await Task.WhenAll(entries.Select(d => IncrementAsync(d, epoch, ttl, cancellationToken)))
                .ConfigureAwait(false);
        }
    }

    /// <inheritdoc />
    public async Task<long> SumAsync(CounterKey key, long epoch, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(key);

        // SUM runs in the service, so only the aggregate crosses the wire rather than one document
        // per shard. This is what keeps a wide counter's read affordable.
        //
        // "value" is a reserved word in the Cosmos SQL dialect, so the property must be reached
        // with bracket notation. Written as c.value the query is rejected outright as a syntax
        // error near 'value'.
        var query = new QueryDefinition(
                "SELECT VALUE SUM(c[\"value\"]) FROM c WHERE c.counterId = @counterId AND c.epoch = @epoch AND c.docType = @docType")
            .WithParameter("@counterId", key.CounterId)
            .WithParameter("@epoch", epoch)
            .WithParameter("@docType", ShardDocument.ShardType);

        using var iterator = _container.GetItemQueryIterator<double?>(query, requestOptions: QueryOptions(key));
        var total = 0d;

        while (iterator.HasMoreResults)
        {
            var page = await iterator.ReadNextAsync(cancellationToken).ConfigureAwait(false);
            RecordCharge(page.RequestCharge, "sum");

            foreach (var value in page)
            {
                total += value ?? 0;
            }
        }

        return (long)total;
    }

    /// <inheritdoc />
    public async Task<IReadOnlyList<ShardValue>> ReadShardsAsync(
        CounterKey key,
        long epoch,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(key);

        var query = new QueryDefinition(
                "SELECT * FROM c WHERE c.counterId = @counterId AND c.epoch = @epoch AND c.docType = @docType")
            .WithParameter("@counterId", key.CounterId)
            .WithParameter("@epoch", epoch)
            .WithParameter("@docType", ShardDocument.ShardType);

        using var iterator = _container.GetItemQueryIterator<ShardDocument>(query, requestOptions: QueryOptions(key));
        var values = new List<ShardValue>();

        while (iterator.HasMoreResults)
        {
            var page = await iterator.ReadNextAsync(cancellationToken).ConfigureAwait(false);
            RecordCharge(page.RequestCharge, "read-shards");

            values.AddRange(page.Select(d => new ShardValue(d.Shard, d.Value, d.UpdatedAt)));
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

        // GROUP BY lets the service fold every shard of every bucket into one row per bucket.
        var query = new QueryDefinition(
                """
                SELECT c.bucket AS bucket, SUM(c["value"]) AS total
                FROM c
                WHERE c.family = @family AND c.epoch = @epoch AND c.docType = @docType
                  AND c.bucket >= @low AND c.bucket < @high
                GROUP BY c.bucket
                """)
            .WithParameter("@family", family.CounterId)
            .WithParameter("@epoch", epoch)
            .WithParameter("@docType", ShardDocument.ShardType)
            .WithParameter("@low", low)
            .WithParameter("@high", high);

        using var iterator = _container.GetItemQueryIterator<BucketRow>(query);
        var results = new List<BucketTotal>();

        while (iterator.HasMoreResults)
        {
            var page = await iterator.ReadNextAsync(cancellationToken).ConfigureAwait(false);
            RecordCharge(page.RequestCharge, "read-range");

            foreach (var row in page)
            {
                if (row.Bucket is { Length: > 0 } bucket &&
                    TimeBucketResolver.TryParse(grain, bucket, out var start) &&
                    start >= from && start < to)
                {
                    results.Add(new BucketTotal(bucket, start, (long)row.Total));
                }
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
            var response = await _container
                .ReadItemAsync<MetadataDocument>(
                    MetadataId(family),
                    new PartitionKey(MetadataPartitionKey(family)),
                    cancellationToken: cancellationToken)
                .ConfigureAwait(false);

            RecordCharge(response.RequestCharge, "read-metadata");

            return new CounterMetadata(family, response.Resource.ShardCount, response.Resource.Epoch, response.Resource.UpdatedAt);
        }
        catch (CosmosException ex) when (ex.StatusCode == HttpStatusCode.NotFound)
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

        var id = MetadataId(family);
        var partitionKey = new PartitionKey(MetadataPartitionKey(family));

        for (var attempt = 0; attempt <= _options.MaxContentionRetries; attempt++)
        {
            MetadataDocument? existing = null;
            var etag = string.Empty;

            try
            {
                var read = await _container
                    .ReadItemAsync<MetadataDocument>(id, partitionKey, cancellationToken: cancellationToken)
                    .ConfigureAwait(false);

                existing = read.Resource;
                etag = read.ETag;
                RecordCharge(read.RequestCharge, "read-metadata");
            }
            catch (CosmosException ex) when (ex.StatusCode == HttpStatusCode.NotFound)
            {
                // First control record for this family.
            }

            // Max-merge, so concurrent updates commute and losing the race is harmless (ADR-0009).
            var document = new MetadataDocument
            {
                Id = id,
                PartitionKey = MetadataPartitionKey(family),
                DocType = MetadataDocument.MetadataType,
                Family = family.CounterId,
                ShardCount = Math.Max(shardCount, existing?.ShardCount ?? 0),
                Epoch = Math.Max(epoch, existing?.Epoch ?? 0),
                UpdatedAt = _timeProvider.GetUtcNow(),
            };

            try
            {
                var options = new ItemRequestOptions
                {
                    IfMatchEtag = existing is null ? null : etag,
                };

                var response = existing is null
                    ? await _container.CreateItemAsync(document, partitionKey, options, cancellationToken).ConfigureAwait(false)
                    : await _container.ReplaceItemAsync(document, id, partitionKey, options, cancellationToken).ConfigureAwait(false);

                RecordCharge(response.RequestCharge, "write-metadata");

                return new CounterMetadata(family, document.ShardCount, document.Epoch, document.UpdatedAt);
            }
            catch (CosmosException ex) when (ex.StatusCode is HttpStatusCode.Conflict or HttpStatusCode.PreconditionFailed)
            {
                if (attempt == _options.MaxContentionRetries)
                {
                    break;
                }
            }
        }

        // Every attempt lost, which means other writers committed values at least as advanced.
        return await GetMetadataAsync(family, cancellationToken).ConfigureAwait(false);
    }

    /// <inheritdoc />
    public async Task<int> PurgeStaleEpochsAsync(
        CounterKey family,
        long olderThanEpoch,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(family);

        var query = new QueryDefinition(
                "SELECT c.id, c.pk FROM c WHERE c.family = @family AND c.epoch < @epoch AND c.docType = @docType")
            .WithParameter("@family", family.CounterId)
            .WithParameter("@epoch", olderThanEpoch)
            .WithParameter("@docType", ShardDocument.ShardType);

        using var iterator = _container.GetItemQueryIterator<DocumentRef>(query);
        var removed = 0;

        while (iterator.HasMoreResults)
        {
            var page = await iterator.ReadNextAsync(cancellationToken).ConfigureAwait(false);
            RecordCharge(page.RequestCharge, "purge-query");

            foreach (var reference in page)
            {
                try
                {
                    var response = await _container
                        .DeleteItemAsync<ShardDocument>(
                            reference.Id, new PartitionKey(reference.PartitionKey), cancellationToken: cancellationToken)
                        .ConfigureAwait(false);

                    RecordCharge(response.RequestCharge, "purge-delete");
                    removed++;
                }
                catch (CosmosException ex) when (ex.StatusCode == HttpStatusCode.NotFound)
                {
                    // Already gone.
                }
            }
        }

        return removed;
    }

    private async Task<bool> TryTransactionalBatchAsync(
        string partitionKey,
        IReadOnlyList<ShardDelta> deltas,
        long epoch,
        CancellationToken cancellationToken)
    {
        var batch = _container.CreateTransactionalBatch(new PartitionKey(partitionKey));

        foreach (var delta in deltas)
        {
            batch.PatchItem(ShardId(delta.Key, epoch, delta.Shard), [PatchOperation.Increment("/value", delta.Delta)]);
        }

        using var response = await batch.ExecuteAsync(cancellationToken).ConfigureAwait(false);
        RecordCharge(response.RequestCharge, "batch");

        if (response.IsSuccessStatusCode)
        {
            return true;
        }

        // A transactional batch is all-or-nothing, so one missing document fails the whole thing
        // and nothing was written. Falling back to per-item writes creates the documents on the way.
        _logger.LogDebug(
            "Transactional batch on {PartitionKey} returned {Status}; falling back to individual patches.",
            partitionKey,
            response.StatusCode);

        return false;
    }

    private ShardDocument BuildDocument(CounterKey key, int shard, long epoch, long value, TimeSpan? ttl) => new()
    {
        Id = ShardId(key, epoch, shard),
        PartitionKey = ShardPartitionKey(key, shard),
        DocType = ShardDocument.ShardType,
        CounterId = key.CounterId,
        Family = key.Family.CounterId,
        Bucket = key.Bucket ?? string.Empty,
        Epoch = epoch,
        Shard = shard,
        Value = value,
        UpdatedAt = _timeProvider.GetUtcNow(),
        TimeToLiveSeconds = ttl is { } lifetime ? (int)Math.Max(1, lifetime.TotalSeconds) : null,
    };

    /// <summary>
    /// Scopes a query to one partition when the layout allows it. Under
    /// <see cref="PartitionMode.Colocated"/> a counter's shards share a partition, so the query can
    /// be pinned; under <see cref="PartitionMode.Spread"/> they cannot, and it fans out.
    /// </summary>
    private QueryRequestOptions? QueryOptions(CounterKey key) =>
        _options.PartitionMode == PartitionMode.Colocated
            ? new QueryRequestOptions { PartitionKey = new PartitionKey(key.CounterId) }
            : null;

    private string ShardPartitionKey(CounterKey key, int shard) =>
        _options.PartitionMode == PartitionMode.Colocated
            ? key.CounterId
            : string.Create(CultureInfo.InvariantCulture, $"{key.CounterId}{CounterKey.Separator}{shard:D6}");

    private static string ShardId(CounterKey key, long epoch, int shard) =>
        string.Create(CultureInfo.InvariantCulture, $"{key.CounterId}{CounterKey.Separator}e{epoch:D19}s{shard:D6}");

    private static string MetadataId(CounterKey family) =>
        string.Concat(MetadataPrefix, CounterKey.Separator, family.CounterId);

    private static string MetadataPartitionKey(CounterKey family) =>
        string.Concat(MetadataPrefix, CounterKey.Separator, family.CounterId);

    private void RecordCharge(double requestCharge, string operation) =>
        _telemetry.RequestCharge.Record(
            requestCharge,
            new KeyValuePair<string, object?>("store", Name),
            new KeyValuePair<string, object?>("operation", operation));

    private sealed record BucketRow
    {
        [JsonPropertyName("bucket")]
        public string? Bucket { get; init; }

        [JsonPropertyName("total")]
        public double Total { get; init; }
    }

    private sealed record DocumentRef
    {
        [JsonPropertyName("id")]
        public string Id { get; init; } = string.Empty;

        [JsonPropertyName("pk")]
        public string PartitionKey { get; init; } = string.Empty;
    }
}
