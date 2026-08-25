using Microsoft.Azure.Cosmos;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using ShardedCounters.Cosmos;

namespace ShardedCounters.IntegrationTests;

/// <summary>
/// Exercises the Cosmos DB provider against the local emulator.
/// </summary>
/// <remarks>
/// The emulator needs Docker and takes a while to become ready, so every test here skips cleanly
/// when it is absent. The behaviour under test is genuinely different from Table Storage —
/// server-side patch increments, server-side SUM and GROUP BY, native TTL — so these cannot be
/// substituted by the Azurite suite.
/// </remarks>
[Collection("Cosmos")]
public sealed class CosmosShardStoreTests : IAsyncLifetime
{
    private const string DatabaseName = "shardedcounterstests";
    private const string ContainerName = "counters";

    private CosmosClient? _client;
    private Container? _container;

    public async Task InitializeAsync()
    {
        if (!Emulators.CosmosAvailable)
        {
            return;
        }

        _client = Emulators.OpenCosmos();

        var database = await _client.CreateDatabaseIfNotExistsAsync(DatabaseName);

        // DefaultTimeToLive = -1 enables per-item TTL without expiring anything by default, which
        // is what lets bucketed counters carry their own lifetime (ADR-0010).
        var container = await database.Database.CreateContainerIfNotExistsAsync(
            new ContainerProperties(ContainerName, "/pk") { DefaultTimeToLive = -1 },
            ThroughputProperties.CreateManualThroughput(400));

        _container = container.Container;
    }

    public Task DisposeAsync()
    {
        _client?.Dispose();
        return Task.CompletedTask;
    }

    private static CounterKey NewKey([System.Runtime.CompilerServices.CallerMemberName] string name = "") =>
        CounterKey.Create($"ct{Guid.NewGuid():N}", name.ToLowerInvariant());

    private CosmosShardStore CreateStore(PartitionMode mode = PartitionMode.Spread) =>
        new(
            _container!,
            Options.Create(new ShardedCounterOptions { PartitionMode = mode }),
            new CounterTelemetry(),
            TimeProvider.System,
            NullLogger<CosmosShardStore>.Instance);

    [SkippableTheory]
    [InlineData(PartitionMode.Spread)]
    [InlineData(PartitionMode.Colocated)]
    public async Task Increment_then_sum_round_trips(PartitionMode mode)
    {
        Skip.IfNot(Emulators.CosmosAvailable, Emulators.CosmosSkip);

        var store = CreateStore(mode);
        var key = NewKey();

        await store.IncrementAsync(new ShardDelta(key, 0, 5), epoch: 0, ttl: null);
        await store.IncrementAsync(new ShardDelta(key, 1, 7), epoch: 0, ttl: null);

        Assert.Equal(12, await store.SumAsync(key, epoch: 0));
    }

    [SkippableFact]
    public async Task Repeated_increments_accumulate_on_one_shard()
    {
        Skip.IfNot(Emulators.CosmosAvailable, Emulators.CosmosSkip);

        var store = CreateStore();
        var key = NewKey();

        for (var i = 0; i < 20; i++)
        {
            await store.IncrementAsync(new ShardDelta(key, 3, 2), epoch: 0, ttl: null);
        }

        Assert.Equal(40, await store.SumAsync(key, epoch: 0));
    }

    // Cosmos adds server-side, so unlike Table Storage there is no read-modify-write to lose.
    // Hammering one shard from many threads should therefore be exact with no retry logic at all.
    [SkippableFact]
    public async Task Concurrent_writers_on_a_single_shard_lose_no_updates()
    {
        Skip.IfNot(Emulators.CosmosAvailable, Emulators.CosmosSkip);

        const int Writers = 8;
        const int PerWriter = 25;

        var store = CreateStore();
        var key = NewKey();

        await Task.WhenAll(Enumerable.Range(0, Writers).Select(_ => Task.Run(async () =>
        {
            for (var i = 0; i < PerWriter; i++)
            {
                await store.IncrementAsync(new ShardDelta(key, 0, 1), epoch: 0, ttl: null);
            }
        })));

        Assert.Equal(Writers * PerWriter, await store.SumAsync(key, epoch: 0));
    }

    [SkippableFact]
    public async Task Concurrent_writers_across_shards_lose_no_updates()
    {
        Skip.IfNot(Emulators.CosmosAvailable, Emulators.CosmosSkip);

        const int Writers = 12;
        const int PerWriter = 20;

        var store = CreateStore();
        var key = NewKey();

        await Task.WhenAll(Enumerable.Range(0, Writers).Select(writer => Task.Run(async () =>
        {
            for (var i = 0; i < PerWriter; i++)
            {
                await store.IncrementAsync(new ShardDelta(key, writer, 1), epoch: 0, ttl: null);
            }
        })));

        Assert.Equal(Writers * PerWriter, await store.SumAsync(key, epoch: 0));
    }

    [SkippableFact]
    public async Task Shard_reads_report_each_shard_separately()
    {
        Skip.IfNot(Emulators.CosmosAvailable, Emulators.CosmosSkip);

        var store = CreateStore();
        var key = NewKey();

        await store.IncrementAsync(new ShardDelta(key, 0, 4), epoch: 0, ttl: null);
        await store.IncrementAsync(new ShardDelta(key, 2, 6), epoch: 0, ttl: null);

        var shards = await store.ReadShardsAsync(key, epoch: 0);

        Assert.Equal([0, 2], shards.Select(s => s.Shard).ToList());
        Assert.Equal([4L, 6L], shards.Select(s => s.Value).ToList());
    }

    [SkippableFact]
    public async Task Negative_deltas_decrement()
    {
        Skip.IfNot(Emulators.CosmosAvailable, Emulators.CosmosSkip);

        var store = CreateStore();
        var key = NewKey();

        await store.IncrementAsync(new ShardDelta(key, 0, 10), epoch: 0, ttl: null);
        await store.IncrementAsync(new ShardDelta(key, 0, -3), epoch: 0, ttl: null);

        Assert.Equal(7, await store.SumAsync(key, epoch: 0));
    }

    [SkippableFact]
    public async Task Epochs_are_isolated_and_stale_ones_can_be_purged()
    {
        Skip.IfNot(Emulators.CosmosAvailable, Emulators.CosmosSkip);

        var store = CreateStore();
        var key = NewKey();

        await store.IncrementAsync(new ShardDelta(key, 0, 10), epoch: 0, ttl: null);
        await store.IncrementAsync(new ShardDelta(key, 0, 3), epoch: 1, ttl: null);

        Assert.Equal(10, await store.SumAsync(key, epoch: 0));
        Assert.Equal(3, await store.SumAsync(key, epoch: 1));

        Assert.Equal(1, await store.PurgeStaleEpochsAsync(key.Family, olderThanEpoch: 1));
        Assert.Equal(0, await store.SumAsync(key, epoch: 0));
        Assert.Equal(3, await store.SumAsync(key, epoch: 1));
    }

    [SkippableFact]
    public async Task Batched_increments_are_applied()
    {
        Skip.IfNot(Emulators.CosmosAvailable, Emulators.CosmosSkip);

        var store = CreateStore(PartitionMode.Colocated);
        var key = NewKey();

        ShardDelta[] deltas =
        [
            new(key, 0, 1),
            new(key, 1, 2),
            new(key, 2, 3),
        ];

        // The first pass has no documents to patch, so the transactional batch fails as a unit and
        // the provider falls back to per-item writes that create them.
        await store.IncrementBatchAsync(deltas, epoch: 0, ttl: null);
        Assert.Equal(6, await store.SumAsync(key, epoch: 0));

        // The second pass finds every document present and takes the batch path.
        await store.IncrementBatchAsync(deltas, epoch: 0, ttl: null);
        Assert.Equal(12, await store.SumAsync(key, epoch: 0));
    }

    [SkippableFact]
    public async Task Metadata_round_trips_and_merges_upwards()
    {
        Skip.IfNot(Emulators.CosmosAvailable, Emulators.CosmosSkip);

        var store = CreateStore();
        var key = NewKey();

        Assert.Equal(0, (await store.GetMetadataAsync(key.Family)).ShardCount);

        await store.UpdateMetadataAsync(key.Family, shardCount: 16, epoch: 0);
        Assert.Equal(16, (await store.GetMetadataAsync(key.Family)).ShardCount);

        // A stale writer must not be able to shrink the shard count or rewind the epoch.
        await store.UpdateMetadataAsync(key.Family, shardCount: 4, epoch: 0);
        Assert.Equal(16, (await store.GetMetadataAsync(key.Family)).ShardCount);

        await store.UpdateMetadataAsync(key.Family, shardCount: 16, epoch: 3);
        Assert.Equal(3, (await store.GetMetadataAsync(key.Family)).Epoch);
    }

    [SkippableFact]
    public async Task Concurrent_metadata_growth_settles_on_the_largest_value()
    {
        Skip.IfNot(Emulators.CosmosAvailable, Emulators.CosmosSkip);

        var store = CreateStore();
        var key = NewKey();

        await Task.WhenAll(
            Enumerable.Range(1, 8).Select(i => store.UpdateMetadataAsync(key.Family, shardCount: i * 4, epoch: 0)));

        Assert.Equal(32, (await store.GetMetadataAsync(key.Family)).ShardCount);
    }

    // Exercises the server-side GROUP BY path, which folds every shard of every bucket into one
    // row per bucket instead of returning a document per shard.
    [SkippableFact]
    public async Task Bucketed_records_can_be_read_as_a_range()
    {
        Skip.IfNot(Emulators.CosmosAvailable, Emulators.CosmosSkip);

        var store = CreateStore();
        var family = NewKey();
        var from = new DateTimeOffset(2026, 8, 25, 14, 0, 0, TimeSpan.Zero);

        for (var hour = 0; hour < 4; hour++)
        {
            var bucket = TimeBucketResolver.Format(TimeGrain.Hour, from.AddHours(hour));
            var key = family.WithBucket(TimeGrain.Hour, bucket);

            await store.IncrementAsync(new ShardDelta(key, 0, hour + 1), epoch: 0, ttl: null);
            await store.IncrementAsync(new ShardDelta(key, 1, hour + 1), epoch: 0, ttl: null);
        }

        var buckets = await store.ReadRangeAsync(family, TimeGrain.Hour, from, from.AddHours(4), epoch: 0);

        Assert.Equal(4, buckets.Count);
        Assert.Equal([2L, 4L, 6L, 8L], buckets.Select(b => b.Value).ToList());
        Assert.Equal(buckets.OrderBy(b => b.Start).ToList(), buckets);
    }

    [SkippableFact]
    public async Task A_range_read_excludes_buckets_outside_the_window()
    {
        Skip.IfNot(Emulators.CosmosAvailable, Emulators.CosmosSkip);

        var store = CreateStore();
        var family = NewKey();
        var from = new DateTimeOffset(2026, 8, 25, 14, 0, 0, TimeSpan.Zero);

        for (var hour = 0; hour < 6; hour++)
        {
            var bucket = TimeBucketResolver.Format(TimeGrain.Hour, from.AddHours(hour));
            await store.IncrementAsync(
                new ShardDelta(family.WithBucket(TimeGrain.Hour, bucket), 0, 10), epoch: 0, ttl: null);
        }

        var buckets = await store.ReadRangeAsync(
            family, TimeGrain.Hour, from.AddHours(2), from.AddHours(4), epoch: 0);

        Assert.Equal(2, buckets.Count);
        Assert.Equal(20, buckets.Sum(b => b.Value));
    }

    [SkippableFact]
    public async Task An_unknown_counter_sums_to_zero()
    {
        Skip.IfNot(Emulators.CosmosAvailable, Emulators.CosmosSkip);

        Assert.Equal(0, await CreateStore().SumAsync(NewKey(), epoch: 0));
    }
}

/// <summary>Serialises the Cosmos suites, which share one emulator database.</summary>
[CollectionDefinition("Cosmos", DisableParallelization = true)]
public sealed class CosmosCollection;
