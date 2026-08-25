using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using ShardedCounters.Tables;

namespace ShardedCounters.IntegrationTests;

/// <summary>
/// Exercises the Table Storage provider against Azurite. These are the tests that would catch a
/// lost update caused by mishandled optimistic concurrency, which no in-memory test can.
/// </summary>
[Collection("Azurite")]
public sealed class TableShardStoreTests
{
    private const string TableName = "shardedcounterstests";

    private static CounterKey NewKey([System.Runtime.CompilerServices.CallerMemberName] string name = "") =>
        CounterKey.Create($"it{Guid.NewGuid():N}", name.ToLowerInvariant());

    private static TableShardStore CreateStore(PartitionMode mode = PartitionMode.Spread, TimeProvider? time = null)
    {
        var options = new ShardedCounterOptions
        {
            PartitionMode = mode,
            MaxContentionRetries = 12,
            ContentionBackoff = TimeSpan.FromMilliseconds(5),
        };

        return new TableShardStore(
            Emulators.OpenTable(TableName),
            Options.Create(options),
            time ?? TimeProvider.System,
            NullLogger<TableShardStore>.Instance);
    }

    [SkippableTheory]
    [InlineData(PartitionMode.Spread)]
    [InlineData(PartitionMode.Colocated)]
    public async Task Increment_then_sum_round_trips(PartitionMode mode)
    {
        Skip.IfNot(Emulators.AzuriteAvailable, Emulators.AzuriteSkip);

        var store = CreateStore(mode);
        var key = NewKey();

        await store.IncrementAsync(new ShardDelta(key, 0, 5), epoch: 0, ttl: null);
        await store.IncrementAsync(new ShardDelta(key, 1, 7), epoch: 0, ttl: null);

        Assert.Equal(12, await store.SumAsync(key, epoch: 0));
    }

    [SkippableFact]
    public async Task Repeated_increments_accumulate_on_one_shard()
    {
        Skip.IfNot(Emulators.AzuriteAvailable, Emulators.AzuriteSkip);

        var store = CreateStore();
        var key = NewKey();

        for (var i = 0; i < 20; i++)
        {
            await store.IncrementAsync(new ShardDelta(key, 3, 2), epoch: 0, ttl: null);
        }

        Assert.Equal(40, await store.SumAsync(key, epoch: 0));
    }

    // The central claim of the pattern, verified against a real optimistic-concurrency store:
    // spreading writers across shards keeps every update, where one shared record would not.
    [SkippableFact]
    public async Task Concurrent_writers_across_shards_lose_no_updates()
    {
        Skip.IfNot(Emulators.AzuriteAvailable, Emulators.AzuriteSkip);

        const int Writers = 16;
        const int PerWriter = 25;

        var store = CreateStore();
        var key = NewKey();

        await Task.WhenAll(Enumerable.Range(0, Writers).Select(writer => Task.Run(async () =>
        {
            for (var i = 0; i < PerWriter; i++)
            {
                // One shard per writer, which is exactly what instance affinity produces.
                await store.IncrementAsync(new ShardDelta(key, writer, 1), epoch: 0, ttl: null);
            }
        })));

        Assert.Equal(Writers * PerWriter, await store.SumAsync(key, epoch: 0));
    }

    // Deliberately points every writer at one record so the ETag conflict path is really taken.
    // Without the retry loop this is precisely where updates would silently disappear.
    [SkippableFact]
    public async Task Contending_writers_on_a_single_shard_still_lose_no_updates()
    {
        Skip.IfNot(Emulators.AzuriteAvailable, Emulators.AzuriteSkip);

        const int Writers = 8;
        const int PerWriter = 15;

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
    public async Task Shard_reads_report_each_shard_separately()
    {
        Skip.IfNot(Emulators.AzuriteAvailable, Emulators.AzuriteSkip);

        var store = CreateStore();
        var key = NewKey();

        await store.IncrementAsync(new ShardDelta(key, 0, 4), epoch: 0, ttl: null);
        await store.IncrementAsync(new ShardDelta(key, 2, 6), epoch: 0, ttl: null);

        var shards = await store.ReadShardsAsync(key, epoch: 0);

        Assert.Equal(2, shards.Count);
        Assert.Equal([0, 2], shards.Select(s => s.Shard).ToList());
        Assert.Equal([4L, 6L], shards.Select(s => s.Value).ToList());
    }

    [SkippableFact]
    public async Task Negative_deltas_decrement()
    {
        Skip.IfNot(Emulators.AzuriteAvailable, Emulators.AzuriteSkip);

        var store = CreateStore();
        var key = NewKey();

        await store.IncrementAsync(new ShardDelta(key, 0, 10), epoch: 0, ttl: null);
        await store.IncrementAsync(new ShardDelta(key, 0, -3), epoch: 0, ttl: null);

        Assert.Equal(7, await store.SumAsync(key, epoch: 0));
    }

    [SkippableFact]
    public async Task Epochs_are_isolated_from_each_other()
    {
        Skip.IfNot(Emulators.AzuriteAvailable, Emulators.AzuriteSkip);

        var store = CreateStore();
        var key = NewKey();

        await store.IncrementAsync(new ShardDelta(key, 0, 10), epoch: 0, ttl: null);
        await store.IncrementAsync(new ShardDelta(key, 0, 3), epoch: 1, ttl: null);

        Assert.Equal(10, await store.SumAsync(key, epoch: 0));
        Assert.Equal(3, await store.SumAsync(key, epoch: 1));
    }

    [SkippableFact]
    public async Task Superseded_epochs_can_be_purged()
    {
        Skip.IfNot(Emulators.AzuriteAvailable, Emulators.AzuriteSkip);

        var store = CreateStore();
        var key = NewKey();

        await store.IncrementAsync(new ShardDelta(key, 0, 10), epoch: 0, ttl: null);
        await store.IncrementAsync(new ShardDelta(key, 0, 3), epoch: 1, ttl: null);

        Assert.Equal(1, await store.PurgeStaleEpochsAsync(key.Family, olderThanEpoch: 1));
        Assert.Equal(0, await store.SumAsync(key, epoch: 0));
        Assert.Equal(3, await store.SumAsync(key, epoch: 1));
    }

    [SkippableFact]
    public async Task Batched_increments_are_applied()
    {
        Skip.IfNot(Emulators.AzuriteAvailable, Emulators.AzuriteSkip);

        var store = CreateStore(PartitionMode.Colocated);
        var key = NewKey();

        // Colocated puts these in one partition, so the provider takes its entity-group
        // transaction path rather than writing them one at a time.
        await store.IncrementBatchAsync(
            [
                new ShardDelta(key, 0, 1),
                new ShardDelta(key, 1, 2),
                new ShardDelta(key, 2, 3),
            ],
            epoch: 0,
            ttl: null);

        Assert.Equal(6, await store.SumAsync(key, epoch: 0));

        // Run again to cover the update branch, where every entity already exists and carries an ETag.
        await store.IncrementBatchAsync(
            [
                new ShardDelta(key, 0, 1),
                new ShardDelta(key, 1, 2),
                new ShardDelta(key, 2, 3),
            ],
            epoch: 0,
            ttl: null);

        Assert.Equal(12, await store.SumAsync(key, epoch: 0));
    }

    [SkippableFact]
    public async Task Metadata_round_trips_and_merges_upwards()
    {
        Skip.IfNot(Emulators.AzuriteAvailable, Emulators.AzuriteSkip);

        var store = CreateStore();
        var key = NewKey();

        Assert.Equal(0, (await store.GetMetadataAsync(key.Family)).ShardCount);

        await store.UpdateMetadataAsync(key.Family, shardCount: 16, epoch: 0);
        Assert.Equal(16, (await store.GetMetadataAsync(key.Family)).ShardCount);

        // A stale writer must never be able to shrink the shard count or rewind the epoch.
        await store.UpdateMetadataAsync(key.Family, shardCount: 4, epoch: 0);

        var merged = await store.GetMetadataAsync(key.Family);
        Assert.Equal(16, merged.ShardCount);

        await store.UpdateMetadataAsync(key.Family, shardCount: 16, epoch: 3);
        Assert.Equal(3, (await store.GetMetadataAsync(key.Family)).Epoch);
    }

    [SkippableFact]
    public async Task Concurrent_metadata_growth_settles_on_the_largest_value()
    {
        Skip.IfNot(Emulators.AzuriteAvailable, Emulators.AzuriteSkip);

        var store = CreateStore();
        var key = NewKey();

        await Task.WhenAll(
            Enumerable.Range(1, 8).Select(i => store.UpdateMetadataAsync(key.Family, shardCount: i * 4, epoch: 0)));

        Assert.Equal(32, (await store.GetMetadataAsync(key.Family)).ShardCount);
    }

    [SkippableFact]
    public async Task Bucketed_records_can_be_read_as_a_range()
    {
        Skip.IfNot(Emulators.AzuriteAvailable, Emulators.AzuriteSkip);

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
        Skip.IfNot(Emulators.AzuriteAvailable, Emulators.AzuriteSkip);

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

    // Table Storage has no TTL of its own, so the provider has to enforce expiry on read and
    // reclaim the space separately (ADR-0010).
    [SkippableFact]
    public async Task Expired_records_stop_counting_and_can_be_purged()
    {
        Skip.IfNot(Emulators.AzuriteAvailable, Emulators.AzuriteSkip);

        var time = new Microsoft.Extensions.Time.Testing.FakeTimeProvider(DateTimeOffset.UtcNow);
        var store = CreateStore(time: time);
        var key = NewKey();

        await store.IncrementAsync(new ShardDelta(key, 0, 5), epoch: 0, ttl: TimeSpan.FromMinutes(10));
        Assert.Equal(5, await store.SumAsync(key, epoch: 0));

        time.Advance(TimeSpan.FromMinutes(11));

        Assert.Equal(0, await store.SumAsync(key, epoch: 0));
        Assert.True(await store.PurgeExpiredAsync() >= 1);
    }

    [SkippableFact]
    public async Task An_expired_record_restarts_from_zero_rather_than_resuming()
    {
        Skip.IfNot(Emulators.AzuriteAvailable, Emulators.AzuriteSkip);

        var time = new Microsoft.Extensions.Time.Testing.FakeTimeProvider(DateTimeOffset.UtcNow);
        var store = CreateStore(time: time);
        var key = NewKey();

        await store.IncrementAsync(new ShardDelta(key, 0, 100), epoch: 0, ttl: TimeSpan.FromMinutes(10));
        time.Advance(TimeSpan.FromMinutes(11));

        // The old value is logically gone even though the purge has not run yet, so a new write
        // must not silently resurrect it.
        await store.IncrementAsync(new ShardDelta(key, 0, 1), epoch: 0, ttl: TimeSpan.FromMinutes(10));

        Assert.Equal(1, await store.SumAsync(key, epoch: 0));
    }

    [SkippableFact]
    public async Task Overflow_is_reported_rather_than_wrapping()
    {
        Skip.IfNot(Emulators.AzuriteAvailable, Emulators.AzuriteSkip);

        var store = CreateStore();
        var key = NewKey();

        await store.IncrementAsync(new ShardDelta(key, 0, long.MaxValue - 1), epoch: 0, ttl: null);

        await Assert.ThrowsAsync<CounterOverflowException>(
            () => store.IncrementAsync(new ShardDelta(key, 0, 100), epoch: 0, ttl: null));
    }

    [SkippableFact]
    public async Task An_unknown_counter_sums_to_zero()
    {
        Skip.IfNot(Emulators.AzuriteAvailable, Emulators.AzuriteSkip);

        Assert.Equal(0, await CreateStore().SumAsync(NewKey(), epoch: 0));
    }
}

/// <summary>Serialises Azurite-backed suites so they do not contend on shared table creation.</summary>
[CollectionDefinition("Azurite", DisableParallelization = true)]
public sealed class AzuriteCollection;
