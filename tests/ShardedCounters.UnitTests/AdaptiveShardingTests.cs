using ShardedCounters.Stores;

namespace ShardedCounters.UnitTests;

public sealed class AdaptiveShardingTests
{
    private static readonly CounterKey Key = CounterKey.Create("orders", "placed");

    [Fact]
    public async Task A_contended_shard_sheds_to_another_and_the_write_still_lands()
    {
        // Shard 0 is permanently contended. Retrying it forever would livelock, so the write must
        // move elsewhere and still succeed.
        var store = new ContendedShardStore(new InMemoryShardStore(), shard => shard == 0);
        var harness = TestHarness.Create(o => o.InitialShardCount = 8, store: store, selector: new FixedShardSelector(0));

        await harness.Client.IncrementAsync(Key, 5);

        Assert.True(store.Conflicts > 0);
        Assert.Equal(5, (await harness.Client.GetAsync(Key, ReadConsistency.Fresh)).Value);
    }

    [Fact]
    public async Task Contention_that_never_clears_surfaces_as_an_error()
    {
        var store = new ContendedShardStore(new InMemoryShardStore(), _ => true);
        var harness = TestHarness.Create(o =>
        {
            o.InitialShardCount = 4;
            o.MaxShedAttempts = 2;
        }, store: store);

        await Assert.ThrowsAsync<ShardContentionException>(() => harness.Client.IncrementAsync(Key));
    }

    [Fact]
    public async Task Sustained_contention_grows_the_shard_count()
    {
        var store = new ContendedShardStore(new InMemoryShardStore(), shard => shard % 2 == 0);
        var harness = TestHarness.Create(o =>
        {
            o.InitialShardCount = 4;
            o.MaxShardCount = 64;
            o.AdaptiveSampleSize = 10;
            o.ConflictRatioThreshold = 0.05;
        }, store: store, selector: new RandomShardSelector());

        for (var i = 0; i < 200; i++)
        {
            await harness.Client.IncrementAsync(Key);
        }

        var metadata = await harness.Client.GetMetadataAsync(Key.Family);

        Assert.True(metadata.ShardCount > 4, $"Shard count never grew (still {metadata.ShardCount}).");
        Assert.True(metadata.ShardCount <= 64);
    }

    [Fact]
    public async Task Growth_never_exceeds_the_configured_ceiling()
    {
        var store = new ContendedShardStore(new InMemoryShardStore(), shard => shard % 2 == 0);
        var harness = TestHarness.Create(o =>
        {
            o.InitialShardCount = 4;
            o.MaxShardCount = 8;
            o.AdaptiveSampleSize = 5;
            o.ConflictRatioThreshold = 0.01;
        }, store: store, selector: new RandomShardSelector());

        for (var i = 0; i < 500; i++)
        {
            await harness.Client.IncrementAsync(Key);
        }

        Assert.Equal(8, (await harness.Client.GetMetadataAsync(Key.Family)).ShardCount);
    }

    [Fact]
    public async Task An_uncontended_counter_never_grows()
    {
        var store = new InMemoryShardStore();
        var harness = TestHarness.Create(o =>
        {
            o.InitialShardCount = 4;
            o.AdaptiveSampleSize = 10;
        }, store: store);

        for (var i = 0; i < 500; i++)
        {
            await harness.Client.IncrementAsync(Key);
        }

        Assert.Equal(4, (await harness.Client.GetMetadataAsync(Key.Family)).ShardCount);

        // A counter that never grew writes no control record at all, so there is nothing for
        // another instance to read back and no write cost on the common path.
        Assert.Equal(0, (await store.GetMetadataAsync(Key.Family)).ShardCount);
    }

    // The safety property that makes unsynchronised growth sound: readers aggregate every shard
    // record they find, so a value written under a smaller shard count is never orphaned.
    [Fact]
    public async Task Growth_never_loses_a_previously_written_value()
    {
        var store = new InMemoryShardStore();
        var harness = TestHarness.Create(o =>
        {
            o.InitialShardCount = 2;
            o.MaxShardCount = 64;
            o.EnableAdaptiveSharding = false;
        }, store: store, selector: new RandomShardSelector());

        for (var i = 0; i < 100; i++)
        {
            await harness.Client.IncrementAsync(Key);
        }

        Assert.Equal(100, (await harness.Client.GetAsync(Key, ReadConsistency.Fresh)).Value);

        // Widen the counter behind the client's back, exactly as another instance's growth would.
        await store.UpdateMetadataAsync(Key.Family, shardCount: 64, epoch: 0);
        harness.Time.Advance(TimeSpan.FromMinutes(5));

        for (var i = 0; i < 100; i++)
        {
            await harness.Client.IncrementAsync(Key);
        }

        var shards = await harness.Client.GetShardsAsync(Key);

        Assert.Equal(200, (await harness.Client.GetAsync(Key, ReadConsistency.Fresh)).Value);
        Assert.True(shards.Count > 2, "Later writes should have reached shards beyond the original two.");
    }

    [Fact]
    public async Task Metadata_updates_keep_the_larger_shard_count_under_concurrency()
    {
        // Update is a max-merge, so two instances growing at once cannot shrink each other.
        var store = new InMemoryShardStore();
        var family = Key.Family;

        await Task.WhenAll(
            Enumerable.Range(1, 32).Select(i => store.UpdateMetadataAsync(family, shardCount: i * 2, epoch: 0)));

        Assert.Equal(64, (await store.GetMetadataAsync(family)).ShardCount);
    }

    private sealed class FixedShardSelector(int shard) : IShardSelector
    {
        public ShardSelectionStrategy Strategy => ShardSelectionStrategy.KeyHash;

        public int Select(CounterKey key, int shardCount, string? affinityKey) => shard % shardCount;
    }
}
