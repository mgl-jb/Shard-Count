using Microsoft.Extensions.Logging.Abstractions;
using ShardedCounters.Stores;

namespace ShardedCounters.UnitTests;

public sealed class CacheAndResetTests
{
    private static readonly CounterKey Key = CounterKey.Create("orders", "placed");

    [Fact]
    public async Task A_cached_read_is_served_from_the_cache_after_the_first_miss()
    {
        var harness = TestHarness.Create();

        await harness.Client.IncrementAsync(Key, 5);

        Assert.Equal(TotalSource.Store, (await harness.Client.GetAsync(Key)).Source);
        Assert.Equal(TotalSource.Cache, (await harness.Client.GetAsync(Key)).Source);
    }

    [Fact]
    public async Task A_fresh_read_always_bypasses_the_cache()
    {
        var harness = TestHarness.Create();

        await harness.Client.IncrementAsync(Key, 5);
        await harness.Client.GetAsync(Key);

        Assert.Equal(TotalSource.Store, (await harness.Client.GetAsync(Key, ReadConsistency.Fresh)).Source);
    }

    [Fact]
    public async Task Staleness_is_bounded_by_the_cache_ttl()
    {
        // The documented contract: a cached read may lag, but never by more than the TTL.
        var store = new InMemoryShardStore();
        var harness = TestHarness.Create(o =>
        {
            o.CacheTtl = TimeSpan.FromSeconds(5);
            o.CacheTtlJitter = 0;
        }, store: store);

        await harness.Client.IncrementAsync(Key, 5);
        await harness.Client.GetAsync(Key);

        // Write straight to the store so the cache cannot learn about it.
        await store.IncrementAsync(new ShardDelta(Key, 7, 100), epoch: 0, ttl: null);

        Assert.Equal(5, (await harness.Client.GetAsync(Key)).Value);

        harness.Time.Advance(TimeSpan.FromSeconds(6));

        Assert.Equal(105, (await harness.Client.GetAsync(Key)).Value);
    }

    [Fact]
    public async Task Writes_keep_a_warm_cache_entry_current()
    {
        var harness = TestHarness.Create(o => o.CacheTtlJitter = 0);

        await harness.Client.IncrementAsync(Key, 5);
        await harness.Client.GetAsync(Key);
        await harness.Client.IncrementAsync(Key, 3);

        var cached = await harness.Client.GetAsync(Key);

        Assert.Equal(TotalSource.Cache, cached.Source);
        Assert.Equal(8, cached.Value);
    }

    [Fact]
    public async Task Adjusting_a_cold_entry_does_not_invent_a_total()
    {
        // Seeding a cache entry from a delta alone would publish a total missing every earlier
        // write, which is far worse than a miss.
        var cache = new InMemoryTotalCache();

        await cache.AdjustAsync("orders|placed|e0", 50);

        Assert.Null(await cache.TryGetAsync("orders|placed|e0"));
    }

    [Fact]
    public async Task A_broken_cache_degrades_to_store_reads_instead_of_failing()
    {
        var inner = new BrokenTotalCache();
        var failOpen = new FailOpenTotalCache(
            inner, new CounterTelemetry(), NullLogger<FailOpenTotalCache>.Instance);

        var harness = TestHarness.Create(cache: failOpen);

        await harness.Client.IncrementAsync(Key, 9);

        Assert.Equal(9, (await harness.Client.GetAsync(Key)).Value);
        Assert.Equal(9, (await harness.Client.GetAsync(Key, ReadConsistency.Fresh)).Value);
    }

    [Fact]
    public async Task The_fail_open_cache_still_honours_caller_cancellation()
    {
        // Absorbing a real cancellation would turn a shutdown into a silent cache miss.
        var failOpen = new FailOpenTotalCache(
            new CancellingTotalCache(), new CounterTelemetry(), NullLogger<FailOpenTotalCache>.Instance);

        using var cts = new CancellationTokenSource();
        await cts.CancelAsync();

        await Assert.ThrowsAnyAsync<OperationCanceledException>(
            async () => await failOpen.TryGetAsync("k", cts.Token));
    }

    [Fact]
    public async Task Reset_zeroes_the_counter()
    {
        var harness = TestHarness.Create();

        await harness.Client.IncrementAsync(Key, 42);
        await harness.Client.ResetAsync(Key);

        Assert.Equal(0, (await harness.Client.GetAsync(Key, ReadConsistency.Fresh)).Value);
    }

    [Fact]
    public async Task Reset_does_not_serve_the_old_total_from_cache()
    {
        // The cache key carries the epoch, so a reset cannot leave a pre-reset value readable.
        var harness = TestHarness.Create();

        await harness.Client.IncrementAsync(Key, 42);
        await harness.Client.GetAsync(Key);

        await harness.Client.ResetAsync(Key);

        Assert.Equal(0, (await harness.Client.GetAsync(Key)).Value);
    }

    [Fact]
    public async Task Counting_resumes_normally_after_a_reset()
    {
        var harness = TestHarness.Create();

        await harness.Client.IncrementAsync(Key, 42);
        await harness.Client.ResetAsync(Key);
        await harness.Client.IncrementAsync(Key, 7);

        Assert.Equal(7, (await harness.Client.GetAsync(Key, ReadConsistency.Fresh)).Value);
    }

    [Fact]
    public async Task Reset_advances_the_epoch_rather_than_deleting_records()
    {
        var store = new InMemoryShardStore();
        var harness = TestHarness.Create(store: store);

        await harness.Client.IncrementAsync(Key, 42);
        await harness.Client.ResetAsync(Key);

        var metadata = await store.GetMetadataAsync(Key.Family);

        Assert.Equal(1, metadata.Epoch);

        // The pre-reset value is still on disk under the old epoch; readers simply ignore it,
        // which is what makes reset O(1) and free of races against in-flight writers.
        Assert.Equal(42, await store.SumAsync(Key, epoch: 0));
        Assert.Equal(0, await store.SumAsync(Key, epoch: 1));
    }

    [Fact]
    public async Task Compaction_removes_shard_records_from_superseded_epochs()
    {
        var store = new InMemoryShardStore();
        var harness = TestHarness.Create(store: store);

        await harness.Client.IncrementAsync(Key, 42);
        await harness.Client.ResetAsync(Key);

        var purged = await store.PurgeStaleEpochsAsync(Key.Family, olderThanEpoch: 1);

        Assert.True(purged > 0);
        Assert.Equal(0, await store.SumAsync(Key, epoch: 0));
    }

    [Fact]
    public async Task Reset_flushes_buffered_deltas_before_advancing_the_epoch()
    {
        // Otherwise a reset would silently discard writes the caller had already been told were
        // accepted, which reads as data loss rather than a reset.
        var harness = TestHarness.Create(o => o.Durability = Durability.WriteBehind);

        await harness.Client.IncrementAsync(Key, 10);
        await harness.Client.ResetAsync(Key);
        await harness.Client.IncrementAsync(Key, 3);
        await harness.Client.FlushAsync();

        Assert.Equal(3, (await harness.Client.GetAsync(Key, ReadConsistency.Fresh)).Value);
    }

    private sealed class CancellingTotalCache : ITotalCache
    {
        public string Name => "Cancelling";

        public ValueTask<long?> TryGetAsync(string counterId, CancellationToken cancellationToken = default)
        {
            cancellationToken.ThrowIfCancellationRequested();
            return ValueTask.FromResult<long?>(null);
        }

        public ValueTask SetAsync(string counterId, long value, TimeSpan ttl, CancellationToken cancellationToken = default) =>
            ValueTask.CompletedTask;

        public ValueTask AdjustAsync(string counterId, long delta, CancellationToken cancellationToken = default) =>
            ValueTask.CompletedTask;

        public ValueTask RemoveAsync(string counterId, CancellationToken cancellationToken = default) =>
            ValueTask.CompletedTask;
    }
}
