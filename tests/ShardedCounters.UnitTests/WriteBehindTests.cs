using ShardedCounters.Stores;

namespace ShardedCounters.UnitTests;

public sealed class WriteBehindTests
{
    private static readonly CounterKey Key = CounterKey.Create("orders", "placed");

    [Fact]
    public async Task Buffered_deltas_are_not_in_the_store_until_a_flush()
    {
        var harness = TestHarness.Create(o => o.Durability = Durability.WriteBehind);

        var result = await harness.Client.IncrementAsync(Key, 5);

        Assert.True(result.Buffered);
        Assert.Equal(0, (await harness.Client.GetAsync(Key, ReadConsistency.Fresh)).Value);

        await harness.Client.FlushAsync();

        Assert.Equal(5, (await harness.Client.GetAsync(Key, ReadConsistency.Fresh)).Value);
    }

    // The reason write-behind exists: a thousand increments should cost one write, not a thousand.
    [Fact]
    public async Task Many_increments_collapse_into_a_single_store_write()
    {
        var counting = new CountingShardStore(new InMemoryShardStore());
        var harness = TestHarness.Create(o => o.Durability = Durability.WriteBehind, store: counting);

        for (var i = 0; i < 1000; i++)
        {
            await harness.Client.IncrementAsync(Key);
        }

        await harness.Client.FlushAsync();

        Assert.Equal(0, counting.Increments);
        Assert.Equal(1, counting.Batches);
        Assert.Equal(1, counting.BatchedDeltas);
        Assert.Equal(1000, (await harness.Client.GetAsync(Key, ReadConsistency.Fresh)).Value);
    }

    [Fact]
    public async Task Concurrent_buffered_writers_lose_no_updates()
    {
        var harness = TestHarness.Create(o =>
        {
            o.Durability = Durability.WriteBehind;
            o.InitialShardCount = 8;
        }, selector: new RandomShardSelector());

        await Task.WhenAll(Enumerable.Range(0, 32).Select(_ => Task.Run(async () =>
        {
            for (var i = 0; i < 2000; i++)
            {
                await harness.Client.IncrementAsync(Key);
            }
        })));

        await harness.Client.FlushAsync();

        Assert.Equal(64_000, (await harness.Client.GetAsync(Key, ReadConsistency.Fresh)).Value);
    }

    [Fact]
    public async Task A_flush_racing_new_writes_loses_nothing()
    {
        // Drain removes a slot before reading it, so a write landing mid-drain must either join the
        // batch or open a fresh slot. Neither may drop the delta.
        var harness = TestHarness.Create(o =>
        {
            o.Durability = Durability.WriteBehind;
            o.InitialShardCount = 4;
        }, selector: new RandomShardSelector());

        using var stop = new CancellationTokenSource();

        var writers = Enumerable.Range(0, 8).Select(_ => Task.Run(async () =>
        {
            for (var i = 0; i < 5000; i++)
            {
                await harness.Client.IncrementAsync(Key);
            }
        })).ToArray();

        var flusher = Task.Run(async () =>
        {
            while (!stop.Token.IsCancellationRequested)
            {
                await harness.Client.FlushAsync();
                await Task.Yield();
            }
        });

        await Task.WhenAll(writers);
        await stop.CancelAsync();
        await flusher;
        await harness.Client.FlushAsync();

        Assert.Equal(40_000, (await harness.Client.GetAsync(Key, ReadConsistency.Fresh)).Value);
    }

    [Fact]
    public async Task A_failed_flush_returns_the_deltas_so_the_next_flush_retries_them()
    {
        var store = new FailingShardStore();
        var harness = TestHarness.Create(o => o.Durability = Durability.WriteBehind, store: store);

        await harness.Client.IncrementAsync(Key, 7);

        await Assert.ThrowsAsync<InvalidOperationException>(() => harness.Client.FlushAsync());

        store.Fail = false;
        await harness.Client.FlushAsync();

        Assert.Equal(7, (await harness.Client.GetAsync(Key, ReadConsistency.Fresh)).Value);
    }

    [Fact]
    public async Task Disposal_drains_the_buffer()
    {
        // This is what makes a rolling restart safe under write-behind.
        var store = new InMemoryShardStore();
        var harness = TestHarness.Create(o => o.Durability = Durability.WriteBehind, store: store);

        await harness.Client.IncrementAsync(Key, 12);
        await harness.Client.DisposeAsync();

        Assert.Equal(12, await store.SumAsync(Key, epoch: 0));
    }

    [Fact]
    public async Task The_buffer_degrades_to_write_through_at_capacity()
    {
        // Bounded memory matters more than perfect coalescing: past capacity the buffer must stop
        // accepting new keys rather than grow until the process runs out of memory.
        var harness = TestHarness.Create(o =>
        {
            o.Durability = Durability.WriteBehind;
            o.MaxBufferedCounters = 4;
        });

        var buffered = 0;

        for (var i = 0; i < 40; i++)
        {
            var result = await harness.Client.IncrementAsync(CounterKey.Create("orders", $"counter-{i}"));

            if (result.Buffered)
            {
                buffered++;
            }
        }

        Assert.Equal(4, buffered);

        // The 36 that were not buffered went straight to the store and are already readable.
        Assert.Equal(1, (await harness.Client.GetAsync(CounterKey.Create("orders", "counter-39"), ReadConsistency.Fresh)).Value);
    }

    [Fact]
    public async Task ForceImmediate_bypasses_the_buffer_for_one_call()
    {
        var harness = TestHarness.Create(o => o.Durability = Durability.WriteBehind);

        var result = await harness.Client.IncrementAsync(Key, 3, new IncrementOptions { ForceImmediate = true });

        Assert.False(result.Buffered);
        Assert.Equal(3, (await harness.Client.GetAsync(Key, ReadConsistency.Fresh)).Value);
    }

    [Fact]
    public async Task Flushing_is_a_no_op_under_immediate_durability()
    {
        var harness = TestHarness.Create();

        await harness.Client.IncrementAsync(Key, 4);
        await harness.Client.FlushAsync();

        Assert.Equal(4, (await harness.Client.GetAsync(Key, ReadConsistency.Fresh)).Value);
    }
}
