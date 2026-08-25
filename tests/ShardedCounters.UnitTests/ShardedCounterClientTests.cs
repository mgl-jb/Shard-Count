using ShardedCounters.Stores;

namespace ShardedCounters.UnitTests;

public sealed class ShardedCounterClientTests
{
    private static readonly CounterKey Key = CounterKey.Create("orders", "placed");

    [Fact]
    public async Task Increment_then_read_returns_the_delta()
    {
        var harness = TestHarness.Create();

        await harness.Client.IncrementAsync(Key, 5);

        var total = await harness.Client.GetAsync(Key, ReadConsistency.Fresh);

        Assert.Equal(5, total.Value);
        Assert.Equal(TotalSource.Store, total.Source);
    }

    [Fact]
    public async Task Increments_accumulate_across_calls()
    {
        var harness = TestHarness.Create();

        for (var i = 0; i < 100; i++)
        {
            await harness.Client.IncrementAsync(Key);
        }

        Assert.Equal(100, (await harness.Client.GetAsync(Key, ReadConsistency.Fresh)).Value);
    }

    [Fact]
    public async Task Negative_deltas_decrement()
    {
        var harness = TestHarness.Create();

        await harness.Client.IncrementAsync(Key, 10);
        await harness.Client.IncrementAsync(Key, -4);

        Assert.Equal(6, (await harness.Client.GetAsync(Key, ReadConsistency.Fresh)).Value);
    }

    [Fact]
    public async Task A_total_can_go_negative_unless_floored()
    {
        var harness = TestHarness.Create();
        await harness.Client.IncrementAsync(Key, -7);
        Assert.Equal(-7, (await harness.Client.GetAsync(Key, ReadConsistency.Fresh)).Value);

        var floored = TestHarness.Create(o => o.FloorAtZero = true);
        await floored.Client.IncrementAsync(Key, -7);
        Assert.Equal(0, (await floored.Client.GetAsync(Key, ReadConsistency.Fresh)).Value);
    }

    [Fact]
    public async Task A_zero_delta_is_a_no_op()
    {
        var harness = TestHarness.Create();

        var result = await harness.Client.IncrementAsync(Key, 0);

        Assert.False(result.Deduplicated);
        Assert.Equal(0, result.Delta);
        Assert.Empty(await harness.Client.GetShardsAsync(Key));
    }

    [Fact]
    public async Task Reading_an_unknown_counter_returns_zero_rather_than_failing()
    {
        var harness = TestHarness.Create();

        var total = await harness.Client.GetAsync(CounterKey.Create("orders", "never-written"), ReadConsistency.Fresh);

        Assert.Equal(0, total.Value);
    }

    // The headline correctness property of the whole library: with many threads racing on one
    // counter, the sum across shards must be exact. A lost update shows up here immediately.
    [Fact]
    public async Task Concurrent_writers_lose_no_updates()
    {
        const int Writers = 64;
        const int PerWriter = 10_000;

        var harness = TestHarness.Create(o =>
        {
            o.InitialShardCount = 32;
            o.SelectionStrategy = ShardSelectionStrategy.Random;
        }, selector: new RandomShardSelector());

        await Task.WhenAll(Enumerable.Range(0, Writers).Select(_ => Task.Run(async () =>
        {
            for (var i = 0; i < PerWriter; i++)
            {
                await harness.Client.IncrementAsync(Key);
            }
        })));

        var total = await harness.Client.GetAsync(Key, ReadConsistency.Fresh);

        Assert.Equal(Writers * PerWriter, total.Value);
    }

    [Fact]
    public async Task Shard_values_sum_to_the_total()
    {
        var harness = TestHarness.Create(o => o.InitialShardCount = 8, selector: new RandomShardSelector());

        await Task.WhenAll(Enumerable.Range(0, 1000).Select(_ => harness.Client.IncrementAsync(Key, 3)));

        var shards = await harness.Client.GetShardsAsync(Key);
        var total = await harness.Client.GetAsync(Key, ReadConsistency.Fresh);

        Assert.Equal(total.Value, shards.Sum(s => s.Value));
        Assert.Equal(3000, total.Value);
    }

    [Fact]
    public async Task Instance_affinity_confines_a_process_to_one_shard()
    {
        var harness = TestHarness.Create(o => o.InitialShardCount = 16);

        for (var i = 0; i < 50; i++)
        {
            await harness.Client.IncrementAsync(Key);
        }

        var shards = await harness.Client.GetShardsAsync(Key);

        Assert.Single(shards);
        Assert.Equal(50, shards[0].Value);
    }

    [Fact]
    public async Task Batch_increments_coalesce_into_one_write_per_shard()
    {
        var harness = TestHarness.Create(o => o.InitialShardCount = 4);

        var batch = Enumerable.Range(0, 500)
            .Select(_ => new CounterIncrement(Key, 2))
            .ToList();

        var results = await harness.Client.IncrementBatchAsync(batch);

        Assert.Equal(500, results.Count);
        Assert.Equal(1000, (await harness.Client.GetAsync(Key, ReadConsistency.Fresh)).Value);

        // Instance affinity plus coalescing means the whole batch lands on a single shard record.
        Assert.Single(await harness.Client.GetShardsAsync(Key));
    }

    [Fact]
    public async Task Batch_increments_span_several_counters()
    {
        var harness = TestHarness.Create();

        var alpha = CounterKey.Create("orders", "alpha");
        var beta = CounterKey.Create("orders", "beta");

        await harness.Client.IncrementBatchAsync(
        [
            new CounterIncrement(alpha, 4),
            new CounterIncrement(beta, 7),
            new CounterIncrement(alpha, 1),
        ]);

        Assert.Equal(5, (await harness.Client.GetAsync(alpha, ReadConsistency.Fresh)).Value);
        Assert.Equal(7, (await harness.Client.GetAsync(beta, ReadConsistency.Fresh)).Value);
    }

    [Fact]
    public async Task An_empty_batch_does_nothing()
    {
        var harness = TestHarness.Create();

        Assert.Empty(await harness.Client.IncrementBatchAsync([]));
    }

    [Fact]
    public async Task Batch_reads_return_one_total_per_key()
    {
        var harness = TestHarness.Create();

        var alpha = CounterKey.Create("orders", "alpha");
        var beta = CounterKey.Create("orders", "beta");

        await harness.Client.IncrementAsync(alpha, 3);
        await harness.Client.IncrementAsync(beta, 9);

        var totals = await harness.Client.GetBatchAsync([alpha, beta], ReadConsistency.Fresh);

        Assert.Equal([3L, 9L], totals.Select(t => t.Value).ToList());
    }

    [Fact]
    public async Task Overflow_is_reported_rather_than_wrapping()
    {
        var harness = TestHarness.Create(o => o.InitialShardCount = 1);

        await harness.Client.IncrementAsync(Key, long.MaxValue - 1);

        await Assert.ThrowsAsync<CounterOverflowException>(() => harness.Client.IncrementAsync(Key, 100));
    }
}
