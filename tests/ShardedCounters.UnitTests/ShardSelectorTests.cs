using ShardedCounters.Internal;

namespace ShardedCounters.UnitTests;

public sealed class ShardSelectorTests
{
    private static readonly CounterKey Key = CounterKey.Create("orders", "placed");

    [Fact]
    public void InstanceAffinity_always_picks_the_same_shard_for_one_process()
    {
        // This is the property that drives write conflicts to zero: a process that only ever
        // touches one shard never contends with another process for the same record.
        var selector = new InstanceAffinityShardSelector("worker-a");

        var picks = Enumerable.Range(0, 500).Select(_ => selector.Select(Key, 16, null)).Distinct().ToList();

        Assert.Single(picks);
    }

    [Fact]
    public void InstanceAffinity_spreads_different_processes_across_shards()
    {
        var shards = Enumerable.Range(0, 64)
            .Select(i => new InstanceAffinityShardSelector($"worker-{i}").Select(Key, 16, null))
            .Distinct()
            .Count();

        // 64 instances over 16 shards should reach most shards; anything very low means the hash
        // is clustering and the whole strategy stops spreading load.
        Assert.True(shards >= 12, $"Only {shards} of 16 shards were reached.");
    }

    [Fact]
    public void InstanceAffinity_varies_the_shard_per_counter()
    {
        // Without mixing the counter id in, one process would sit on the same ordinal for every
        // counter it touches, concentrating a whole fleet's traffic onto a few shard ordinals.
        var selector = new InstanceAffinityShardSelector("worker-a");

        var distinct = Enumerable.Range(0, 40)
            .Select(i => selector.Select(CounterKey.Create("orders", $"metric-{i}"), 16, null))
            .Distinct()
            .Count();

        Assert.True(distinct > 1, "Instance affinity collapsed every counter onto one shard.");
    }

    [Fact]
    public void KeyHash_is_stable_for_the_same_affinity_key()
    {
        var selector = new KeyHashShardSelector();

        var first = selector.Select(Key, 32, "customer-42");

        Assert.All(
            Enumerable.Range(0, 100),
            _ => Assert.Equal(first, selector.Select(Key, 32, "customer-42")));
    }

    [Fact]
    public void KeyHash_falls_back_to_random_without_an_affinity_key()
    {
        var selector = new KeyHashShardSelector();

        var picks = Enumerable.Range(0, 500).Select(_ => selector.Select(Key, 16, null)).Distinct().Count();

        Assert.True(picks > 1);
    }

    [Fact]
    public void Random_selection_covers_the_whole_shard_range()
    {
        var selector = new RandomShardSelector();

        var picks = Enumerable.Range(0, 2000).Select(_ => selector.Select(Key, 8, null)).ToHashSet();

        Assert.Equal(8, picks.Count);
    }

    [Theory]
    [InlineData(ShardSelectionStrategy.InstanceAffinity)]
    [InlineData(ShardSelectionStrategy.Random)]
    [InlineData(ShardSelectionStrategy.KeyHash)]
    public void Every_selector_stays_inside_the_shard_range(ShardSelectionStrategy strategy)
    {
        IShardSelector selector = strategy switch
        {
            ShardSelectionStrategy.InstanceAffinity => new InstanceAffinityShardSelector("worker-a"),
            ShardSelectionStrategy.Random => new RandomShardSelector(),
            _ => new KeyHashShardSelector(),
        };

        foreach (var shardCount in new[] { 1, 2, 7, 16, 256 })
        {
            for (var i = 0; i < 200; i++)
            {
                var shard = selector.Select(Key, shardCount, $"key-{i}");

                Assert.InRange(shard, 0, shardCount - 1);
            }
        }
    }

    [Fact]
    public void StableHash_does_not_depend_on_process_randomisation()
    {
        // Pinned expectations. string.GetHashCode is randomised per process, so if shard routing
        // ever regressed onto it this test would start failing between runs.
        Assert.Equal(StableHash.Compute("worker-a"), StableHash.Compute("worker-a"));
        Assert.NotEqual(StableHash.Compute("worker-a"), StableHash.Compute("worker-b"));
        Assert.Equal(0x089BE207B544F1E4UL, StableHash.Compute("a"));
    }

    [Fact]
    public void StableHash_distributes_evenly_enough_for_sharding()
    {
        const int Buckets = 16;
        const int Samples = 16_000;

        var histogram = new int[Buckets];

        for (var i = 0; i < Samples; i++)
        {
            histogram[StableHash.ToBucket($"instance-{i}", Buckets)]++;
        }

        var expected = Samples / Buckets;

        // A hash that clusters would silently defeat sharding, so assert every bucket lands
        // within 25% of a uniform share rather than merely being non-empty.
        Assert.All(histogram, count => Assert.InRange(count, expected * 0.75, expected * 1.25));
    }
}
