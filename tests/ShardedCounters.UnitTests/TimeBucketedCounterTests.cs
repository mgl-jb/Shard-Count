namespace ShardedCounters.UnitTests;

public sealed class TimeBucketedCounterTests
{
    private static readonly CounterKey Key = CounterKey.Create("api", "requests");

    [Fact]
    public async Task Increments_land_in_the_bucket_for_the_current_time()
    {
        var harness = TestHarness.Create(o => o.Grain = TimeGrain.Hour);

        var result = await harness.Client.IncrementAsync(Key, 3);

        Assert.Equal("2026-08-25T14", result.Key.Bucket);
        Assert.Equal("api|requests|2026-08-25T14", result.Key.CounterId);
    }

    [Fact]
    public async Task Crossing_a_bucket_boundary_starts_a_new_bucket()
    {
        var harness = TestHarness.Create(o => o.Grain = TimeGrain.Hour);

        await harness.Client.IncrementAsync(Key, 3);
        harness.Time.Advance(TimeSpan.FromHours(1));
        await harness.Client.IncrementAsync(Key, 4);

        var range = await harness.Client.GetRangeAsync(
            Key,
            TimeGrain.Hour,
            new DateTimeOffset(2026, 8, 25, 14, 0, 0, TimeSpan.Zero),
            new DateTimeOffset(2026, 8, 25, 16, 0, 0, TimeSpan.Zero));

        Assert.Equal(2, range.Buckets.Count);
        Assert.Equal(3, range.Buckets[0].Value);
        Assert.Equal(4, range.Buckets[1].Value);
        Assert.Equal(7, range.Total);
    }

    [Fact]
    public async Task A_late_event_can_be_routed_to_the_bucket_it_belongs_to()
    {
        // Events regularly arrive after their window has closed; forcing them into the current
        // bucket would silently corrupt the earlier one.
        var harness = TestHarness.Create(o => o.Grain = TimeGrain.Hour);

        var backdated = new DateTimeOffset(2026, 8, 25, 11, 15, 0, TimeSpan.Zero);
        var result = await harness.Client.IncrementAsync(Key, 9, new IncrementOptions { BucketAt = backdated });

        Assert.Equal("2026-08-25T11", result.Key.Bucket);
    }

    [Fact]
    public async Task A_range_read_returns_buckets_in_chronological_order()
    {
        var harness = TestHarness.Create(o => o.Grain = TimeGrain.Hour);

        for (var hour = 0; hour < 6; hour++)
        {
            await harness.Client.IncrementAsync(Key, hour + 1);
            harness.Time.Advance(TimeSpan.FromHours(1));
        }

        var range = await harness.Client.GetRangeAsync(
            Key,
            TimeGrain.Hour,
            new DateTimeOffset(2026, 8, 25, 14, 0, 0, TimeSpan.Zero),
            new DateTimeOffset(2026, 8, 25, 20, 0, 0, TimeSpan.Zero));

        Assert.Equal(6, range.Buckets.Count);
        Assert.Equal([1L, 2L, 3L, 4L, 5L, 6L], range.Buckets.Select(b => b.Value).ToList());
        Assert.Equal(21, range.Total);
        Assert.Equal(range.Buckets.OrderBy(b => b.Start).ToList(), range.Buckets);
    }

    [Fact]
    public async Task A_range_read_excludes_buckets_outside_the_window()
    {
        var harness = TestHarness.Create(o => o.Grain = TimeGrain.Hour);

        for (var hour = 0; hour < 6; hour++)
        {
            await harness.Client.IncrementAsync(Key, 10);
            harness.Time.Advance(TimeSpan.FromHours(1));
        }

        var range = await harness.Client.GetRangeAsync(
            Key,
            TimeGrain.Hour,
            new DateTimeOffset(2026, 8, 25, 16, 0, 0, TimeSpan.Zero),
            new DateTimeOffset(2026, 8, 25, 18, 0, 0, TimeSpan.Zero));

        Assert.Equal(2, range.Buckets.Count);
        Assert.Equal(20, range.Total);
    }

    [Fact]
    public async Task Empty_buckets_are_omitted_rather_than_reported_as_zero()
    {
        var harness = TestHarness.Create(o => o.Grain = TimeGrain.Hour);

        await harness.Client.IncrementAsync(Key, 5);
        harness.Time.Advance(TimeSpan.FromHours(3));
        await harness.Client.IncrementAsync(Key, 5);

        var range = await harness.Client.GetRangeAsync(
            Key,
            TimeGrain.Hour,
            new DateTimeOffset(2026, 8, 25, 14, 0, 0, TimeSpan.Zero),
            new DateTimeOffset(2026, 8, 25, 20, 0, 0, TimeSpan.Zero));

        Assert.Equal(2, range.Buckets.Count);
        Assert.Equal(10, range.Total);
    }

    [Fact]
    public async Task A_range_read_needs_a_bucketed_grain_and_a_forward_window()
    {
        var harness = TestHarness.Create(o => o.Grain = TimeGrain.Hour);
        var now = harness.Time.GetUtcNow();

        await Assert.ThrowsAsync<ArgumentException>(
            () => harness.Client.GetRangeAsync(Key, TimeGrain.None, now, now.AddHours(1)));

        await Assert.ThrowsAsync<ArgumentException>(
            () => harness.Client.GetRangeAsync(Key, TimeGrain.Hour, now, now));
    }

    [Fact]
    public async Task Bucketed_counters_share_one_shard_count_and_epoch_across_buckets()
    {
        // Control state is tracked per family, so a reset or a growth applies to the whole series
        // rather than to whichever bucket happened to be current.
        var harness = TestHarness.Create(o => o.Grain = TimeGrain.Hour);

        await harness.Client.IncrementAsync(Key, 5);
        harness.Time.Advance(TimeSpan.FromHours(1));
        await harness.Client.IncrementAsync(Key, 5);

        await harness.Client.ResetAsync(Key);

        var range = await harness.Client.GetRangeAsync(
            Key,
            TimeGrain.Hour,
            new DateTimeOffset(2026, 8, 25, 14, 0, 0, TimeSpan.Zero),
            new DateTimeOffset(2026, 8, 25, 18, 0, 0, TimeSpan.Zero));

        Assert.Equal(0, range.Total);
    }

    [Fact]
    public async Task An_expired_shard_record_stops_counting_towards_the_total()
    {
        var harness = TestHarness.Create(o =>
        {
            o.Grain = TimeGrain.Hour;
            o.ItemTimeToLive = TimeSpan.FromHours(2);
        });

        await harness.Client.IncrementAsync(Key, 5);
        var bucketed = CounterKey.ForBucket("api", "requests", TimeGrain.Hour, "2026-08-25T14");

        Assert.Equal(5, (await harness.Client.GetAsync(bucketed, ReadConsistency.Fresh)).Value);

        harness.Time.Advance(TimeSpan.FromHours(3));

        Assert.Equal(0, (await harness.Client.GetAsync(bucketed, ReadConsistency.Fresh)).Value);
    }

    [Fact]
    public async Task An_explicitly_bucketed_key_is_left_alone()
    {
        var harness = TestHarness.Create(o => o.Grain = TimeGrain.Hour);
        var explicitKey = CounterKey.ForBucket("api", "requests", TimeGrain.Day, "2026-01-01");

        var result = await harness.Client.IncrementAsync(explicitKey, 1);

        Assert.Equal("2026-01-01", result.Key.Bucket);
    }
}
