namespace ShardedCounters.UnitTests;

public sealed class TimeBucketResolverTests
{
    private static readonly DateTimeOffset Instant = new(2026, 8, 25, 14, 37, 42, TimeSpan.Zero);

    [Theory]
    [InlineData(TimeGrain.Minute, "2026-08-25T14:37")]
    [InlineData(TimeGrain.Hour, "2026-08-25T14")]
    [InlineData(TimeGrain.Day, "2026-08-25")]
    [InlineData(TimeGrain.Month, "2026-08")]
    public void Format_produces_the_expected_label(TimeGrain grain, string expected)
    {
        Assert.Equal(expected, TimeBucketResolver.Format(grain, Instant));
    }

    [Fact]
    public void Format_normalises_to_utc_before_bucketing()
    {
        // 23:30 at +05:00 is 18:30 UTC the same day. Bucketing on local time would pick hour 23,
        // which would scatter one logical hour across two buckets depending on the writer's zone.
        var offset = new DateTimeOffset(2026, 8, 25, 23, 30, 0, TimeSpan.FromHours(5));

        Assert.Equal("2026-08-25T18", TimeBucketResolver.Format(TimeGrain.Hour, offset));
    }

    [Theory]
    [InlineData(TimeGrain.Minute)]
    [InlineData(TimeGrain.Hour)]
    [InlineData(TimeGrain.Day)]
    [InlineData(TimeGrain.Month)]
    public void Format_and_TryParse_round_trip(TimeGrain grain)
    {
        var label = TimeBucketResolver.Format(grain, Instant);

        Assert.True(TimeBucketResolver.TryParse(grain, label, out var start));
        Assert.Equal(TimeBucketResolver.Truncate(grain, Instant), start);
    }

    [Fact]
    public void Labels_of_one_grain_sort_chronologically_as_strings()
    {
        // Storage layers turn a bucket range into a string range scan, which is only correct if
        // lexicographic order matches chronological order across day, month and year rollovers.
        var labels = Enumerable.Range(0, 400)
            .Select(i => TimeBucketResolver.Format(TimeGrain.Hour, Instant.AddHours(i)))
            .ToList();

        Assert.Equal(labels.OrderBy(l => l, StringComparer.Ordinal).ToList(), labels);
    }

    [Fact]
    public void Truncate_moves_to_the_start_of_the_bucket()
    {
        Assert.Equal(
            new DateTimeOffset(2026, 8, 25, 14, 0, 0, TimeSpan.Zero),
            TimeBucketResolver.Truncate(TimeGrain.Hour, Instant));

        Assert.Equal(
            new DateTimeOffset(2026, 8, 1, 0, 0, 0, TimeSpan.Zero),
            TimeBucketResolver.Truncate(TimeGrain.Month, Instant));
    }

    [Fact]
    public void Next_crosses_month_and_year_boundaries()
    {
        var december = new DateTimeOffset(2026, 12, 1, 0, 0, 0, TimeSpan.Zero);

        Assert.Equal(
            new DateTimeOffset(2027, 1, 1, 0, 0, 0, TimeSpan.Zero),
            TimeBucketResolver.Next(TimeGrain.Month, december));

        var newYearsEve = new DateTimeOffset(2026, 12, 31, 23, 0, 0, TimeSpan.Zero);

        Assert.Equal(
            new DateTimeOffset(2027, 1, 1, 0, 0, 0, TimeSpan.Zero),
            TimeBucketResolver.Next(TimeGrain.Hour, newYearsEve));
    }

    [Fact]
    public void Next_handles_a_leap_day()
    {
        var leapDay = new DateTimeOffset(2028, 2, 28, 0, 0, 0, TimeSpan.Zero);

        Assert.Equal(
            new DateTimeOffset(2028, 2, 29, 0, 0, 0, TimeSpan.Zero),
            TimeBucketResolver.Next(TimeGrain.Day, leapDay));
    }

    [Fact]
    public void Enumerate_covers_a_half_open_interval()
    {
        var from = new DateTimeOffset(2026, 8, 25, 14, 0, 0, TimeSpan.Zero);
        var to = new DateTimeOffset(2026, 8, 25, 17, 0, 0, TimeSpan.Zero);

        var buckets = TimeBucketResolver.Enumerate(TimeGrain.Hour, from, to).ToList();

        Assert.Equal(["2026-08-25T14", "2026-08-25T15", "2026-08-25T16"], buckets);
    }

    [Fact]
    public void Enumerate_includes_the_partial_bucket_the_range_starts_inside()
    {
        var from = new DateTimeOffset(2026, 8, 25, 14, 37, 0, TimeSpan.Zero);
        var to = new DateTimeOffset(2026, 8, 25, 15, 5, 0, TimeSpan.Zero);

        Assert.Equal(
            ["2026-08-25T14", "2026-08-25T15"],
            TimeBucketResolver.Enumerate(TimeGrain.Hour, from, to).ToList());
    }

    [Fact]
    public void Enumerate_returns_nothing_for_an_empty_or_inverted_range()
    {
        Assert.Empty(TimeBucketResolver.Enumerate(TimeGrain.Hour, Instant, Instant));
        Assert.Empty(TimeBucketResolver.Enumerate(TimeGrain.Hour, Instant, Instant.AddHours(-3)));
        Assert.Empty(TimeBucketResolver.Enumerate(TimeGrain.None, Instant, Instant.AddHours(3)));
    }

    [Fact]
    public void TryParse_rejects_a_label_of_the_wrong_grain()
    {
        Assert.False(TimeBucketResolver.TryParse(TimeGrain.Hour, "2026-08-25", out _));
        Assert.False(TimeBucketResolver.TryParse(TimeGrain.Hour, "not-a-bucket", out _));
        Assert.False(TimeBucketResolver.TryParse(TimeGrain.None, "2026-08-25T14", out _));
    }
}
