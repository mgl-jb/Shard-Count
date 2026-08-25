namespace ShardedCounters.UnitTests;

public sealed class CounterKeyTests
{
    [Fact]
    public void Create_builds_the_canonical_id()
    {
        var key = CounterKey.Create("orders", "placed");

        Assert.Equal("orders|placed", key.CounterId);
        Assert.Null(key.Bucket);
        Assert.Equal(TimeGrain.None, key.Grain);
    }

    [Fact]
    public void ForBucket_appends_the_bucket_label()
    {
        var key = CounterKey.ForBucket("orders", "placed", TimeGrain.Hour, "2026-08-25T14");

        Assert.Equal("orders|placed|2026-08-25T14", key.CounterId);
        Assert.Equal(TimeGrain.Hour, key.Grain);
    }

    [Fact]
    public void Family_strips_the_bucket_so_metadata_is_shared_across_buckets()
    {
        var key = CounterKey.ForBucket("orders", "placed", TimeGrain.Hour, "2026-08-25T14");

        Assert.Equal("orders|placed", key.Family.CounterId);
        Assert.Equal(key.Family, key.Family.Family);
    }

    // Both Cosmos ids and Table keys reject these characters outright, so they must be caught
    // before a value reaches storage rather than surfacing as an opaque 400 from the service.
    [Theory]
    [InlineData("or/ders")]
    [InlineData("or\\ders")]
    [InlineData("or#ders")]
    [InlineData("or?ders")]
    [InlineData("or|ders")]
    public void Create_rejects_characters_that_storage_reserves(string bad)
    {
        Assert.Throws<ArgumentException>(() => CounterKey.Create(bad, "placed"));
        Assert.Throws<ArgumentException>(() => CounterKey.Create("orders", bad));
    }

    [Theory]
    [InlineData('\u0000')]
    [InlineData('\u0001')]
    [InlineData('\u001F')]
    [InlineData('\u007F')]
    [InlineData('\n')]
    [InlineData('\t')]
    public void Create_rejects_control_characters(char bad)
    {
        Assert.Throws<ArgumentException>(() => CounterKey.Create("orders", $"pla{bad}ced"));
    }

    [Theory]
    [InlineData("")]
    [InlineData("   ")]
    public void Create_rejects_blank_segments(string bad)
    {
        Assert.Throws<ArgumentException>(() => CounterKey.Create(bad, "placed"));
    }

    [Fact]
    public void Create_rejects_oversized_segments()
    {
        var tooLong = new string('a', CounterKey.MaxSegmentLength + 1);

        Assert.Throws<ArgumentException>(() => CounterKey.Create(tooLong, "placed"));
    }

    [Fact]
    public void Keys_compare_by_value()
    {
        Assert.Equal(CounterKey.Create("orders", "placed"), CounterKey.Create("orders", "placed"));
        Assert.NotEqual(CounterKey.Create("orders", "placed"), CounterKey.Create("orders", "shipped"));
    }
}
