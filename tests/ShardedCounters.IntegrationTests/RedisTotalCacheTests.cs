using Microsoft.Extensions.Options;
using ShardedCounters.Redis;

namespace ShardedCounters.IntegrationTests;

public sealed class RedisTotalCacheTests
{
    private static RedisTotalCache CreateCache() =>
        new(
            Emulators.OpenRedis(),
            Options.Create(new RedisTotalCacheOptions
            {
                Configuration = Emulators.RedisConfiguration,
                KeyPrefix = $"it:{Guid.NewGuid():N}:",
            }));

    [SkippableFact]
    public async Task A_stored_total_reads_back()
    {
        Skip.IfNot(Emulators.RedisAvailable, Emulators.RedisSkip);

        var cache = CreateCache();

        await cache.SetAsync("orders|placed|e0", 42, TimeSpan.FromMinutes(1));

        Assert.Equal(42, await cache.TryGetAsync("orders|placed|e0"));
    }

    [SkippableFact]
    public async Task A_missing_key_reads_as_null()
    {
        Skip.IfNot(Emulators.RedisAvailable, Emulators.RedisSkip);

        Assert.Null(await CreateCache().TryGetAsync("never|written|e0"));
    }

    [SkippableFact]
    public async Task Adjusting_a_warm_entry_moves_the_total()
    {
        Skip.IfNot(Emulators.RedisAvailable, Emulators.RedisSkip);

        var cache = CreateCache();

        await cache.SetAsync("k", 10, TimeSpan.FromMinutes(1));
        await cache.AdjustAsync("k", 5);
        await cache.AdjustAsync("k", -2);

        Assert.Equal(13, await cache.TryGetAsync("k"));
    }

    // The whole reason the adjust is a Lua script. A bare INCRBY would create the key at the delta
    // value, publishing a total that omits every write that came before it.
    [SkippableFact]
    public async Task Adjusting_a_cold_entry_does_not_create_one()
    {
        Skip.IfNot(Emulators.RedisAvailable, Emulators.RedisSkip);

        var cache = CreateCache();

        await cache.AdjustAsync("cold", 500);

        Assert.Null(await cache.TryGetAsync("cold"));
    }

    // Refreshing the TTL on every write would let a continuously written counter never re-read the
    // store, quietly turning a five-second staleness bound into an unbounded one.
    [SkippableFact]
    public async Task Adjusting_does_not_extend_the_staleness_window()
    {
        Skip.IfNot(Emulators.RedisAvailable, Emulators.RedisSkip);

        var cache = CreateCache();
        var connection = Emulators.OpenRedis();

        await cache.SetAsync("ttl", 1, TimeSpan.FromSeconds(30));
        await Task.Delay(TimeSpan.FromSeconds(2));

        var beforeAdjust = await connection.GetDatabase().KeyTimeToLiveAsync(PrefixedKey(cache, "ttl"));
        await cache.AdjustAsync("ttl", 1);
        var afterAdjust = await connection.GetDatabase().KeyTimeToLiveAsync(PrefixedKey(cache, "ttl"));

        Assert.NotNull(beforeAdjust);
        Assert.NotNull(afterAdjust);
        Assert.True(
            afterAdjust!.Value <= beforeAdjust!.Value,
            $"Adjust extended the TTL from {beforeAdjust} to {afterAdjust}.");
    }

    [SkippableFact]
    public async Task Removing_evicts_the_entry()
    {
        Skip.IfNot(Emulators.RedisAvailable, Emulators.RedisSkip);

        var cache = CreateCache();

        await cache.SetAsync("gone", 7, TimeSpan.FromMinutes(1));
        await cache.RemoveAsync("gone");

        Assert.Null(await cache.TryGetAsync("gone"));
    }

    [SkippableFact]
    public async Task An_entry_expires_after_its_ttl()
    {
        Skip.IfNot(Emulators.RedisAvailable, Emulators.RedisSkip);

        var cache = CreateCache();

        await cache.SetAsync("brief", 1, TimeSpan.FromSeconds(1));
        Assert.Equal(1, await cache.TryGetAsync("brief"));

        await Task.Delay(TimeSpan.FromMilliseconds(1500));

        Assert.Null(await cache.TryGetAsync("brief"));
    }

    [SkippableFact]
    public async Task Concurrent_adjustments_are_atomic()
    {
        Skip.IfNot(Emulators.RedisAvailable, Emulators.RedisSkip);

        var cache = CreateCache();
        await cache.SetAsync("hot", 0, TimeSpan.FromMinutes(1));

        await Task.WhenAll(Enumerable.Range(0, 200).Select(async _ => await cache.AdjustAsync("hot", 1)));

        Assert.Equal(200, await cache.TryGetAsync("hot"));
    }

    private static string PrefixedKey(RedisTotalCache cache, string counterId)
    {
        // The prefix is per-instance and private, so recover it through a known round trip rather
        // than reaching into the cache's internals.
        var field = typeof(RedisTotalCache)
            .GetField("_options", System.Reflection.BindingFlags.NonPublic | System.Reflection.BindingFlags.Instance)!;

        var options = (RedisTotalCacheOptions)field.GetValue(cache)!;
        return options.KeyPrefix + counterId;
    }
}
