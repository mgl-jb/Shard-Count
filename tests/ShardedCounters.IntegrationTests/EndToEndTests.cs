using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Hosting;
using ShardedCounters.Redis;
using ShardedCounters.Tables;

namespace ShardedCounters.IntegrationTests;

/// <summary>
/// Drives the full stack the way an application would: dependency injection, the Table Storage
/// store, the Redis cache, and the client on top. Unit tests prove the engine; these prove the
/// wiring, which is where configuration mistakes actually live.
/// </summary>
[Collection("Azurite")]
public sealed class EndToEndTests
{
    private static CounterKey NewKey([System.Runtime.CompilerServices.CallerMemberName] string name = "") =>
        CounterKey.Create($"e2e{Guid.NewGuid():N}", name.ToLowerInvariant());

    private static async Task<(IHost Host, IShardedCounterClient Client)> StartAsync(
        Action<ShardedCounterOptions>? configure = null,
        bool withRedis = true)
    {
        var builder = Host.CreateApplicationBuilder();
        builder.Logging.ClearProviders();

        var counters = builder.Services.AddShardedCounters(options =>
        {
            options.InitialShardCount = 8;
            options.CacheTtl = TimeSpan.FromSeconds(30);
            options.ContentionBackoff = TimeSpan.FromMilliseconds(5);
            options.MaxContentionRetries = 12;
            configure?.Invoke(options);
        });

        counters.UseAzureTables(o =>
        {
            o.ConnectionString = Emulators.AzuriteConnectionString;
            o.TableName = "shardedcounterse2e";
            o.IdempotencyTableName = "shardedcounterse2ededupe";
        });

        if (withRedis && Emulators.RedisAvailable)
        {
            counters.UseRedisTotalCache(o =>
            {
                o.Configuration = Emulators.RedisConfiguration;
                o.KeyPrefix = $"e2e:{Guid.NewGuid():N}:";
            });
        }

        var host = builder.Build();
        await host.StartAsync();

        return (host, host.Services.GetRequiredService<IShardedCounterClient>());
    }

    [SkippableFact]
    public async Task The_wired_stack_counts_and_reads_back()
    {
        Skip.IfNot(Emulators.AzuriteAvailable, Emulators.AzuriteSkip);

        var (host, client) = await StartAsync();
        using var _ = host;

        var key = NewKey();

        for (var i = 0; i < 25; i++)
        {
            await client.IncrementAsync(key);
        }

        Assert.Equal(25, (await client.GetAsync(key, ReadConsistency.Fresh)).Value);

        await host.StopAsync();
    }

    [SkippableFact]
    public async Task A_cached_read_is_served_from_redis_after_the_first()
    {
        Skip.IfNot(Emulators.AzuriteAvailable, Emulators.AzuriteSkip);
        Skip.IfNot(Emulators.RedisAvailable, Emulators.RedisSkip);

        var (host, client) = await StartAsync();
        using var _ = host;

        var key = NewKey();
        await client.IncrementAsync(key, 11);

        Assert.Equal(TotalSource.Store, (await client.GetAsync(key)).Source);

        var cached = await client.GetAsync(key);
        Assert.Equal(TotalSource.Cache, cached.Source);
        Assert.Equal(11, cached.Value);

        await host.StopAsync();
    }

    [SkippableFact]
    public async Task A_replayed_idempotency_key_is_not_double_counted()
    {
        Skip.IfNot(Emulators.AzuriteAvailable, Emulators.AzuriteSkip);

        var (host, client) = await StartAsync();
        using var _ = host;

        var key = NewKey();
        var options = new IncrementOptions { IdempotencyKey = $"order-{Guid.NewGuid():N}" };

        var first = await client.IncrementAsync(key, 100, options);
        var second = await client.IncrementAsync(key, 100, options);

        Assert.True(first.Applied);
        Assert.True(second.Deduplicated);
        Assert.Equal(100, (await client.GetAsync(key, ReadConsistency.Fresh)).Value);

        await host.StopAsync();
    }

    [SkippableFact]
    public async Task Concurrent_writers_through_the_full_stack_lose_no_updates()
    {
        Skip.IfNot(Emulators.AzuriteAvailable, Emulators.AzuriteSkip);

        var (host, client) = await StartAsync(o => o.SelectionStrategy = ShardSelectionStrategy.Random);
        using var _ = host;

        var key = NewKey();

        await Task.WhenAll(Enumerable.Range(0, 12).Select(_ => Task.Run(async () =>
        {
            for (var i = 0; i < 20; i++)
            {
                await client.IncrementAsync(key);
            }
        })));

        Assert.Equal(240, (await client.GetAsync(key, ReadConsistency.Fresh)).Value);

        await host.StopAsync();
    }

    [SkippableFact]
    public async Task Write_behind_persists_everything_it_accepted_on_graceful_shutdown()
    {
        Skip.IfNot(Emulators.AzuriteAvailable, Emulators.AzuriteSkip);

        // The property that makes write-behind safe across a rolling restart.
        var key = NewKey();

        var (host, client) = await StartAsync(o =>
        {
            o.Durability = Durability.WriteBehind;
            o.FlushInterval = TimeSpan.FromHours(1);
        });

        for (var i = 0; i < 500; i++)
        {
            await client.IncrementAsync(key);
        }

        await host.StopAsync();
        host.Dispose();

        var (verifyHost, verifyClient) = await StartAsync();
        using var __ = verifyHost;

        Assert.Equal(500, (await verifyClient.GetAsync(key, ReadConsistency.Fresh)).Value);

        await verifyHost.StopAsync();
    }

    [SkippableFact]
    public async Task Reset_zeroes_the_counter_and_counting_resumes()
    {
        Skip.IfNot(Emulators.AzuriteAvailable, Emulators.AzuriteSkip);

        var (host, client) = await StartAsync();
        using var _ = host;

        var key = NewKey();

        await client.IncrementAsync(key, 50);
        Assert.Equal(50, (await client.GetAsync(key, ReadConsistency.Fresh)).Value);

        await client.ResetAsync(key);
        Assert.Equal(0, (await client.GetAsync(key)).Value);

        await client.IncrementAsync(key, 7);
        Assert.Equal(7, (await client.GetAsync(key, ReadConsistency.Fresh)).Value);

        await host.StopAsync();
    }

    [SkippableFact]
    public async Task Bucketed_counters_report_a_range()
    {
        Skip.IfNot(Emulators.AzuriteAvailable, Emulators.AzuriteSkip);

        var (host, client) = await StartAsync(o => o.Grain = TimeGrain.Hour);
        using var _ = host;

        var key = NewKey();
        var now = DateTimeOffset.UtcNow;

        for (var hour = 0; hour < 3; hour++)
        {
            await client.IncrementAsync(
                key, hour + 1, new IncrementOptions { BucketAt = now.AddHours(-hour) });
        }

        var range = await client.GetRangeAsync(
            key, TimeGrain.Hour, now.AddHours(-3), now.AddHours(1));

        Assert.Equal(3, range.Buckets.Count);
        Assert.Equal(6, range.Total);

        await host.StopAsync();
    }

    [SkippableFact]
    public async Task Batched_increments_apply_through_the_full_stack()
    {
        Skip.IfNot(Emulators.AzuriteAvailable, Emulators.AzuriteSkip);

        var (host, client) = await StartAsync();
        using var _ = host;

        var alpha = NewKey();
        var beta = NewKey();

        await client.IncrementBatchAsync(
        [
            new CounterIncrement(alpha, 3),
            new CounterIncrement(beta, 4),
            new CounterIncrement(alpha, 5),
        ]);

        Assert.Equal(8, (await client.GetAsync(alpha, ReadConsistency.Fresh)).Value);
        Assert.Equal(4, (await client.GetAsync(beta, ReadConsistency.Fresh)).Value);

        await host.StopAsync();
    }

    [SkippableFact]
    public async Task Shard_diagnostics_sum_to_the_reported_total()
    {
        Skip.IfNot(Emulators.AzuriteAvailable, Emulators.AzuriteSkip);

        var (host, client) = await StartAsync(o => o.SelectionStrategy = ShardSelectionStrategy.Random);
        using var _ = host;

        var key = NewKey();

        for (var i = 0; i < 40; i++)
        {
            await client.IncrementAsync(key, 2);
        }

        var shards = await client.GetShardsAsync(key);
        var total = await client.GetAsync(key, ReadConsistency.Fresh);

        Assert.Equal(80, total.Value);
        Assert.Equal(total.Value, shards.Sum(s => s.Value));
        Assert.True(shards.Count > 1, "Random selection should have used more than one shard.");

        await host.StopAsync();
    }
}
