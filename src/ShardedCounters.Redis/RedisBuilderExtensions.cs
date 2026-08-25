using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Options;
using StackExchange.Redis;

namespace ShardedCounters.Redis;

/// <summary>Registers the Redis total cache.</summary>
public static class RedisBuilderExtensions
{
    /// <summary>
    /// Uses Redis as the shared total cache, so every instance sees the same cached totals rather
    /// than each maintaining its own view.
    /// </summary>
    /// <param name="builder">The sharded counters builder.</param>
    /// <param name="configure">Configures the connection and key prefix.</param>
    public static ShardedCountersBuilder UseRedisTotalCache(
        this ShardedCountersBuilder builder,
        Action<RedisTotalCacheOptions> configure)
    {
        ArgumentNullException.ThrowIfNull(builder);
        ArgumentNullException.ThrowIfNull(configure);

        builder.Services
            .AddOptions<RedisTotalCacheOptions>()
            .Configure(configure)
            .ValidateDataAnnotations()
            .ValidateOnStart();

        builder.Services.TryAddRedisConnection();
        builder.Services.AddSingleton<ITotalCache>(sp => new RedisTotalCache(
            sp.GetRequiredService<IConnectionMultiplexer>(),
            sp.GetRequiredService<IOptions<RedisTotalCacheOptions>>()));

        return builder;
    }

    private static void TryAddRedisConnection(this IServiceCollection services)
    {
        // Connecting is deferred so a Redis outage at startup cannot stop the host: the cache is
        // optional by design, and the fail-open decorator absorbs the failure at first use.
        services.AddSingleton<IConnectionMultiplexer>(sp =>
        {
            var options = sp.GetRequiredService<IOptions<RedisTotalCacheOptions>>().Value;
            var configuration = ConfigurationOptions.Parse(options.Configuration);
            configuration.AbortOnConnectFail = false;

            return ConnectionMultiplexer.Connect(configuration);
        });
    }
}
