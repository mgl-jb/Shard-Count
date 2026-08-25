using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Options;
using ShardedCounters.Stores;

namespace ShardedCounters;

/// <summary>Dependency-injection entry points for the sharded counter stack.</summary>
public static class ServiceCollectionExtensions
{
    /// <summary>
    /// Registers the engine with an in-memory store, no cache and in-process deduplication.
    /// Provider packages replace those defaults by calling their own <c>Use…</c> extensions on the
    /// returned builder.
    /// </summary>
    public static ShardedCountersBuilder AddShardedCounters(
        this IServiceCollection services,
        Action<ShardedCounterOptions>? configure = null)
    {
        ArgumentNullException.ThrowIfNull(services);

        var optionsBuilder = services
            .AddOptions<ShardedCounterOptions>()
            .ValidateDataAnnotations()
            .Validate(
                options =>
                {
                    try
                    {
                        options.Validate();
                        return true;
                    }
                    catch (OptionsValidationFailure)
                    {
                        return false;
                    }
                },
                "ShardedCounterOptions failed cross-field validation. See ShardedCounterOptions.Validate.")
            .ValidateOnStart();

        if (configure is not null)
        {
            optionsBuilder.Configure(configure);
        }

        services.TryAddSingleton(TimeProvider.System);
        services.TryAddSingleton<CounterTelemetry>();

        // Defaults, all replaceable by a provider package or by the application.
        services.TryAddSingleton<IShardStore>(sp => new InMemoryShardStore(sp.GetRequiredService<TimeProvider>()));
        services.TryAddSingleton<IIdempotencyStore>(sp => new InMemoryIdempotencyStore(sp.GetRequiredService<TimeProvider>()));
        services.TryAddSingleton<ITotalCache>(_ => NullTotalCache.Instance);
        services.TryAddSingleton<IShardSelector>(CreateSelector);

        services.TryAddSingleton<IShardedCounterClient>(sp => new ShardedCounterClient(
            sp.GetRequiredService<IShardStore>(),
            sp.GetRequiredService<IShardSelector>(),
            WrapCache(sp),
            sp.GetRequiredService<IIdempotencyStore>(),
            sp.GetRequiredService<IOptions<ShardedCounterOptions>>(),
            sp.GetRequiredService<CounterTelemetry>(),
            sp.GetRequiredService<TimeProvider>(),
            sp.GetRequiredService<Microsoft.Extensions.Logging.ILoggerFactory>()));

        services.AddHostedService<WriteBehindFlushService>();

        return new ShardedCountersBuilder(services);
    }

    /// <summary>
    /// Uses the process-local total cache. Suitable for a single instance; a multi-instance
    /// deployment wants a shared cache so instances do not each hold their own view of a total.
    /// </summary>
    public static ShardedCountersBuilder UseInMemoryTotalCache(this ShardedCountersBuilder builder)
    {
        ArgumentNullException.ThrowIfNull(builder);

        builder.Services.AddSingleton<ITotalCache>(
            sp => new InMemoryTotalCache(sp.GetRequiredService<TimeProvider>()));

        return builder;
    }

    private static IShardSelector CreateSelector(IServiceProvider sp)
    {
        var options = sp.GetRequiredService<IOptions<ShardedCounterOptions>>().Value;

        return options.SelectionStrategy switch
        {
            ShardSelectionStrategy.InstanceAffinity => new InstanceAffinityShardSelector(options.InstanceId),
            ShardSelectionStrategy.Random => new RandomShardSelector(),
            ShardSelectionStrategy.KeyHash => new KeyHashShardSelector(),
            _ => throw new OptionsValidationFailure($"Unknown shard selection strategy '{options.SelectionStrategy}'."),
        };
    }

    // Always wrapped, so no cache implementation can ever turn a read into an error (ADR-0006).
    private static ITotalCache WrapCache(IServiceProvider sp)
    {
        var inner = sp.GetRequiredService<ITotalCache>();

        return inner is NullTotalCache
            ? inner
            : new FailOpenTotalCache(
                inner,
                sp.GetRequiredService<CounterTelemetry>(),
                sp.GetRequiredService<Microsoft.Extensions.Logging.ILogger<FailOpenTotalCache>>());
    }
}

/// <summary>Fluent surface returned by <see cref="ServiceCollectionExtensions.AddShardedCounters"/>.</summary>
/// <param name="services">The service collection being configured.</param>
public sealed class ShardedCountersBuilder(IServiceCollection services)
{
    /// <summary>The service collection being configured.</summary>
    public IServiceCollection Services { get; } = services;
}
