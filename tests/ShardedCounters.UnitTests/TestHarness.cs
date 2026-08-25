using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using Microsoft.Extensions.Time.Testing;
using ShardedCounters.Stores;

namespace ShardedCounters.UnitTests;

/// <summary>
/// Builds a fully wired <see cref="ShardedCounterClient"/> over in-memory dependencies and a
/// controllable clock, so every test is deterministic and needs no external service.
/// </summary>
internal sealed class TestHarness
{
    private TestHarness(
        ShardedCounterClient client,
        IShardStore store,
        ITotalCache cache,
        IIdempotencyStore idempotency,
        FakeTimeProvider time,
        ShardedCounterOptions options)
    {
        Client = client;
        Store = store;
        Cache = cache;
        Idempotency = idempotency;
        Time = time;
        Options = options;
    }

    internal ShardedCounterClient Client { get; }

    internal IShardStore Store { get; }

    internal ITotalCache Cache { get; }

    internal IIdempotencyStore Idempotency { get; }

    internal FakeTimeProvider Time { get; }

    internal ShardedCounterOptions Options { get; }

    internal static TestHarness Create(
        Action<ShardedCounterOptions>? configure = null,
        IShardStore? store = null,
        ITotalCache? cache = null,
        IShardSelector? selector = null)
    {
        var time = new FakeTimeProvider(new DateTimeOffset(2026, 8, 25, 14, 30, 0, TimeSpan.Zero));

        var options = new ShardedCounterOptions
        {
            InitialShardCount = 8,
            InstanceId = "test-instance",
        };

        configure?.Invoke(options);

        var effectiveStore = store ?? new InMemoryShardStore(time);
        var effectiveCache = cache ?? new InMemoryTotalCache(time);
        var idempotency = new InMemoryIdempotencyStore(time);

        var client = new ShardedCounterClient(
            effectiveStore,
            selector ?? new InstanceAffinityShardSelector(options.InstanceId),
            effectiveCache,
            idempotency,
            Microsoft.Extensions.Options.Options.Create(options),
            new CounterTelemetry(),
            time,
            NullLoggerFactory.Instance);

        return new TestHarness(client, effectiveStore, effectiveCache, idempotency, time, options);
    }
}
