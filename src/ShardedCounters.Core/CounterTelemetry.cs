using System.Diagnostics;
using System.Diagnostics.Metrics;

namespace ShardedCounters;

/// <summary>
/// The library's metrics and tracing surface (ADR-0015).
/// </summary>
/// <remarks>
/// Built on <see cref="Meter"/> and <see cref="ActivitySource"/> from the base class library, so
/// the core library takes no OpenTelemetry dependency. Hosts opt in by naming
/// <see cref="MeterName"/> and <see cref="ActivitySourceName"/> in their OpenTelemetry setup.
/// </remarks>
public sealed class CounterTelemetry : IDisposable
{
    /// <summary>Meter name to register with an OpenTelemetry provider.</summary>
    public const string MeterName = "ShardedCounters";

    /// <summary>Activity source name to register with an OpenTelemetry provider.</summary>
    public const string ActivitySourceName = "ShardedCounters";

    private readonly Meter _meter;

    /// <summary>Creates the telemetry surface.</summary>
    public CounterTelemetry()
    {
        _meter = new Meter(MeterName, typeof(CounterTelemetry).Assembly.GetName().Version?.ToString() ?? "1.0.0");

        Increments = _meter.CreateCounter<long>(
            "shardedcounters.increments",
            unit: "{increment}",
            description: "Increment operations accepted by the client.");

        DeltaApplied = _meter.CreateCounter<long>(
            "shardedcounters.delta.applied",
            unit: "{unit}",
            description: "Total magnitude of deltas applied, useful for spotting a runaway writer.");

        Deduplicated = _meter.CreateCounter<long>(
            "shardedcounters.deduplicated",
            unit: "{increment}",
            description: "Increments suppressed because their idempotency key was already seen.");

        Conflicts = _meter.CreateCounter<long>(
            "shardedcounters.shard.conflicts",
            unit: "{conflict}",
            description: "Conditional-write conflicts on a shard. The signal that drives adaptive sharding.");

        Sheds = _meter.CreateCounter<long>(
            "shardedcounters.shard.sheds",
            unit: "{shed}",
            description: "Writes rerouted to a different shard after exhausting retries on the first.");

        ShardGrowth = _meter.CreateCounter<long>(
            "shardedcounters.shard.growth",
            unit: "{event}",
            description: "Times a counter's shard count was increased by adaptive sharding.");

        CacheHits = _meter.CreateCounter<long>(
            "shardedcounters.cache.hits",
            unit: "{read}",
            description: "Total reads served from the total cache.");

        CacheMisses = _meter.CreateCounter<long>(
            "shardedcounters.cache.misses",
            unit: "{read}",
            description: "Total reads that fell through to the store.");

        CacheFailures = _meter.CreateCounter<long>(
            "shardedcounters.cache.failures",
            unit: "{error}",
            description: "Cache operations that failed and were absorbed by the fail-open decorator.");

        IncrementDuration = _meter.CreateHistogram<double>(
            "shardedcounters.increment.duration",
            unit: "ms",
            description: "Wall time of an increment as observed by the caller.");

        ReadDuration = _meter.CreateHistogram<double>(
            "shardedcounters.read.duration",
            unit: "ms",
            description: "Wall time of a total read as observed by the caller.");

        FlushBatchSize = _meter.CreateHistogram<int>(
            "shardedcounters.flush.batch_size",
            unit: "{delta}",
            description: "Shard deltas written per write-behind flush. The coalescing ratio.");

        RequestCharge = _meter.CreateHistogram<double>(
            "shardedcounters.store.request_charge",
            unit: "{RU}",
            description: "Provider request units per operation. The metric that proves sharding is working.");
    }

    /// <summary>Tracing source for increment, read and flush spans.</summary>
    public static ActivitySource ActivitySource { get; } = new(ActivitySourceName);

    /// <summary>Increment operations accepted.</summary>
    public Counter<long> Increments { get; }

    /// <summary>Magnitude of deltas applied.</summary>
    public Counter<long> DeltaApplied { get; }

    /// <summary>Increments suppressed by deduplication.</summary>
    public Counter<long> Deduplicated { get; }

    /// <summary>Conditional-write conflicts observed.</summary>
    public Counter<long> Conflicts { get; }

    /// <summary>Writes rerouted to another shard.</summary>
    public Counter<long> Sheds { get; }

    /// <summary>Adaptive shard-count increases.</summary>
    public Counter<long> ShardGrowth { get; }

    /// <summary>Reads served from cache.</summary>
    public Counter<long> CacheHits { get; }

    /// <summary>Reads that missed the cache.</summary>
    public Counter<long> CacheMisses { get; }

    /// <summary>Cache errors absorbed by the fail-open decorator.</summary>
    public Counter<long> CacheFailures { get; }

    /// <summary>Increment latency.</summary>
    public Histogram<double> IncrementDuration { get; }

    /// <summary>Read latency.</summary>
    public Histogram<double> ReadDuration { get; }

    /// <summary>Deltas per flush.</summary>
    public Histogram<int> FlushBatchSize { get; }

    /// <summary>Provider request charge per operation.</summary>
    public Histogram<double> RequestCharge { get; }

    /// <summary>
    /// Publishes an observable gauge for the number of counters currently buffered. Registered by
    /// the write-behind buffer so the gauge disappears when write-behind is not in use.
    /// </summary>
    public void TrackPendingCounters(Func<int> observe) =>
        _meter.CreateObservableGauge(
            "shardedcounters.buffer.pending",
            observe,
            unit: "{counter}",
            description: "Counters currently held in the write-behind buffer awaiting flush.");

    /// <inheritdoc />
    public void Dispose() => _meter.Dispose();
}
