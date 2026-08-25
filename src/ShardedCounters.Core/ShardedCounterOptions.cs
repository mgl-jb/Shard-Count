using System.ComponentModel.DataAnnotations;

namespace ShardedCounters;

/// <summary>
/// Tuning for the sharded counter engine. Bound with <c>ValidateDataAnnotations().ValidateOnStart()</c>
/// so a bad configuration fails at startup rather than at the first request (ADR-0016).
/// </summary>
public sealed class ShardedCounterOptions
{
    /// <summary>Configuration section these options bind to by convention.</summary>
    public const string SectionName = "ShardedCounters";

    /// <summary>
    /// Shard count a counter starts with. The useful range is roughly the number of concurrent
    /// writer processes; more shards buy write throughput and cost read latency.
    /// </summary>
    [Range(1, 4096)]
    public int InitialShardCount { get; set; } = 16;

    /// <summary>Ceiling that adaptive growth will never exceed.</summary>
    [Range(1, 4096)]
    public int MaxShardCount { get; set; } = 256;

    /// <summary>Whether contention may grow a counter's shard count at runtime (ADR-0009).</summary>
    public bool EnableAdaptiveSharding { get; set; } = true;

    /// <summary>Observed conflict ratio above which a counter grows its shard count.</summary>
    [Range(0.0, 1.0)]
    public double ConflictRatioThreshold { get; set; } = 0.10;

    /// <summary>Minimum writes observed before the conflict ratio is trusted.</summary>
    [Range(1, 100_000)]
    public int AdaptiveSampleSize { get; set; } = 50;

    /// <summary>Multiplier applied to the shard count when growing.</summary>
    [Range(2, 16)]
    public int GrowthFactor { get; set; } = 2;

    /// <summary>How a writer picks its shard (ADR-0004).</summary>
    public ShardSelectionStrategy SelectionStrategy { get; set; } = ShardSelectionStrategy.InstanceAffinity;

    /// <summary>How shards map onto physical partitions (ADR-0003).</summary>
    public PartitionMode PartitionMode { get; set; } = PartitionMode.Spread;

    /// <summary>Whether increments are written through or buffered (ADR-0008).</summary>
    public Durability Durability { get; set; } = Durability.Immediate;

    /// <summary>Bucket granularity applied to counters that do not carry an explicit bucket (ADR-0010).</summary>
    public TimeGrain Grain { get; set; } = TimeGrain.None;

    /// <summary>
    /// Lifetime of a shard record. Applied natively by Cosmos; emulated by a purge job for Table
    /// Storage, which has no TTL of its own.
    /// </summary>
    public TimeSpan? ItemTimeToLive { get; set; }

    /// <summary>
    /// How long a cached total may be served. This is exactly the staleness bound of a
    /// <see cref="ReadConsistency.Cached"/> read.
    /// </summary>
    public TimeSpan CacheTtl { get; set; } = TimeSpan.FromSeconds(5);

    /// <summary>Random fraction added to the cache TTL to stop many keys expiring together.</summary>
    [Range(0.0, 1.0)]
    public double CacheTtlJitter { get; set; } = 0.2;

    /// <summary>How long a counter's control record is trusted before it is re-read.</summary>
    public TimeSpan MetadataCacheTtl { get; set; } = TimeSpan.FromSeconds(30);

    /// <summary>Interval between write-behind flushes.</summary>
    public TimeSpan FlushInterval { get; set; } = TimeSpan.FromSeconds(1);

    /// <summary>
    /// Buffer capacity. Once exceeded, increments are written through instead of buffered, so the
    /// buffer degrades into write-through rather than growing without bound.
    /// </summary>
    [Range(1, 1_000_000)]
    public int MaxBufferedCounters { get; set; } = 10_000;

    /// <summary>Alternative shards tried when one shard is too contended (ADR-0005).</summary>
    [Range(0, 16)]
    public int MaxShedAttempts { get; set; } = 3;

    /// <summary>Conditional-write retries against a single shard before shedding to another.</summary>
    [Range(1, 64)]
    public int MaxContentionRetries { get; set; } = 8;

    /// <summary>Base delay for contention backoff. Full jitter is applied on top.</summary>
    public TimeSpan ContentionBackoff { get; set; } = TimeSpan.FromMilliseconds(20);

    /// <summary>How long an uncommitted idempotency reservation blocks a replay.</summary>
    public TimeSpan IdempotencyLease { get; set; } = TimeSpan.FromSeconds(30);

    /// <summary>How long a committed idempotency key continues to suppress replays.</summary>
    public TimeSpan IdempotencyRetention { get; set; } = TimeSpan.FromHours(24);

    /// <summary>
    /// Clamps negative aggregates to zero on read. Applied to the total only: individual shards
    /// are legitimately negative under <see cref="PartitionMode.Spread"/>.
    /// </summary>
    public bool FloorAtZero { get; set; }

    /// <summary>
    /// Identity used by <see cref="ShardSelectionStrategy.InstanceAffinity"/>. Defaults to the
    /// machine name and process id, which is what gives each process sole ownership of a shard.
    /// </summary>
    public string InstanceId { get; set; } = $"{Environment.MachineName}:{Environment.ProcessId}";

    /// <summary>Validates cross-field constraints that data annotations cannot express.</summary>
    internal void Validate()
    {
        if (MaxShardCount < InitialShardCount)
        {
            throw new OptionsValidationFailure(
                $"{nameof(MaxShardCount)} ({MaxShardCount}) must be at least " +
                $"{nameof(InitialShardCount)} ({InitialShardCount}).");
        }

        if (IdempotencyRetention < IdempotencyLease)
        {
            throw new OptionsValidationFailure(
                $"{nameof(IdempotencyRetention)} must be at least {nameof(IdempotencyLease)}.");
        }

        if (FlushInterval <= TimeSpan.Zero)
        {
            throw new OptionsValidationFailure($"{nameof(FlushInterval)} must be positive.");
        }

        if (CacheTtl <= TimeSpan.Zero)
        {
            throw new OptionsValidationFailure($"{nameof(CacheTtl)} must be positive.");
        }
    }
}

/// <summary>Raised when <see cref="ShardedCounterOptions"/> are internally inconsistent.</summary>
public sealed class OptionsValidationFailure : ShardedCounterException
{
    /// <summary>Creates the exception.</summary>
    public OptionsValidationFailure(string message) : base(message) { }
}
