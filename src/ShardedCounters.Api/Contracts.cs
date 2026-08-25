using System.ComponentModel.DataAnnotations;
using System.Text.Json.Serialization;

namespace ShardedCounters.Api;

/// <summary>Request body for a single increment or decrement.</summary>
public sealed record IncrementRequest
{
    /// <summary>
    /// Amount to add. Negative values decrement on the increment endpoint; the decrement endpoint
    /// negates whatever is supplied.
    /// </summary>
    [Range(long.MinValue, long.MaxValue)]
    public long Delta { get; init; } = 1;

    /// <summary>
    /// Deduplication key. May also be supplied as an <c>Idempotency-Key</c> header, which is the
    /// conventional place for it; the header wins when both are present.
    /// </summary>
    [StringLength(256, MinimumLength = 1)]
    public string? IdempotencyKey { get; init; }

    /// <summary>Routing hint used only by key-hash shard selection.</summary>
    [StringLength(256, MinimumLength = 1)]
    public string? AffinityKey { get; init; }

    /// <summary>
    /// Timestamp deciding which time bucket receives the delta. Lets a late-arriving event land in
    /// the bucket it belongs to rather than the current one.
    /// </summary>
    public DateTimeOffset? BucketAt { get; init; }
}

/// <summary>One entry in a batch increment.</summary>
public sealed record BatchIncrementEntry
{
    /// <summary>Counter namespace.</summary>
    [Required]
    public string Namespace { get; init; } = string.Empty;

    /// <summary>Counter name.</summary>
    [Required]
    public string Name { get; init; } = string.Empty;

    /// <summary>Amount to add.</summary>
    public long Delta { get; init; } = 1;

    /// <summary>Routing hint used only by key-hash shard selection.</summary>
    public string? AffinityKey { get; init; }
}

/// <summary>Request body for a batch increment.</summary>
public sealed record BatchIncrementRequest
{
    /// <summary>Increments to apply. Entries for the same counter are coalesced before writing.</summary>
    [Required]
    [MinLength(1)]
    [MaxLength(1000)]
    public IReadOnlyList<BatchIncrementEntry> Increments { get; init; } = [];
}

/// <summary>Request body for a batch read.</summary>
public sealed record BatchGetRequest
{
    /// <summary>Counters to read.</summary>
    [Required]
    [MinLength(1)]
    [MaxLength(1000)]
    public IReadOnlyList<CounterRef> Counters { get; init; } = [];

    /// <summary>Whether cached totals are acceptable.</summary>
    /// <remarks>
    /// The converter is declared here rather than relying on a global JSON option so the wire
    /// contract travels with the type. Without it the enum serialises as an integer, and the
    /// OpenAPI schema tells callers to send 0 or 1 while rejecting "cached".
    /// </remarks>
    [JsonConverter(typeof(JsonStringEnumConverter<ReadConsistency>))]
    public ReadConsistency Consistency { get; init; } = ReadConsistency.Cached;
}

/// <summary>Names one counter.</summary>
/// <param name="Namespace">Counter namespace.</param>
/// <param name="Name">Counter name.</param>
public sealed record CounterRef(string Namespace, string Name);

/// <summary>Response describing the outcome of an increment.</summary>
/// <param name="Namespace">Counter namespace.</param>
/// <param name="Name">Counter name.</param>
/// <param name="Bucket">Bucket the delta landed in, if the counter is bucketed.</param>
/// <param name="Delta">Amount requested.</param>
/// <param name="Shard">Shard the delta was routed to, or -1 when nothing was written.</param>
/// <param name="Applied">Whether the delta changed counter state.</param>
/// <param name="Deduplicated">Whether an idempotency key suppressed the write.</param>
/// <param name="Buffered">Whether the delta is held in the write-behind buffer rather than persisted.</param>
public sealed record IncrementResponse(
    string Namespace,
    string Name,
    string? Bucket,
    long Delta,
    int Shard,
    bool Applied,
    bool Deduplicated,
    bool Buffered);

/// <summary>Response describing a counter total.</summary>
/// <param name="Namespace">Counter namespace.</param>
/// <param name="Name">Counter name.</param>
/// <param name="Bucket">Bucket read, if the counter is bucketed.</param>
/// <param name="Value">The total.</param>
/// <param name="ShardCount">Shard count in effect when the total was computed.</param>
/// <param name="AsOf">When the total was computed.</param>
/// <param name="Source">Where the value came from: store, cache or rollup.</param>
public sealed record TotalResponse(
    string Namespace,
    string Name,
    string? Bucket,
    long Value,
    int ShardCount,
    DateTimeOffset AsOf,
    string Source);

/// <summary>Per-shard diagnostics for one counter.</summary>
/// <param name="Namespace">Counter namespace.</param>
/// <param name="Name">Counter name.</param>
/// <param name="ShardCount">Shard count currently in effect.</param>
/// <param name="Epoch">Epoch currently in effect.</param>
/// <param name="Total">Sum across the shards listed.</param>
/// <param name="Skew">
/// Ratio of the largest shard to the mean, or 1 when there is nothing to compare. Values well
/// above 1 mean load is concentrating rather than spreading, which is the first thing to check
/// when a sharded counter is not performing as expected.
/// </param>
/// <param name="Shards">The individual shard values.</param>
public sealed record ShardsResponse(
    string Namespace,
    string Name,
    int ShardCount,
    long Epoch,
    long Total,
    double Skew,
    IReadOnlyList<ShardEntry> Shards);

/// <summary>One shard's value.</summary>
/// <param name="Shard">Zero-based shard ordinal.</param>
/// <param name="Value">Current value.</param>
/// <param name="UpdatedAt">When the shard was last written.</param>
public sealed record ShardEntry(int Shard, long Value, DateTimeOffset UpdatedAt);

/// <summary>A range of bucketed totals.</summary>
/// <param name="Namespace">Counter namespace.</param>
/// <param name="Name">Counter name.</param>
/// <param name="Grain">Bucket granularity.</param>
/// <param name="From">Inclusive UTC lower bound.</param>
/// <param name="To">Exclusive UTC upper bound.</param>
/// <param name="Total">Sum across every bucket returned.</param>
/// <param name="Buckets">Buckets holding data, ordered chronologically. Empty buckets are omitted.</param>
public sealed record RangeResponse(
    string Namespace,
    string Name,
    string Grain,
    DateTimeOffset From,
    DateTimeOffset To,
    long Total,
    IReadOnlyList<BucketEntry> Buckets);

/// <summary>One bucket's total.</summary>
/// <param name="Bucket">Bucket label.</param>
/// <param name="Start">Inclusive UTC start of the bucket.</param>
/// <param name="Value">Total for the bucket.</param>
public sealed record BucketEntry(string Bucket, DateTimeOffset Start, long Value);
