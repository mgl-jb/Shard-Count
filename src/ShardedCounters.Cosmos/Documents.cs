using System.Text.Json.Serialization;

namespace ShardedCounters.Cosmos;

/// <summary>
/// One shard record.
/// </summary>
/// <remarks>
/// <c>docType</c> lets shard records, control records and any future record kind share a container
/// without a query ever matching the wrong shape. <c>counterId</c> and <c>family</c> are stored
/// denormalised because they are the two predicates every read filters on, and deriving them from
/// the id at query time would prevent the index from being used.
/// </remarks>
public sealed record ShardDocument
{
    /// <summary>Discriminator value for shard records.</summary>
    public const string ShardType = "shard";

    /// <summary>Document id: counter, epoch and shard.</summary>
    [JsonPropertyName("id")]
    public string Id { get; init; } = string.Empty;

    /// <summary>Partition key. Its shape is what <see cref="PartitionMode"/> selects.</summary>
    [JsonPropertyName("pk")]
    public string PartitionKey { get; init; } = string.Empty;

    /// <summary>Record kind discriminator.</summary>
    [JsonPropertyName("docType")]
    public string DocType { get; init; } = ShardType;

    /// <summary>Counter this shard belongs to, including any bucket.</summary>
    [JsonPropertyName("counterId")]
    public string CounterId { get; init; } = string.Empty;

    /// <summary>Counter family, excluding the bucket. Range reads filter on this.</summary>
    [JsonPropertyName("family")]
    public string Family { get; init; } = string.Empty;

    /// <summary>Bucket label, or empty for a lifetime counter.</summary>
    [JsonPropertyName("bucket")]
    public string Bucket { get; init; } = string.Empty;

    /// <summary>Epoch this record belongs to. Readers ignore superseded epochs (ADR-0011).</summary>
    [JsonPropertyName("epoch")]
    public long Epoch { get; init; }

    /// <summary>Zero-based shard ordinal.</summary>
    [JsonPropertyName("shard")]
    public int Shard { get; init; }

    /// <summary>Shard value. Incremented server-side, never written from a read-modify-write.</summary>
    [JsonPropertyName("value")]
    public long Value { get; init; }

    /// <summary>When the record was last written.</summary>
    [JsonPropertyName("updatedAt")]
    public DateTimeOffset UpdatedAt { get; init; }

    /// <summary>
    /// Per-item lifetime in seconds. Cosmos deletes the record itself once it lapses, which is why
    /// bucketed counters need no purge job here and do on Table Storage (ADR-0010).
    /// </summary>
    [JsonPropertyName("ttl")]
    [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
    public int? TimeToLiveSeconds { get; init; }
}

/// <summary>Per-family control record holding the adaptive shard count and the reset epoch.</summary>
public sealed record MetadataDocument
{
    /// <summary>Discriminator value for control records.</summary>
    public const string MetadataType = "metadata";

    /// <summary>Document id.</summary>
    [JsonPropertyName("id")]
    public string Id { get; init; } = string.Empty;

    /// <summary>Partition key.</summary>
    [JsonPropertyName("pk")]
    public string PartitionKey { get; init; } = string.Empty;

    /// <summary>Record kind discriminator.</summary>
    [JsonPropertyName("docType")]
    public string DocType { get; init; } = MetadataType;

    /// <summary>Counter family this record controls.</summary>
    [JsonPropertyName("family")]
    public string Family { get; init; } = string.Empty;

    /// <summary>Current shard count. Only ever grows.</summary>
    [JsonPropertyName("shardCount")]
    public int ShardCount { get; init; }

    /// <summary>Current epoch. Advanced by a reset.</summary>
    [JsonPropertyName("epoch")]
    public long Epoch { get; init; }

    /// <summary>When the record was last written.</summary>
    [JsonPropertyName("updatedAt")]
    public DateTimeOffset UpdatedAt { get; init; }
}

/// <summary>Deduplication record backing the reserve-then-apply protocol (ADR-0007).</summary>
public sealed record IdempotencyDocument
{
    /// <summary>Document id: the hashed idempotency key.</summary>
    [JsonPropertyName("id")]
    public string Id { get; init; } = string.Empty;

    /// <summary>Partition key.</summary>
    [JsonPropertyName("pk")]
    public string PartitionKey { get; init; } = string.Empty;

    /// <summary>Whether the guarded write completed.</summary>
    [JsonPropertyName("committed")]
    public bool Committed { get; init; }

    /// <summary>When the reservation was taken.</summary>
    [JsonPropertyName("reservedAt")]
    public DateTimeOffset ReservedAt { get; init; }

    /// <summary>
    /// Lifetime in seconds. Cosmos expires the record itself, so a reservation's lease and a
    /// committed key's retention are both enforced without a sweeper.
    /// </summary>
    [JsonPropertyName("ttl")]
    public int TimeToLiveSeconds { get; init; }
}
