using System.ComponentModel.DataAnnotations;

namespace ShardedCounters.Cosmos;

/// <summary>Connection and provisioning options for the Cosmos DB backing store.</summary>
public sealed class CosmosShardStoreOptions
{
    /// <summary>Configuration section these options bind to by convention.</summary>
    public const string SectionName = "ShardedCounters:Cosmos";

    /// <summary>
    /// Account endpoint, authenticated with a managed identity. The production path (ADR-0016).
    /// </summary>
    public Uri? AccountEndpoint { get; set; }

    /// <summary>
    /// Connection string. Intended for the emulator and local development; prefer
    /// <see cref="AccountEndpoint"/> with a managed identity in Azure.
    /// </summary>
    public string? ConnectionString { get; set; }

    /// <summary>Database holding the counter containers.</summary>
    [Required]
    public string DatabaseName { get; set; } = "shardedcounters";

    /// <summary>Container holding shard records and control records.</summary>
    [Required]
    public string ContainerName { get; set; } = "counters";

    /// <summary>Container holding deduplication records.</summary>
    [Required]
    public string IdempotencyContainerName { get; set; } = "dedupe";

    /// <summary>Whether the database and containers are created on first use.</summary>
    public bool CreateIfNotExists { get; set; } = true;

    /// <summary>
    /// Autoscale maximum throughput to request when creating containers, or <see langword="null"/>
    /// for a serverless account.
    /// </summary>
    [Range(1000, 1_000_000)]
    public int? AutoscaleMaxThroughput { get; set; }

    /// <summary>
    /// Enables SDK bulk mode, which groups concurrent operations by physical partition into
    /// server-side batches. Worth having on for a counter workload, which is by nature many small
    /// concurrent writes.
    /// </summary>
    public bool AllowBulkExecution { get; set; } = true;

    /// <summary>Retries the SDK itself performs on a rate-limited request before surfacing a 429.</summary>
    [Range(0, 100)]
    public int MaxRetryAttemptsOnRateLimited { get; set; } = 9;

    /// <summary>Ceiling on how long the SDK waits across its own rate-limit retries.</summary>
    public TimeSpan MaxRetryWaitOnRateLimited { get; set; } = TimeSpan.FromSeconds(30);

    /// <summary>
    /// Bypasses TLS certificate validation. Only for the local Cosmos emulator, which serves a
    /// self-signed certificate. Never enable this against a real account.
    /// </summary>
    public bool AllowEmulatorCertificate { get; set; }
}
