using System.ComponentModel.DataAnnotations;

namespace ShardedCounters.Tables;

/// <summary>Connection and naming options for the Table Storage backing store.</summary>
public sealed class TableShardStoreOptions
{
    /// <summary>Configuration section these options bind to by convention.</summary>
    public const string SectionName = "ShardedCounters:Tables";

    /// <summary>
    /// Table service endpoint, authenticated with a managed identity. The production path (ADR-0016).
    /// </summary>
    public Uri? ServiceUri { get; set; }

    /// <summary>
    /// Connection string. Intended for Azurite and local development only; prefer
    /// <see cref="ServiceUri"/> with a managed identity in Azure.
    /// </summary>
    public string? ConnectionString { get; set; }

    /// <summary>Table holding shard records and control records.</summary>
    [Required]
    [RegularExpression("^[A-Za-z][A-Za-z0-9]{2,62}$", ErrorMessage = "Table names must be alphanumeric, start with a letter, and be 3-63 characters.")]
    public string TableName { get; set; } = "shardedcounters";

    /// <summary>Table holding deduplication records.</summary>
    [Required]
    [RegularExpression("^[A-Za-z][A-Za-z0-9]{2,62}$", ErrorMessage = "Table names must be alphanumeric, start with a letter, and be 3-63 characters.")]
    public string IdempotencyTableName { get; set; } = "shardedcountersdedupe";

    /// <summary>Whether the tables are created on first use.</summary>
    public bool CreateIfNotExists { get; set; } = true;
}
