using System.ComponentModel.DataAnnotations;

namespace ShardedCounters.Redis;

/// <summary>Connection options for the Redis total cache.</summary>
public sealed class RedisTotalCacheOptions
{
    /// <summary>Configuration section these options bind to by convention.</summary>
    public const string SectionName = "ShardedCounters:Redis";

    /// <summary>StackExchange.Redis configuration string.</summary>
    [Required]
    public string Configuration { get; set; } = "localhost:6379";

    /// <summary>
    /// Prefix applied to every cache key, so several applications can share one Redis instance
    /// without colliding.
    /// </summary>
    public string KeyPrefix { get; set; } = "sc:";

    /// <summary>Logical Redis database index.</summary>
    [Range(-1, 15)]
    public int Database { get; set; } = -1;
}
