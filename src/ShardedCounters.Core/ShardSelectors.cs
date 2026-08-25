using Microsoft.Extensions.Options;
using ShardedCounters.Internal;

namespace ShardedCounters;

/// <summary>
/// Routes every write from this process to one shard per counter (ADR-0004).
/// </summary>
/// <remarks>
/// Paired with write-behind this is the highest-leverage choice in the library: if a process only
/// ever touches its own shard, conditional-write conflicts essentially disappear, because no two
/// processes contend for the same record.
/// </remarks>
public sealed class InstanceAffinityShardSelector : IShardSelector
{
    private readonly string _instanceId;

    /// <summary>Creates the selector from configured options.</summary>
    public InstanceAffinityShardSelector(IOptions<ShardedCounterOptions> options)
        : this(options.Value.InstanceId)
    {
    }

    /// <summary>Creates the selector for an explicit instance identity.</summary>
    public InstanceAffinityShardSelector(string instanceId)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(instanceId);
        _instanceId = instanceId;
    }

    /// <inheritdoc />
    public ShardSelectionStrategy Strategy => ShardSelectionStrategy.InstanceAffinity;

    /// <inheritdoc />
    public int Select(CounterKey key, int shardCount, string? affinityKey)
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(shardCount, 1);

        // The counter id is mixed in so that one process does not always land on shard 0 for every
        // counter it touches, which would concentrate an entire fleet's counters on a few shards.
        return StableHash.ToBucket($"{_instanceId}|{key.CounterId}", shardCount);
    }
}

/// <summary>Picks a uniformly random shard per write. Best spread for short-lived writers.</summary>
public sealed class RandomShardSelector : IShardSelector
{
    /// <inheritdoc />
    public ShardSelectionStrategy Strategy => ShardSelectionStrategy.Random;

    /// <inheritdoc />
    public int Select(CounterKey key, int shardCount, string? affinityKey)
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(shardCount, 1);
        return Random.Shared.Next(shardCount);
    }
}

/// <summary>
/// Hashes a caller-supplied affinity key so a given business key always lands on the same shard.
/// Falls back to random selection when no affinity key is supplied.
/// </summary>
public sealed class KeyHashShardSelector : IShardSelector
{
    /// <inheritdoc />
    public ShardSelectionStrategy Strategy => ShardSelectionStrategy.KeyHash;

    /// <inheritdoc />
    public int Select(CounterKey key, int shardCount, string? affinityKey)
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(shardCount, 1);

        return string.IsNullOrEmpty(affinityKey)
            ? Random.Shared.Next(shardCount)
            : StableHash.ToBucket(affinityKey, shardCount);
    }
}
