namespace ShardedCounters;

/// <summary>Chooses which shard a write is routed to (ADR-0004).</summary>
public interface IShardSelector
{
    /// <summary>Strategy this selector implements.</summary>
    ShardSelectionStrategy Strategy { get; }

    /// <summary>
    /// Returns a shard ordinal in <c>[0, shardCount)</c>.
    /// </summary>
    /// <param name="key">Counter being written.</param>
    /// <param name="shardCount">Current shard count; always at least one.</param>
    /// <param name="affinityKey">Caller-supplied routing hint, honoured only by key-hash selection.</param>
    int Select(CounterKey key, int shardCount, string? affinityKey);
}
