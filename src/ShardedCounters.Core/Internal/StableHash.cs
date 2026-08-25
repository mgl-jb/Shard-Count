namespace ShardedCounters.Internal;

/// <summary>
/// FNV-1a 64-bit hash over UTF-16 code units.
/// </summary>
/// <remarks>
/// <see cref="string.GetHashCode()"/> is randomised per process, so using it for shard selection
/// would send the same affinity key to a different shard in every process — and, worse, to a
/// different shard after a restart. Shard routing must be stable across processes and time, so it
/// needs an explicitly specified hash.
/// </remarks>
internal static class StableHash
{
    private const ulong FnvOffsetBasis = 14695981039346656037UL;
    private const ulong FnvPrime = 1099511628211UL;

    /// <summary>Computes the stable hash of <paramref name="value"/>.</summary>
    internal static ulong Compute(ReadOnlySpan<char> value)
    {
        var hash = FnvOffsetBasis;

        foreach (var c in value)
        {
            hash ^= (byte)(c & 0xFF);
            hash *= FnvPrime;
            hash ^= (byte)(c >> 8);
            hash *= FnvPrime;
        }

        return hash;
    }

    /// <summary>Maps <paramref name="value"/> onto <c>[0, buckets)</c>.</summary>
    internal static int ToBucket(ReadOnlySpan<char> value, int buckets)
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(buckets, 1);
        return (int)(Compute(value) % (ulong)buckets);
    }
}
