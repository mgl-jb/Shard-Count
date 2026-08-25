namespace ShardedCounters;

/// <summary>Base type for errors raised by the sharded counter stack.</summary>
public class ShardedCounterException : Exception
{
    /// <summary>Creates the exception.</summary>
    public ShardedCounterException(string message) : base(message) { }

    /// <summary>Creates the exception with an inner cause.</summary>
    public ShardedCounterException(string message, Exception innerException) : base(message, innerException) { }
}

/// <summary>
/// Thrown when a shard could not be written after the configured contention retries, including
/// after shedding to alternative shards.
/// </summary>
public sealed class ShardContentionException : ShardedCounterException
{
    /// <summary>Creates the exception.</summary>
    public ShardContentionException(CounterKey key, int attempts)
        : base($"Could not write counter '{key}' after {attempts} attempts because of shard contention.")
    {
        Key = key;
        Attempts = attempts;
    }

    /// <summary>Counter that could not be written.</summary>
    public CounterKey Key { get; }

    /// <summary>Number of attempts made.</summary>
    public int Attempts { get; }
}

/// <summary>Thrown when applying a delta would take a shard past <see cref="long"/> range.</summary>
public sealed class CounterOverflowException : ShardedCounterException
{
    /// <summary>Creates the exception.</summary>
    public CounterOverflowException(CounterKey key, long current, long delta)
        : base($"Applying delta {delta} to counter '{key}' at {current} would overflow Int64.")
    {
        Key = key;
        Current = current;
        Delta = delta;
    }

    /// <summary>Counter that would overflow.</summary>
    public CounterKey Key { get; }

    /// <summary>Value before the delta.</summary>
    public long Current { get; }

    /// <summary>Delta that could not be applied.</summary>
    public long Delta { get; }
}
