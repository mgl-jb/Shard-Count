namespace ShardedCounters;

/// <summary>
/// Identifies one logical counter: a <see cref="Namespace"/> (tenant or bounded context),
/// a <see cref="Name"/>, and an optional time <see cref="Bucket"/>.
/// </summary>
/// <remarks>
/// Instances are always created through <see cref="Create"/> or <see cref="ForBucket"/>, which
/// validate the segments. Validation matters because these segments are concatenated into
/// Cosmos <c>id</c> values and Table Storage <c>PartitionKey</c>/<c>RowKey</c> values, and both
/// services reject <c>/</c>, <c>\</c>, <c>#</c>, <c>?</c> and control characters outright.
/// See ADR-0005.
/// </remarks>
public sealed record CounterKey
{
    /// <summary>Separator between key segments. Chosen because it is legal in both Cosmos ids and Table keys.</summary>
    public const char Separator = '|';

    /// <summary>Maximum length of the namespace and name segments.</summary>
    public const int MaxSegmentLength = 128;

    private CounterKey(string @namespace, string name, string? bucket, TimeGrain grain)
    {
        Namespace = @namespace;
        Name = name;
        Bucket = bucket;
        Grain = grain;
    }

    /// <summary>Tenant or bounded-context scope. Part of every physical key.</summary>
    public string Namespace { get; }

    /// <summary>Counter name within the namespace.</summary>
    public string Name { get; }

    /// <summary>Time bucket label, or <see langword="null"/> for a lifetime counter.</summary>
    public string? Bucket { get; }

    /// <summary>Granularity that produced <see cref="Bucket"/>.</summary>
    public TimeGrain Grain { get; }

    /// <summary>Canonical identifier used as the storage key for this counter.</summary>
    public string CounterId => Bucket is null
        ? string.Concat(Namespace, Separator, Name)
        : string.Concat(Namespace, Separator, Name, Separator, Bucket);

    /// <summary>
    /// The counter family this key belongs to, ignoring the time bucket. Shard count and epoch
    /// are tracked per family so that they apply consistently across every bucket (ADR-0009).
    /// </summary>
    public CounterKey Family => Bucket is null ? this : new CounterKey(Namespace, Name, null, TimeGrain.None);

    /// <summary>Creates a lifetime counter key.</summary>
    public static CounterKey Create(string @namespace, string name)
    {
        Validate(@namespace, nameof(@namespace));
        Validate(name, nameof(name));
        return new CounterKey(@namespace, name, null, TimeGrain.None);
    }

    /// <summary>Creates a bucketed counter key. <paramref name="bucket"/> is produced by the bucket resolver.</summary>
    public static CounterKey ForBucket(string @namespace, string name, TimeGrain grain, string bucket)
    {
        Validate(@namespace, nameof(@namespace));
        Validate(name, nameof(name));
        ArgumentException.ThrowIfNullOrWhiteSpace(bucket);
        return grain == TimeGrain.None
            ? Create(@namespace, name)
            : new CounterKey(@namespace, name, bucket, grain);
    }

    /// <summary>Returns this key rebound to a different bucket of the same grain.</summary>
    public CounterKey WithBucket(TimeGrain grain, string bucket) => ForBucket(Namespace, Name, grain, bucket);

    /// <inheritdoc />
    public override string ToString() => CounterId;

    private static void Validate(string value, string paramName)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(value, paramName);

        if (value.Length > MaxSegmentLength)
        {
            throw new ArgumentException(
                $"Key segment exceeds {MaxSegmentLength} characters.", paramName);
        }

        foreach (var c in value)
        {
            if (c is Separator or '/' or '\\' or '#' or '?' || char.IsControl(c))
            {
                throw new ArgumentException(
                    $"Key segment contains the reserved character '{c}'. " +
                    @"'|', '/', '\', '#', '?' and control characters are not permitted.",
                    paramName);
            }
        }
    }
}
