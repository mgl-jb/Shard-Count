using System.Globalization;

namespace ShardedCounters;

/// <summary>
/// Maps instants to bucket labels and back (ADR-0010).
/// </summary>
/// <remarks>
/// Every label is UTC and every format is fixed-width, so labels of the same grain sort
/// lexicographically in chronological order. Storage layers rely on that: a bucket range query is
/// a string range scan on Table Storage and an indexed string comparison on Cosmos.
/// </remarks>
public static class TimeBucketResolver
{
    /// <summary>Returns the bucket label containing <paramref name="instant"/>.</summary>
    public static string Format(TimeGrain grain, DateTimeOffset instant)
    {
        var utc = instant.ToUniversalTime();
        return grain switch
        {
            TimeGrain.None => string.Empty,
            TimeGrain.Minute => utc.ToString("yyyy-MM-ddTHH:mm", CultureInfo.InvariantCulture),
            TimeGrain.Hour => utc.ToString("yyyy-MM-ddTHH", CultureInfo.InvariantCulture),
            TimeGrain.Day => utc.ToString("yyyy-MM-dd", CultureInfo.InvariantCulture),
            TimeGrain.Month => utc.ToString("yyyy-MM", CultureInfo.InvariantCulture),
            _ => throw new ArgumentOutOfRangeException(nameof(grain), grain, "Unknown time grain."),
        };
    }

    /// <summary>Returns the inclusive UTC start of the bucket containing <paramref name="instant"/>.</summary>
    public static DateTimeOffset Truncate(TimeGrain grain, DateTimeOffset instant)
    {
        var utc = instant.ToUniversalTime();
        return grain switch
        {
            TimeGrain.None => DateTimeOffset.UnixEpoch,
            TimeGrain.Minute => new DateTimeOffset(utc.Year, utc.Month, utc.Day, utc.Hour, utc.Minute, 0, TimeSpan.Zero),
            TimeGrain.Hour => new DateTimeOffset(utc.Year, utc.Month, utc.Day, utc.Hour, 0, 0, TimeSpan.Zero),
            TimeGrain.Day => new DateTimeOffset(utc.Year, utc.Month, utc.Day, 0, 0, 0, TimeSpan.Zero),
            TimeGrain.Month => new DateTimeOffset(utc.Year, utc.Month, 1, 0, 0, 0, TimeSpan.Zero),
            _ => throw new ArgumentOutOfRangeException(nameof(grain), grain, "Unknown time grain."),
        };
    }

    /// <summary>Returns the start of the bucket immediately after <paramref name="bucketStart"/>.</summary>
    public static DateTimeOffset Next(TimeGrain grain, DateTimeOffset bucketStart) => grain switch
    {
        TimeGrain.None => DateTimeOffset.MaxValue,
        TimeGrain.Minute => bucketStart.AddMinutes(1),
        TimeGrain.Hour => bucketStart.AddHours(1),
        TimeGrain.Day => bucketStart.AddDays(1),
        TimeGrain.Month => bucketStart.AddMonths(1),
        _ => throw new ArgumentOutOfRangeException(nameof(grain), grain, "Unknown time grain."),
    };

    /// <summary>
    /// Parses a bucket label back to its inclusive UTC start.
    /// </summary>
    public static bool TryParse(TimeGrain grain, string bucket, out DateTimeOffset start)
    {
        start = default;
        if (grain == TimeGrain.None || string.IsNullOrEmpty(bucket))
        {
            return false;
        }

        var format = grain switch
        {
            TimeGrain.Minute => "yyyy-MM-ddTHH:mm",
            TimeGrain.Hour => "yyyy-MM-ddTHH",
            TimeGrain.Day => "yyyy-MM-dd",
            TimeGrain.Month => "yyyy-MM",
            _ => null,
        };

        if (format is null)
        {
            return false;
        }

        if (!DateTime.TryParseExact(
                bucket, format, CultureInfo.InvariantCulture,
                DateTimeStyles.AssumeUniversal | DateTimeStyles.AdjustToUniversal, out var parsed))
        {
            return false;
        }

        start = new DateTimeOffset(parsed, TimeSpan.Zero);
        return true;
    }

    /// <summary>
    /// Enumerates every bucket label overlapping the half-open interval
    /// <paramref name="from"/> (inclusive) to <paramref name="to"/> (exclusive).
    /// </summary>
    public static IEnumerable<string> Enumerate(TimeGrain grain, DateTimeOffset from, DateTimeOffset to)
    {
        if (grain == TimeGrain.None)
        {
            yield break;
        }

        if (to <= from)
        {
            yield break;
        }

        for (var cursor = Truncate(grain, from); cursor < to; cursor = Next(grain, cursor))
        {
            yield return Format(grain, cursor);
        }
    }

    /// <summary>
    /// Returns the inclusive lower and exclusive upper label bounds for a range scan. Because
    /// labels are fixed-width and lexicographically ordered, storage layers can turn these into a
    /// direct string range predicate.
    /// </summary>
    public static (string Low, string High) LabelBounds(TimeGrain grain, DateTimeOffset from, DateTimeOffset to)
    {
        var low = Format(grain, Truncate(grain, from));
        var high = Format(grain, Truncate(grain, to) < to ? Next(grain, Truncate(grain, to)) : Truncate(grain, to));
        return (low, high);
    }
}
