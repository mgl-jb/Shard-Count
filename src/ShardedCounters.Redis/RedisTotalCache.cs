using Microsoft.Extensions.Options;
using StackExchange.Redis;

namespace ShardedCounters.Redis;

/// <summary>
/// Redis implementation of <see cref="ITotalCache"/> (ADR-0006).
/// </summary>
/// <remarks>
/// Sharding makes a counter cheap to write and expensive to read: a total is an aggregate over
/// every shard. This cache turns the common read back into a single lookup, at the cost of a
/// staleness window bounded by the TTL the caller passes.
/// <para>
/// A cache, never a system of record. It is registered behind the fail-open decorator, so a Redis
/// outage costs latency and nothing else.
/// </para>
/// </remarks>
public sealed class RedisTotalCache : ITotalCache
{
    /// <summary>
    /// Adds a delta to an existing entry and leaves a missing one absent, atomically.
    /// </summary>
    /// <remarks>
    /// <c>INCRBY</c> alone would create the key at the delta's value, publishing a total that omits
    /// every write before it — far worse than a miss. Guarding with <c>EXISTS</c> from the client
    /// would race. Doing both in a script makes the check and the increment one atomic step, and
    /// preserving the remaining TTL keeps the entry's staleness bound intact rather than silently
    /// extending it on every write.
    /// </remarks>
    private const string AdjustIfPresentScript = """
        if redis.call('EXISTS', KEYS[1]) == 1 then
          return redis.call('INCRBY', KEYS[1], ARGV[1])
        end
        return nil
        """;

    private readonly IConnectionMultiplexer _connection;
    private readonly RedisTotalCacheOptions _options;

    /// <summary>Creates the cache.</summary>
    public RedisTotalCache(IConnectionMultiplexer connection, IOptions<RedisTotalCacheOptions> options)
    {
        ArgumentNullException.ThrowIfNull(connection);
        ArgumentNullException.ThrowIfNull(options);

        _connection = connection;
        _options = options.Value;
    }

    /// <inheritdoc />
    public string Name => "Redis";

    /// <inheritdoc />
    public async ValueTask<long?> TryGetAsync(string counterId, CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(counterId);
        cancellationToken.ThrowIfCancellationRequested();

        var value = await Database.StringGetAsync(Key(counterId)).ConfigureAwait(false);

        return value.HasValue && value.TryParse(out long parsed) ? parsed : null;
    }

    /// <inheritdoc />
    public async ValueTask SetAsync(
        string counterId,
        long value,
        TimeSpan ttl,
        CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(counterId);
        cancellationToken.ThrowIfCancellationRequested();

        await Database.StringSetAsync(Key(counterId), value, ttl).ConfigureAwait(false);
    }

    /// <inheritdoc />
    public async ValueTask AdjustAsync(string counterId, long delta, CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(counterId);
        cancellationToken.ThrowIfCancellationRequested();

        await Database
            .ScriptEvaluateAsync(AdjustIfPresentScript, [Key(counterId)], [delta])
            .ConfigureAwait(false);
    }

    /// <inheritdoc />
    public async ValueTask RemoveAsync(string counterId, CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(counterId);
        cancellationToken.ThrowIfCancellationRequested();

        await Database.KeyDeleteAsync(Key(counterId)).ConfigureAwait(false);
    }

    private IDatabase Database => _connection.GetDatabase(_options.Database);

    private RedisKey Key(string counterId) => _options.KeyPrefix + counterId;
}
