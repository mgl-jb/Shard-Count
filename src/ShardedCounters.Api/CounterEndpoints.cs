using System.Globalization;
using Microsoft.AspNetCore.Http.HttpResults;
using Microsoft.AspNetCore.Mvc;

namespace ShardedCounters.Api;

/// <summary>Maps the counter HTTP surface.</summary>
public static class CounterEndpoints
{
    /// <summary>Conventional header carrying a deduplication key.</summary>
    public const string IdempotencyHeader = "Idempotency-Key";

    /// <summary>Maps every counter route under <c>/api/v1</c>.</summary>
    public static IEndpointRouteBuilder MapCounterEndpoints(this IEndpointRouteBuilder app)
    {
        ArgumentNullException.ThrowIfNull(app);

        var group = app.MapGroup("/api/v1/counters").WithTags("Counters");

        group.MapPost("/{ns}/{name}/increment", IncrementAsync)
            .WithName("IncrementCounter")
            .WithSummary("Adds a delta to a counter.")
            .WithDescription(
                "Routes the delta to one shard. Supply an Idempotency-Key header to make a retry " +
                "safe; the key is honoured for a bounded retention window and forces the write " +
                "through even when write-behind is enabled.");

        group.MapPost("/{ns}/{name}/decrement", DecrementAsync)
            .WithName("DecrementCounter")
            .WithSummary("Subtracts a delta from a counter.");

        group.MapGet("/{ns}/{name}", GetAsync)
            .WithName("GetCounter")
            .WithSummary("Reads a counter total.")
            .WithDescription(
                "A cached read may lag by up to the configured cache TTL. Pass consistency=fresh " +
                "to aggregate the shards directly, which is still a point-in-time snapshot under " +
                "concurrent writes.");

        group.MapGet("/{ns}/{name}/shards", GetShardsAsync)
            .WithName("GetCounterShards")
            .WithSummary("Reports per-shard values and load skew.")
            .WithDescription("Diagnostics. A skew well above 1 means writes are concentrating rather than spreading.");

        group.MapGet("/{ns}/{name}/range", GetRangeAsync)
            .WithName("GetCounterRange")
            .WithSummary("Reads per-bucket totals over a time window.");

        group.MapDelete("/{ns}/{name}", ResetAsync)
            .WithName("ResetCounter")
            .WithSummary("Resets a counter to zero.")
            .WithDescription(
                "Advances the counter's epoch rather than deleting shard records, so the reset is " +
                "immediate, free of races against in-flight writers, and independent of shard count.");

        app.MapPost("/api/v1/counters:batch-increment", BatchIncrementAsync)
            .WithTags("Counters")
            .WithName("BatchIncrementCounters")
            .WithSummary("Applies many increments in one call.");

        app.MapPost("/api/v1/counters:batch-get", BatchGetAsync)
            .WithTags("Counters")
            .WithName("BatchGetCounters")
            .WithSummary("Reads many counter totals in one call.");

        return app;
    }

    private static async Task<Results<Ok<IncrementResponse>, ValidationProblem>> IncrementAsync(
        string ns,
        string name,
        IncrementRequest request,
        HttpContext context,
        IShardedCounterClient client,
        CancellationToken cancellationToken) =>
        await ApplyAsync(ns, name, request, request.Delta, context, client, cancellationToken);

    private static async Task<Results<Ok<IncrementResponse>, ValidationProblem>> DecrementAsync(
        string ns,
        string name,
        IncrementRequest request,
        HttpContext context,
        IShardedCounterClient client,
        CancellationToken cancellationToken) =>
        // Negating here means a caller cannot accidentally increment via the decrement route by
        // passing a negative delta.
        await ApplyAsync(ns, name, request, -Math.Abs(request.Delta), context, client, cancellationToken);

    private static async Task<Results<Ok<IncrementResponse>, ValidationProblem>> ApplyAsync(
        string ns,
        string name,
        IncrementRequest request,
        long delta,
        HttpContext context,
        IShardedCounterClient client,
        CancellationToken cancellationToken)
    {
        if (!TryBuildKey(ns, name, out var key, out var problem))
        {
            return problem;
        }

        // The header is the conventional carrier, so it wins over the body when both are supplied.
        var idempotencyKey = context.Request.Headers.TryGetValue(IdempotencyHeader, out var header)
            ? header.ToString()
            : request.IdempotencyKey;

        var result = await client.IncrementAsync(
            key,
            delta,
            new IncrementOptions
            {
                IdempotencyKey = string.IsNullOrWhiteSpace(idempotencyKey) ? null : idempotencyKey,
                AffinityKey = request.AffinityKey,
                BucketAt = request.BucketAt,
            },
            cancellationToken);

        return TypedResults.Ok(new IncrementResponse(
            result.Key.Namespace,
            result.Key.Name,
            result.Key.Bucket,
            result.Delta,
            result.Shard,
            result.Applied,
            result.Deduplicated,
            result.Buffered));
    }

    private static async Task<Results<Ok<TotalResponse>, ValidationProblem>> GetAsync(
        string ns,
        string name,
        IShardedCounterClient client,
        CancellationToken cancellationToken,
        [FromQuery] string? consistency = null)
    {
        if (!TryBuildKey(ns, name, out var key, out var problem))
        {
            return problem;
        }

        // Bound as a string and parsed here on purpose. Minimal APIs bind enums case-sensitively,
        // so "?consistency=fresh" would fail to bind while "Fresh" succeeded — a trap for callers
        // and an unhelpful error when they hit it.
        if (!TryParseEnum(consistency, ReadConsistency.Cached, out ReadConsistency parsed))
        {
            return Invalid(nameof(consistency), $"'{consistency}' is not a valid consistency. Use cached or fresh.");
        }

        var total = await client.GetAsync(key, parsed, cancellationToken);

        return TypedResults.Ok(new TotalResponse(
            total.Key.Namespace,
            total.Key.Name,
            total.Key.Bucket,
            total.Value,
            total.ShardCount,
            total.AsOf,
            total.Source.ToString()));
    }

    private static async Task<Results<Ok<ShardsResponse>, ValidationProblem>> GetShardsAsync(
        string ns,
        string name,
        IShardedCounterClient client,
        CancellationToken cancellationToken)
    {
        if (!TryBuildKey(ns, name, out var key, out var problem))
        {
            return problem;
        }

        var shards = await client.GetShardsAsync(key, cancellationToken);
        var metadata = await client.GetMetadataAsync(key.Family, cancellationToken);
        var total = shards.Sum(s => s.Value);

        return TypedResults.Ok(new ShardsResponse(
            key.Namespace,
            key.Name,
            metadata.ShardCount,
            metadata.Epoch,
            total,
            CalculateSkew(shards),
            shards.Select(s => new ShardEntry(s.Shard, s.Value, s.UpdatedAt)).ToList()));
    }

    private static async Task<Results<Ok<RangeResponse>, ValidationProblem, BadRequest<string>>> GetRangeAsync(
        string ns,
        string name,
        IShardedCounterClient client,
        CancellationToken cancellationToken,
        [FromQuery] DateTimeOffset from,
        [FromQuery] DateTimeOffset to,
        [FromQuery] string? grain = null)
    {
        if (!TryBuildKey(ns, name, out var key, out var problem))
        {
            return problem;
        }

        if (!TryParseEnum(grain, TimeGrain.Hour, out TimeGrain parsedGrain))
        {
            return Invalid(nameof(grain), $"'{grain}' is not a valid grain. Use minute, hour, day or month.");
        }

        if (parsedGrain == TimeGrain.None)
        {
            return TypedResults.BadRequest("A range read needs a bucketed grain: minute, hour, day or month.");
        }

        if (to <= from)
        {
            return TypedResults.BadRequest("The range end must be after its start.");
        }

        var range = await client.GetRangeAsync(key.Family, parsedGrain, from, to, cancellationToken);

        return TypedResults.Ok(new RangeResponse(
            key.Namespace,
            key.Name,
            parsedGrain.ToString(),
            from,
            to,
            range.Total,
            range.Buckets.Select(b => new BucketEntry(b.Bucket, b.Start, b.Value)).ToList()));
    }

    private static async Task<Results<NoContent, ValidationProblem>> ResetAsync(
        string ns,
        string name,
        IShardedCounterClient client,
        CancellationToken cancellationToken)
    {
        if (!TryBuildKey(ns, name, out var key, out var problem))
        {
            return problem;
        }

        await client.ResetAsync(key.Family, cancellationToken);
        return TypedResults.NoContent();
    }

    private static async Task<Results<Ok<IReadOnlyList<IncrementResponse>>, ValidationProblem>> BatchIncrementAsync(
        BatchIncrementRequest request,
        IShardedCounterClient client,
        CancellationToken cancellationToken)
    {
        var increments = new List<CounterIncrement>(request.Increments.Count);

        foreach (var entry in request.Increments)
        {
            if (!TryBuildKey(entry.Namespace, entry.Name, out var key, out var problem))
            {
                return problem;
            }

            increments.Add(new CounterIncrement(key, entry.Delta, entry.AffinityKey));
        }

        var results = await client.IncrementBatchAsync(increments, cancellationToken: cancellationToken);

        IReadOnlyList<IncrementResponse> response = results
            .Select(r => new IncrementResponse(
                r.Key.Namespace, r.Key.Name, r.Key.Bucket, r.Delta, r.Shard, r.Applied, r.Deduplicated, r.Buffered))
            .ToList();

        return TypedResults.Ok(response);
    }

    private static async Task<Results<Ok<IReadOnlyList<TotalResponse>>, ValidationProblem>> BatchGetAsync(
        BatchGetRequest request,
        IShardedCounterClient client,
        CancellationToken cancellationToken)
    {
        var keys = new List<CounterKey>(request.Counters.Count);

        foreach (var reference in request.Counters)
        {
            if (!TryBuildKey(reference.Namespace, reference.Name, out var key, out var problem))
            {
                return problem;
            }

            keys.Add(key);
        }

        var totals = await client.GetBatchAsync(keys, request.Consistency, cancellationToken);

        IReadOnlyList<TotalResponse> response = totals
            .Select(t => new TotalResponse(
                t.Key.Namespace, t.Key.Name, t.Key.Bucket, t.Value, t.ShardCount, t.AsOf, t.Source.ToString()))
            .ToList();

        return TypedResults.Ok(response);
    }

    /// <summary>
    /// Parses an optional enum query value case-insensitively, falling back to a default when absent.
    /// </summary>
    private static bool TryParseEnum<T>(string? value, T fallback, out T parsed)
        where T : struct, Enum
    {
        if (string.IsNullOrWhiteSpace(value))
        {
            parsed = fallback;
            return true;
        }

        return Enum.TryParse(value, ignoreCase: true, out parsed) && Enum.IsDefined(parsed);
    }

    private static ValidationProblem Invalid(string field, string message) =>
        TypedResults.ValidationProblem(new Dictionary<string, string[]> { [field] = [message] });

    /// <summary>
    /// Validates a counter key from route or body input.
    /// </summary>
    /// <remarks>
    /// Key construction rejects characters that Cosmos and Table Storage reserve. Surfacing that as
    /// a 400 with the offending field named is far more useful to a caller than letting it reach
    /// the storage service and come back as an opaque failure.
    /// </remarks>
    private static bool TryBuildKey(
        string ns,
        string name,
        out CounterKey key,
        out ValidationProblem problem)
    {
        try
        {
            key = CounterKey.Create(ns, name);
            problem = null!;
            return true;
        }
        catch (ArgumentException ex)
        {
            key = null!;
            problem = TypedResults.ValidationProblem(new Dictionary<string, string[]>
            {
                [ex.ParamName ?? "counter"] = [ex.Message],
            });

            return false;
        }
    }

    /// <summary>
    /// Largest shard value relative to the mean. One means perfectly even; large values mean the
    /// writes are piling onto a few shards and the counter is not really spread at all.
    /// </summary>
    private static double CalculateSkew(IReadOnlyList<ShardValue> shards)
    {
        if (shards.Count == 0)
        {
            return 1;
        }

        var magnitudes = shards.Select(s => Math.Abs(s.Value)).ToList();
        var mean = magnitudes.Average();

        return mean == 0
            ? 1
            : Math.Round(magnitudes.Max() / mean, 3, MidpointRounding.AwayFromZero);
    }
}

/// <summary>Culture-invariant helpers shared by the endpoints.</summary>
internal static class Formatting
{
    internal static string ToInvariant(this long value) => value.ToString(CultureInfo.InvariantCulture);
}
