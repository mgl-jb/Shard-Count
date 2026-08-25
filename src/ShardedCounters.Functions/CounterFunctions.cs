using System.Net;
using System.Text.Json;
using System.Text.Json.Serialization;
using Microsoft.Azure.Functions.Worker;
using Microsoft.Azure.Functions.Worker.Http;
using Microsoft.Extensions.Logging;

namespace ShardedCounters.Functions;

/// <summary>
/// HTTP-triggered counter operations, for callers that want the serverless surface rather than the
/// always-on API host.
/// </summary>
public sealed class CounterFunctions
{
    private static readonly JsonSerializerOptions Json = new(JsonSerializerDefaults.Web)
    {
        Converters = { new JsonStringEnumConverter() },
    };

    private readonly IShardedCounterClient _client;
    private readonly ILogger<CounterFunctions> _logger;

    /// <summary>Creates the function class.</summary>
    public CounterFunctions(IShardedCounterClient client, ILogger<CounterFunctions> logger)
    {
        ArgumentNullException.ThrowIfNull(client);
        ArgumentNullException.ThrowIfNull(logger);

        _client = client;
        _logger = logger;
    }

    /// <summary>Adds a delta to a counter.</summary>
    [Function("Increment")]
    public async Task<HttpResponseData> IncrementAsync(
        [HttpTrigger(AuthorizationLevel.Function, "post", Route = "v1/counters/{ns}/{name}/increment")]
        HttpRequestData request,
        string ns,
        string name,
        CancellationToken cancellationToken)
    {
        CounterKey key;

        try
        {
            key = CounterKey.Create(ns, name);
        }
        catch (ArgumentException ex)
        {
            return await Problem(request, HttpStatusCode.BadRequest, ex.Message, cancellationToken);
        }

        var body = await ReadAsync<IncrementBody>(request, cancellationToken) ?? new IncrementBody();

        // The header is the conventional carrier for a deduplication key, so it wins over the body.
        var idempotencyKey = request.Headers.TryGetValues("Idempotency-Key", out var values)
            ? values.FirstOrDefault()
            : body.IdempotencyKey;

        try
        {
            var result = await _client.IncrementAsync(
                key,
                body.Delta,
                new IncrementOptions
                {
                    IdempotencyKey = string.IsNullOrWhiteSpace(idempotencyKey) ? null : idempotencyKey,
                    AffinityKey = body.AffinityKey,
                    BucketAt = body.BucketAt,
                },
                cancellationToken);

            return await Ok(
                request,
                new
                {
                    result.Key.Namespace,
                    result.Key.Name,
                    result.Key.Bucket,
                    result.Delta,
                    result.Shard,
                    result.Applied,
                    result.Deduplicated,
                    result.Buffered,
                },
                cancellationToken);
        }
        catch (ShardContentionException ex)
        {
            return await Problem(request, HttpStatusCode.ServiceUnavailable, ex.Message, cancellationToken);
        }
        catch (CounterOverflowException ex)
        {
            return await Problem(request, HttpStatusCode.Conflict, ex.Message, cancellationToken);
        }
    }

    /// <summary>Reads a counter total.</summary>
    [Function("GetCounter")]
    public async Task<HttpResponseData> GetAsync(
        [HttpTrigger(AuthorizationLevel.Function, "get", Route = "v1/counters/{ns}/{name}")]
        HttpRequestData request,
        string ns,
        string name,
        CancellationToken cancellationToken)
    {
        CounterKey key;

        try
        {
            key = CounterKey.Create(ns, name);
        }
        catch (ArgumentException ex)
        {
            return await Problem(request, HttpStatusCode.BadRequest, ex.Message, cancellationToken);
        }

        var raw = System.Web.HttpUtility.ParseQueryString(request.Url.Query)["consistency"];
        var consistency = ReadConsistency.Cached;

        // Parsed case-insensitively so ?consistency=fresh works, matching the API host. A value the
        // caller got wrong is their error, so it comes back as a 400 rather than an unhandled 500.
        if (!string.IsNullOrWhiteSpace(raw) &&
            (!Enum.TryParse(raw, ignoreCase: true, out consistency) || !Enum.IsDefined(consistency)))
        {
            return await Problem(
                request,
                HttpStatusCode.BadRequest,
                $"'{raw}' is not a valid consistency. Use cached or fresh.",
                cancellationToken);
        }

        var total = await _client.GetAsync(key, consistency, cancellationToken);

        return await Ok(
            request,
            new
            {
                total.Key.Namespace,
                total.Key.Name,
                total.Key.Bucket,
                total.Value,
                total.ShardCount,
                total.AsOf,
                Source = total.Source.ToString(),
            },
            cancellationToken);
    }

    /// <summary>Reports per-shard values for one counter.</summary>
    [Function("GetCounterShards")]
    public async Task<HttpResponseData> GetShardsAsync(
        [HttpTrigger(AuthorizationLevel.Function, "get", Route = "v1/counters/{ns}/{name}/shards")]
        HttpRequestData request,
        string ns,
        string name,
        CancellationToken cancellationToken)
    {
        var key = CounterKey.Create(ns, name);
        var shards = await _client.GetShardsAsync(key, cancellationToken);
        var metadata = await _client.GetMetadataAsync(key.Family, cancellationToken);

        return await Ok(
            request,
            new
            {
                key.Namespace,
                key.Name,
                metadata.ShardCount,
                metadata.Epoch,
                Total = shards.Sum(s => s.Value),
                Shards = shards.Select(s => new { s.Shard, s.Value, s.UpdatedAt }),
            },
            cancellationToken);
    }

    /// <summary>Resets a counter by advancing its epoch.</summary>
    [Function("ResetCounter")]
    public async Task<HttpResponseData> ResetAsync(
        [HttpTrigger(AuthorizationLevel.Function, "delete", Route = "v1/counters/{ns}/{name}")]
        HttpRequestData request,
        string ns,
        string name,
        CancellationToken cancellationToken)
    {
        var key = CounterKey.Create(ns, name);
        await _client.ResetAsync(key.Family, cancellationToken);

        _logger.LogInformation("Reset counter {CounterId}.", key.Family.CounterId);

        return request.CreateResponse(HttpStatusCode.NoContent);
    }

    private static async Task<T?> ReadAsync<T>(HttpRequestData request, CancellationToken cancellationToken)
        where T : class
    {
        if (request.Body is null || request.Body.Length == 0)
        {
            return null;
        }

        return await JsonSerializer.DeserializeAsync<T>(request.Body, Json, cancellationToken);
    }

    private static Task<HttpResponseData> Ok<T>(
        HttpRequestData request,
        T payload,
        CancellationToken cancellationToken) =>
        WriteJsonAsync(request, HttpStatusCode.OK, payload, cancellationToken);

    private static Task<HttpResponseData> Problem(
        HttpRequestData request,
        HttpStatusCode status,
        string detail,
        CancellationToken cancellationToken) =>
        WriteJsonAsync(request, status, new { status = (int)status, detail }, cancellationToken);

    /// <summary>
    /// Serialises with this class's own options rather than the worker's configured serializer, so
    /// the responses match the API host's contract exactly — string enums, web naming — instead of
    /// depending on how the host happens to be configured.
    /// </summary>
    private static async Task<HttpResponseData> WriteJsonAsync<T>(
        HttpRequestData request,
        HttpStatusCode status,
        T payload,
        CancellationToken cancellationToken)
    {
        var response = request.CreateResponse(status);
        response.Headers.Add("Content-Type", "application/json; charset=utf-8");

        await response.WriteStringAsync(JsonSerializer.Serialize(payload, Json), cancellationToken);

        // WriteStringAsync can reset the status to 200, so it is reapplied afterwards.
        response.StatusCode = status;
        return response;
    }

    /// <summary>Request body for an increment.</summary>
    private sealed record IncrementBody
    {
        public long Delta { get; init; } = 1;

        public string? IdempotencyKey { get; init; }

        public string? AffinityKey { get; init; }

        public DateTimeOffset? BucketAt { get; init; }
    }
}
