using System.Threading.RateLimiting;
using Microsoft.AspNetCore.Diagnostics;
using Microsoft.AspNetCore.Diagnostics.HealthChecks;
using Microsoft.AspNetCore.RateLimiting;
using Microsoft.Extensions.Diagnostics.HealthChecks;
using OpenTelemetry;
using OpenTelemetry.Metrics;
using OpenTelemetry.Resources;
using OpenTelemetry.Trace;
using Scalar.AspNetCore;
using ShardedCounters;
using ShardedCounters.Api;
using ShardedCounters.Cosmos;
using ShardedCounters.Redis;
using ShardedCounters.Tables;

var builder = WebApplication.CreateBuilder(args);

// ---------------------------------------------------------------------------
// Sharded counters
// ---------------------------------------------------------------------------

var counters = builder.Services.AddShardedCounters(options =>
    builder.Configuration.GetSection(ShardedCounterOptions.SectionName).Bind(options));

var provider = builder.Configuration.GetValue("ShardedCounters:Provider", "InMemory");

switch (provider.ToLowerInvariant())
{
    case "cosmos":
        counters.UseCosmosDb(o => builder.Configuration.GetSection(CosmosShardStoreOptions.SectionName).Bind(o));
        break;

    case "tables":
        counters.UseAzureTables(o => builder.Configuration.GetSection(TableShardStoreOptions.SectionName).Bind(o));
        break;

    case "inmemory":
        // The default registration already provides an in-memory store. Useful for a smoke test or
        // a demo, but it is process-local: two instances will not agree on any counter.
        break;

    default:
        throw new InvalidOperationException(
            $"Unknown ShardedCounters:Provider '{provider}'. Expected Cosmos, Tables or InMemory.");
}

var redisConfiguration = builder.Configuration["ShardedCounters:Redis:Configuration"];

if (!string.IsNullOrWhiteSpace(redisConfiguration))
{
    counters.UseRedisTotalCache(o => builder.Configuration.GetSection(RedisTotalCacheOptions.SectionName).Bind(o));
}
else
{
    counters.UseInMemoryTotalCache();
}

// ---------------------------------------------------------------------------
// Observability
// ---------------------------------------------------------------------------

builder.Services.AddOpenTelemetry()
    .ConfigureResource(resource => resource.AddService(
        serviceName: builder.Environment.ApplicationName,
        serviceVersion: typeof(Program).Assembly.GetName().Version?.ToString() ?? "1.0.0"))
    .WithMetrics(metrics => metrics
        .AddMeter(CounterTelemetry.MeterName)
        .AddAspNetCoreInstrumentation()
        .AddRuntimeInstrumentation())
    .WithTracing(tracing => tracing
        .AddSource(CounterTelemetry.ActivitySourceName)
        .AddAspNetCoreInstrumentation());

if (!string.IsNullOrWhiteSpace(builder.Configuration["OTEL_EXPORTER_OTLP_ENDPOINT"]))
{
    builder.Services.AddOpenTelemetry().UseOtlpExporter();
}

builder.Services.AddHealthChecks()
    .AddCheck<CounterStoreHealthCheck>("counter-store", tags: ["ready"]);

// ---------------------------------------------------------------------------
// HTTP
// ---------------------------------------------------------------------------

builder.Services.AddProblemDetails();
builder.Services.AddOpenApi();


builder.Services.AddRateLimiter(options =>
{
    options.RejectionStatusCode = StatusCodes.Status429TooManyRequests;

    // Partition by caller so one noisy client cannot consume the whole budget. A counter API is
    // exactly the kind of endpoint a runaway loop hammers.
    options.GlobalLimiter = PartitionedRateLimiter.Create<HttpContext, string>(context =>
        RateLimitPartition.GetTokenBucketLimiter(
            context.Connection.RemoteIpAddress?.ToString() ?? "unknown",
            _ => new TokenBucketRateLimiterOptions
            {
                TokenLimit = builder.Configuration.GetValue("RateLimiting:Burst", 2000),
                TokensPerPeriod = builder.Configuration.GetValue("RateLimiting:RefillPerSecond", 1000),
                ReplenishmentPeriod = TimeSpan.FromSeconds(1),
                QueueLimit = 0,
                AutoReplenishment = true,
            }));
});

var requireAuth = builder.Configuration.GetValue("Authentication:Enabled", false);

if (requireAuth)
{
    builder.Services
        .AddAuthentication()
        .AddJwtBearer(options =>
        {
            options.Authority = builder.Configuration["Authentication:Authority"];
            options.Audience = builder.Configuration["Authentication:Audience"];
        });

    builder.Services.AddAuthorizationBuilder().SetFallbackPolicy(
        new Microsoft.AspNetCore.Authorization.AuthorizationPolicyBuilder()
            .RequireAuthenticatedUser()
            .Build());
}

var app = builder.Build();

app.UseExceptionHandler();
app.UseStatusCodePages();

// Translate the library's typed failures into meaningful HTTP status codes rather than letting
// every one of them surface as an opaque 500.
app.UseExceptionHandler(errorApp => errorApp.Run(async context =>
{
    var error = context.Features.Get<IExceptionHandlerFeature>()?.Error;

    var (status, title) = error switch
    {
        // Carries its own status (400 for a malformed body or an unbindable parameter); reporting
        // that as a 500 would blame the server for the caller's request.
        BadHttpRequestException bad => (bad.StatusCode, "The request could not be read."),
        ShardContentionException => (StatusCodes.Status503ServiceUnavailable, "The counter is too contended to write right now."),
        CounterOverflowException => (StatusCodes.Status409Conflict, "The increment would overflow the counter."),
        ArgumentException => (StatusCodes.Status400BadRequest, "The counter key is not valid."),
        OperationCanceledException => (StatusCodes.Status499ClientClosedRequest, "The request was cancelled."),
        _ => (StatusCodes.Status500InternalServerError, "An unexpected error occurred."),
    };

    context.Response.StatusCode = status;

    await Results.Problem(title: title, statusCode: status, detail: error?.Message)
        .ExecuteAsync(context);
}));

app.UseRateLimiter();

if (requireAuth)
{
    app.UseAuthentication();
    app.UseAuthorization();
}

app.MapOpenApi();

if (app.Environment.IsDevelopment())
{
    app.MapScalarApiReference();
}

app.MapCounterEndpoints();

app.MapHealthChecks("/health/live", new HealthCheckOptions { Predicate = _ => false })
    .AllowAnonymous()
    .DisableRateLimiting();

app.MapHealthChecks("/health/ready", new HealthCheckOptions { Predicate = check => check.Tags.Contains("ready") })
    .AllowAnonymous()
    .DisableRateLimiting();

await app.RunAsync();

/// <summary>Reports whether the backing store is reachable.</summary>
/// <remarks>
/// Reads a counter that is never written, so the probe exercises the real read path — credentials,
/// networking, container existence — without creating anything or perturbing real data.
/// </remarks>
internal sealed class CounterStoreHealthCheck(IShardedCounterClient client) : IHealthCheck
{
    private static readonly CounterKey Probe = CounterKey.Create("healthcheck", "probe");

    public async Task<HealthCheckResult> CheckHealthAsync(
        HealthCheckContext context,
        CancellationToken cancellationToken = default)
    {
        try
        {
            await client.GetAsync(Probe, ReadConsistency.Fresh, cancellationToken);
            return HealthCheckResult.Healthy("The counter store is reachable.");
        }
        catch (Exception ex)
        {
            return HealthCheckResult.Unhealthy("The counter store is unreachable.", ex);
        }
    }
}

/// <summary>Exposed so integration tests can host the API with <c>WebApplicationFactory</c>.</summary>
public partial class Program;
