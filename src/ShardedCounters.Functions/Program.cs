using Microsoft.Azure.Functions.Worker;
using Microsoft.Azure.Functions.Worker.Builder;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using ShardedCounters;
using ShardedCounters.Cosmos;
using ShardedCounters.Functions;
using ShardedCounters.Redis;
using ShardedCounters.Tables;

var builder = FunctionsApplication.CreateBuilder(args);

builder.ConfigureFunctionsWebApplication();

var counters = builder.Services.AddShardedCounters(options =>
{
    builder.Configuration.GetSection(ShardedCounterOptions.SectionName).Bind(options);

    // A Functions host scales out and in constantly, so instances are short-lived and their
    // identities churn. Instance affinity assumes a stable process that owns a shard for a while;
    // random selection is the right default here (ADR-0004).
    if (builder.Configuration["ShardedCounters:SelectionStrategy"] is null)
    {
        options.SelectionStrategy = ShardSelectionStrategy.Random;
    }

    // Write-behind is deliberately not defaulted on. A consumption-plan worker can be reclaimed
    // without a graceful shutdown, and buffered deltas would go with it (ADR-0008).
});

var provider = builder.Configuration.GetValue("ShardedCounters:Provider", "Tables");

switch (provider.ToLowerInvariant())
{
    case "cosmos":
        counters.UseCosmosDb(o => builder.Configuration.GetSection(CosmosShardStoreOptions.SectionName).Bind(o));
        break;

    case "tables":
        counters.UseAzureTables(o => builder.Configuration.GetSection(TableShardStoreOptions.SectionName).Bind(o));
        break;

    case "inmemory":
        // Process-local, so every worker instance would keep its own totals. Smoke tests only.
        break;

    default:
        throw new InvalidOperationException(
            $"Unknown ShardedCounters:Provider '{provider}'. Expected Cosmos, Tables or InMemory.");
}

if (!string.IsNullOrWhiteSpace(builder.Configuration["ShardedCounters:Redis:Configuration"]))
{
    counters.UseRedisTotalCache(o => builder.Configuration.GetSection(RedisTotalCacheOptions.SectionName).Bind(o));
}

builder.Services.AddOptions<MaintenanceOptions>()
    .Bind(builder.Configuration.GetSection(MaintenanceOptions.SectionName))
    .ValidateDataAnnotations()
    .ValidateOnStart();

builder.Services.AddApplicationInsightsTelemetryWorkerService();
builder.Services.ConfigureFunctionsApplicationInsights();

await builder.Build().RunAsync();
