using Azure.Identity;
using Microsoft.Azure.Cosmos;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

namespace ShardedCounters.Cosmos;

/// <summary>Registers the Azure Cosmos DB backing store.</summary>
public static class CosmosBuilderExtensions
{
    /// <summary>
    /// Uses Cosmos DB for shard records, control records and deduplication.
    /// </summary>
    /// <param name="builder">The sharded counters builder.</param>
    /// <param name="configure">Configures connection, naming and provisioning.</param>
    public static ShardedCountersBuilder UseCosmosDb(
        this ShardedCountersBuilder builder,
        Action<CosmosShardStoreOptions> configure)
    {
        ArgumentNullException.ThrowIfNull(builder);
        ArgumentNullException.ThrowIfNull(configure);

        builder.Services
            .AddOptions<CosmosShardStoreOptions>()
            .Configure(configure)
            .ValidateDataAnnotations()
            .Validate(
                o => o.AccountEndpoint is not null || !string.IsNullOrWhiteSpace(o.ConnectionString),
                "Cosmos DB needs either an AccountEndpoint (preferred, with a managed identity) or a ConnectionString.")
            .ValidateOnStart();

        builder.Services.AddSingleton<CosmosContainerFactory>();

        builder.Services.AddSingleton<IShardStore>(sp => new CosmosShardStore(
            sp.GetRequiredService<CosmosContainerFactory>().Counters,
            sp.GetRequiredService<IOptions<ShardedCounterOptions>>(),
            sp.GetRequiredService<CounterTelemetry>(),
            sp.GetRequiredService<TimeProvider>(),
            sp.GetRequiredService<ILogger<CosmosShardStore>>()));

        builder.Services.AddSingleton<IIdempotencyStore>(sp => new CosmosIdempotencyStore(
            sp.GetRequiredService<CosmosContainerFactory>().Idempotency,
            sp.GetRequiredService<TimeProvider>()));

        return builder;
    }
}

/// <summary>
/// Owns the <see cref="CosmosClient"/> and resolves containers, provisioning them once on first use.
/// </summary>
/// <remarks>
/// The client is a singleton because it maintains connection pools and a routing map; creating one
/// per operation is the classic way to make a Cosmos application slow.
/// </remarks>
public sealed class CosmosContainerFactory : IDisposable
{
    private readonly CosmosShardStoreOptions _options;
    private readonly Lazy<CosmosClient> _client;
    private readonly Lazy<Container> _counters;
    private readonly Lazy<Container> _idempotency;

    /// <summary>Creates the factory.</summary>
    public CosmosContainerFactory(IOptions<CosmosShardStoreOptions> options)
    {
        ArgumentNullException.ThrowIfNull(options);

        _options = options.Value;

        _client = new Lazy<CosmosClient>(CreateClient, LazyThreadSafetyMode.ExecutionAndPublication);
        _counters = new Lazy<Container>(
            () => Provision(_options.ContainerName, "/pk", defaultTimeToLive: -1),
            LazyThreadSafetyMode.ExecutionAndPublication);
        _idempotency = new Lazy<Container>(
            () => Provision(_options.IdempotencyContainerName, "/pk", defaultTimeToLive: -1),
            LazyThreadSafetyMode.ExecutionAndPublication);
    }

    /// <summary>Container holding shard and control records.</summary>
    public Container Counters => _counters.Value;

    /// <summary>Container holding deduplication records.</summary>
    public Container Idempotency => _idempotency.Value;

    /// <summary>The underlying client, exposed for health checks and diagnostics.</summary>
    public CosmosClient Client => _client.Value;

    /// <inheritdoc />
    public void Dispose()
    {
        if (_client.IsValueCreated)
        {
            _client.Value.Dispose();
        }
    }

    private CosmosClient CreateClient()
    {
        var clientOptions = new CosmosClientOptions
        {
            AllowBulkExecution = _options.AllowBulkExecution,
            MaxRetryAttemptsOnRateLimitedRequests = _options.MaxRetryAttemptsOnRateLimited,
            MaxRetryWaitTimeOnRateLimitedRequests = _options.MaxRetryWaitOnRateLimited,
            // System.Text.Json keeps the document contract driven by the attributes on the record
            // types rather than by Newtonsoft's defaults.
            UseSystemTextJsonSerializerWithOptions = new System.Text.Json.JsonSerializerOptions(),
        };

        if (_options.AllowEmulatorCertificate)
        {
            clientOptions.ServerCertificateCustomValidationCallback = (_, _, _) => true;
        }

        return _options.AccountEndpoint is { } endpoint
            ? new CosmosClient(endpoint.ToString(), new DefaultAzureCredential(), clientOptions)
            : new CosmosClient(_options.ConnectionString, clientOptions);
    }

    private Container Provision(string containerName, string partitionKeyPath, int defaultTimeToLive)
    {
        if (!_options.CreateIfNotExists)
        {
            return _client.Value.GetContainer(_options.DatabaseName, containerName);
        }

        var database = _client.Value
            .CreateDatabaseIfNotExistsAsync(_options.DatabaseName)
            .GetAwaiter()
            .GetResult()
            .Database;

        var properties = new ContainerProperties(containerName, partitionKeyPath)
        {
            // -1 enables per-item TTL without expiring anything by default, so only documents that
            // carry an explicit ttl are ever removed (ADR-0010).
            DefaultTimeToLive = defaultTimeToLive,
        };

        var throughput = _options.AutoscaleMaxThroughput is { } max
            ? ThroughputProperties.CreateAutoscaleThroughput(max)
            : null;

        return database
            .CreateContainerIfNotExistsAsync(properties, throughput)
            .GetAwaiter()
            .GetResult()
            .Container;
    }
}
