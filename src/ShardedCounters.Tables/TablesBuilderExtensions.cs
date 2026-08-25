using Azure.Data.Tables;
using Azure.Identity;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

namespace ShardedCounters.Tables;

/// <summary>Registers the Azure Table Storage backing store.</summary>
public static class TablesBuilderExtensions
{
    /// <summary>
    /// Uses Azure Table Storage for shard records, control records and deduplication.
    /// </summary>
    /// <param name="builder">The sharded counters builder.</param>
    /// <param name="configure">Configures connection and table names.</param>
    public static ShardedCountersBuilder UseAzureTables(
        this ShardedCountersBuilder builder,
        Action<TableShardStoreOptions> configure)
    {
        ArgumentNullException.ThrowIfNull(builder);
        ArgumentNullException.ThrowIfNull(configure);

        builder.Services
            .AddOptions<TableShardStoreOptions>()
            .Configure(configure)
            .ValidateDataAnnotations()
            .Validate(
                o => o.ServiceUri is not null || !string.IsNullOrWhiteSpace(o.ConnectionString),
                "Table Storage needs either a ServiceUri (preferred, with a managed identity) or a ConnectionString.")
            .ValidateOnStart();

        builder.Services.AddSingleton<TableClientFactory>();

        builder.Services.AddSingleton<IShardStore>(sp => new TableShardStore(
            sp.GetRequiredService<TableClientFactory>().Counters,
            sp.GetRequiredService<IOptions<ShardedCounterOptions>>(),
            sp.GetRequiredService<TimeProvider>(),
            sp.GetRequiredService<ILogger<TableShardStore>>()));

        builder.Services.AddSingleton<IIdempotencyStore>(sp => new TableIdempotencyStore(
            sp.GetRequiredService<TableClientFactory>().Idempotency,
            sp.GetRequiredService<TimeProvider>()));

        return builder;
    }
}

/// <summary>
/// Builds and caches the table clients, creating the tables once on first use.
/// </summary>
/// <remarks>
/// Creation is done lazily behind a single gate rather than per call. Issuing a create-if-missing
/// on every operation would double the request count for no benefit, and doing it eagerly in the
/// constructor would make an outage at startup fatal for the whole host.
/// </remarks>
public sealed class TableClientFactory
{
    private readonly TableShardStoreOptions _options;
    private readonly Lazy<TableServiceClient> _service;
    private readonly Lazy<TableClient> _counters;
    private readonly Lazy<TableClient> _idempotency;

    /// <summary>Creates the factory.</summary>
    public TableClientFactory(IOptions<TableShardStoreOptions> options)
    {
        ArgumentNullException.ThrowIfNull(options);

        _options = options.Value;

        _service = new Lazy<TableServiceClient>(CreateServiceClient, LazyThreadSafetyMode.ExecutionAndPublication);
        _counters = new Lazy<TableClient>(() => Open(_options.TableName), LazyThreadSafetyMode.ExecutionAndPublication);
        _idempotency = new Lazy<TableClient>(() => Open(_options.IdempotencyTableName), LazyThreadSafetyMode.ExecutionAndPublication);
    }

    /// <summary>Client for the shard and control record table.</summary>
    public TableClient Counters => _counters.Value;

    /// <summary>Client for the deduplication table.</summary>
    public TableClient Idempotency => _idempotency.Value;

    private TableServiceClient CreateServiceClient() =>
        _options.ServiceUri is { } uri
            ? new TableServiceClient(uri, new DefaultAzureCredential())
            : new TableServiceClient(_options.ConnectionString);

    private TableClient Open(string tableName)
    {
        var client = _service.Value.GetTableClient(tableName);

        if (_options.CreateIfNotExists)
        {
            client.CreateIfNotExists();
        }

        return client;
    }
}
