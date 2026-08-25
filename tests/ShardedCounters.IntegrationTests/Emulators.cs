using System.Net.Sockets;
using Azure.Data.Tables;
using Microsoft.Azure.Cosmos;
using StackExchange.Redis;

namespace ShardedCounters.IntegrationTests;

/// <summary>
/// Discovers which local emulators are reachable.
/// </summary>
/// <remarks>
/// Integration tests skip rather than fail when their dependency is absent. A suite that goes red
/// because a developer does not happen to have the Cosmos emulator running teaches people to
/// ignore red, which costs far more than the coverage gained.
/// </remarks>
public static class Emulators
{
    /// <summary>Well-known Azurite development account credentials.</summary>
    public const string AzuriteConnectionString =
        "DefaultEndpointsProtocol=http;AccountName=devstoreaccount1;" +
        "AccountKey=Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw==;" +
        "TableEndpoint=http://127.0.0.1:10002/devstoreaccount1;";

    /// <summary>
    /// Well-known Cosmos DB emulator endpoint and key.
    /// </summary>
    /// <remarks>
    /// The Linux "vnext" emulator serves plain HTTP on 8081, unlike the older Windows emulator that
    /// terminated TLS with a self-signed certificate. Pointing at https here fails to connect
    /// rather than failing certificate validation, which is a confusing way to discover the change.
    /// </remarks>
    public const string CosmosConnectionString =
        "AccountEndpoint=http://127.0.0.1:8081/;" +
        "AccountKey=C2y6yDjf5/R+ob0N8A7Cgv30VRDJIWEHLM+4QDU5DE2nQ9nDuVTqobD4b8mGGyPMbIZnqyMsEcaGQy67XIw/Jw==;";

    /// <summary>Local Redis endpoint.</summary>
    public const string RedisConfiguration = "127.0.0.1:6379";

    private static readonly Lazy<bool> AzuriteProbe = new(() => CanConnect("127.0.0.1", 10002));
    private static readonly Lazy<bool> RedisProbe = new(() => CanConnect("127.0.0.1", 6379));
    private static readonly Lazy<bool> CosmosProbe = new(() => CanConnect("127.0.0.1", 8081));

    /// <summary>Whether the Azurite table service is reachable.</summary>
    public static bool AzuriteAvailable => AzuriteProbe.Value;

    /// <summary>Whether a local Redis is reachable.</summary>
    public static bool RedisAvailable => RedisProbe.Value;

    /// <summary>Whether the Cosmos DB emulator is reachable.</summary>
    public static bool CosmosAvailable => CosmosProbe.Value;

    /// <summary>Message shown on a skipped test, naming how to provide the missing dependency.</summary>
    public const string AzuriteSkip = "Azurite table service is not running on 127.0.0.1:10002 (npm i -g azurite; azurite-table).";

    /// <summary>Message shown on a skipped Redis test.</summary>
    public const string RedisSkip = "Redis is not running on 127.0.0.1:6379 (redis-server --daemonize yes).";

    /// <summary>Message shown on a skipped Cosmos test.</summary>
    public const string CosmosSkip = "The Cosmos DB emulator is not running on 127.0.0.1:8081 (needs Docker).";

    /// <summary>Opens a table client against Azurite and ensures the table exists.</summary>
    public static TableClient OpenTable(string tableName)
    {
        var client = new TableServiceClient(AzuriteConnectionString).GetTableClient(tableName);
        client.CreateIfNotExists();
        return client;
    }

    /// <summary>Opens a Redis connection.</summary>
    public static IConnectionMultiplexer OpenRedis()
    {
        var configuration = ConfigurationOptions.Parse(RedisConfiguration);
        configuration.AbortOnConnectFail = false;
        return ConnectionMultiplexer.Connect(configuration);
    }

    /// <summary>Opens a Cosmos client against the local emulator.</summary>
    public static CosmosClient OpenCosmos() =>
        new(
            CosmosConnectionString,
            new CosmosClientOptions
            {
                // Gateway mode is required: the emulator does not offer direct-mode replicas.
                ConnectionMode = ConnectionMode.Gateway,
                ServerCertificateCustomValidationCallback = (_, _, _) => true,
                LimitToEndpoint = true,
                UseSystemTextJsonSerializerWithOptions = new System.Text.Json.JsonSerializerOptions(),
            });

    private static bool CanConnect(string host, int port)
    {
        try
        {
            using var client = new TcpClient();
            return client.ConnectAsync(host, port).Wait(TimeSpan.FromSeconds(3)) && client.Connected;
        }
        catch
        {
            return false;
        }
    }
}
