using System.CommandLine;
using System.Diagnostics;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using ShardedCounters;
using ShardedCounters.LoadTest;
using ShardedCounters.Tables;

// Demonstrates the problem sharded counters exist to solve: many writers hammering one logical
// counter. Run the same workload at different shard counts and the contention cost is visible
// directly in throughput and conflict counts.

var storeOption = new Option<string>("--store")
{
    Description = "Backing store: memory or tables.",
    DefaultValueFactory = _ => "memory",
};

var writersOption = new Option<int>("--writers")
{
    Description = "Concurrent writer tasks.",
    DefaultValueFactory = _ => 32,
};

var perWriterOption = new Option<int>("--per-writer")
{
    Description = "Increments issued by each writer.",
    DefaultValueFactory = _ => 250,
};

var shardCountsOption = new Option<int[]>("--shards")
{
    Description = "Shard counts to compare.",
    DefaultValueFactory = _ => [1, 4, 32],
    AllowMultipleArgumentsPerToken = true,
};

var writeBehindOption = new Option<bool>("--include-write-behind")
{
    Description = "Also run the widest shard count with write-behind coalescing enabled.",
    DefaultValueFactory = _ => true,
};

var connectionOption = new Option<string>("--connection")
{
    Description = "Table Storage connection string. Defaults to the local Azurite account.",
    DefaultValueFactory = _ =>
        "DefaultEndpointsProtocol=http;AccountName=devstoreaccount1;" +
        "AccountKey=Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw==;" +
        "TableEndpoint=http://127.0.0.1:10002/devstoreaccount1;",
};

var root = new RootCommand("Sharded counter load test: measures the cost of write contention.")
{
    storeOption,
    writersOption,
    perWriterOption,
    shardCountsOption,
    writeBehindOption,
    connectionOption,
};

root.SetAction(async parseResult =>
{
    var store = parseResult.GetValue(storeOption)!;
    var writers = parseResult.GetValue(writersOption);
    var perWriter = parseResult.GetValue(perWriterOption);
    var shardCounts = parseResult.GetValue(shardCountsOption)!;
    var includeWriteBehind = parseResult.GetValue(writeBehindOption);
    var connection = parseResult.GetValue(connectionOption)!;

    var expected = (long)writers * perWriter;

    Console.WriteLine($"Store            : {store}");
    Console.WriteLine($"Writers          : {writers}");
    Console.WriteLine($"Per writer       : {perWriter:N0}");
    Console.WriteLine($"Expected total   : {expected:N0}");
    Console.WriteLine();

    var results = new List<RunResult>();

    foreach (var shards in shardCounts)
    {
        results.Add(await Runner.RunAsync(
            store, connection, shards, writers, perWriter, Durability.Immediate));
    }

    if (includeWriteBehind && shardCounts.Length > 0)
    {
        results.Add(await Runner.RunAsync(
            store, connection, shardCounts.Max(), writers, perWriter, Durability.WriteBehind));
    }

    Report.Print(results, expected);
    return 0;
});

return await root.Parse(args).InvokeAsync();

namespace ShardedCounters.LoadTest
{
    /// <summary>Outcome of one measured run.</summary>
    /// <param name="Label">How the run was configured.</param>
    /// <param name="ShardCount">Shard count used.</param>
    /// <param name="Durability">Whether increments were written through or coalesced.</param>
    /// <param name="Elapsed">Wall time for the whole workload, including the final flush.</param>
    /// <param name="Total">Total the counter reported afterwards.</param>
    /// <param name="Conflicts">Write conflicts observed, as reported by the shed counter.</param>
    /// <param name="Failures">Increments that failed outright.</param>
    internal sealed record RunResult(
        string Label,
        int ShardCount,
        Durability Durability,
        TimeSpan Elapsed,
        long Total,
        long Conflicts,
        long Failures)
    {
        internal double PerSecond => Elapsed.TotalSeconds <= 0 ? 0 : Total / Elapsed.TotalSeconds;
    }

    internal static class Runner
    {
        internal static async Task<RunResult> RunAsync(
            string store,
            string connection,
            int shardCount,
            int writers,
            int perWriter,
            Durability durability)
        {
            var label = durability == Durability.WriteBehind
                ? $"{shardCount} shards + write-behind"
                : $"{shardCount} shards";

            Console.WriteLine($"Running {label} ...");

            var builder = Host.CreateApplicationBuilder();
            builder.Logging.ClearProviders();

            var counters = builder.Services.AddShardedCounters(options =>
            {
                options.InitialShardCount = shardCount;
                options.MaxShardCount = shardCount;
                options.Durability = durability;

                // Adaptive growth is switched off so each run measures the shard count named on the
                // line, not one the library quietly widened partway through.
                options.EnableAdaptiveSharding = false;

                // Random selection makes every writer contend for the shard set. Instance affinity
                // would put this whole process on one shard and hide the effect being measured.
                options.SelectionStrategy = ShardSelectionStrategy.Random;
                options.FlushInterval = TimeSpan.FromMilliseconds(250);
            });

            if (store.Equals("tables", StringComparison.OrdinalIgnoreCase))
            {
                counters.UseAzureTables(o =>
                {
                    o.ConnectionString = connection;
                    o.TableName = "shardedcountersloadtest";
                    o.IdempotencyTableName = "shardedcountersloadtestdedupe";
                });
            }

            using var host = builder.Build();
            await host.StartAsync();

            var client = host.Services.GetRequiredService<IShardedCounterClient>();
            var key = CounterKey.Create("loadtest", $"run{Guid.NewGuid():N}");

            var conflicts = 0L;
            var failures = 0L;
            var stopwatch = Stopwatch.StartNew();

            await Task.WhenAll(Enumerable.Range(0, writers).Select(_ => Task.Run(async () =>
            {
                for (var i = 0; i < perWriter; i++)
                {
                    try
                    {
                        await client.IncrementAsync(key);
                    }
                    catch (ShardContentionException)
                    {
                        // Every shard stayed contended through the shed budget. Counted rather than
                        // rethrown so the run still reports how bad it got.
                        Interlocked.Increment(ref conflicts);
                    }
                    catch
                    {
                        Interlocked.Increment(ref failures);
                    }
                }
            })));

            // The flush is inside the timing on purpose: under write-behind the work is not done
            // until the buffered deltas are actually persisted, and excluding it would flatter the
            // result by measuring only the enqueue.
            await client.FlushAsync();
            stopwatch.Stop();

            var total = (await client.GetAsync(key, ReadConsistency.Fresh)).Value;

            await host.StopAsync();

            return new RunResult(
                label, shardCount, durability, stopwatch.Elapsed, total, conflicts, failures);
        }
    }

    internal static class Report
    {
        internal static void Print(IReadOnlyList<RunResult> results, long expected)
        {
            Console.WriteLine();
            Console.WriteLine($"{"Configuration",-28} {"Elapsed",10} {"Increments/s",14} {"Conflicts",10} {"Total",12}  Correct");
            Console.WriteLine(new string('-', 92));

            foreach (var result in results)
            {
                var correct = result.Total == expected ? "yes" : $"NO ({result.Total - expected:+#;-#;0})";

                Console.WriteLine(
                    $"{result.Label,-28} {result.Elapsed.TotalSeconds,9:F2}s {result.PerSecond,14:N0} " +
                    $"{result.Conflicts,10:N0} {result.Total,12:N0}  {correct}");
            }

            Console.WriteLine();

            var baseline = results.FirstOrDefault(r => r.ShardCount == 1 && r.Durability == Durability.Immediate);

            if (baseline is not null && baseline.PerSecond > 0)
            {
                Console.WriteLine("Speed-up against a single unsharded counter:");

                foreach (var result in results.Where(r => r != baseline))
                {
                    Console.WriteLine($"  {result.Label,-28} {result.PerSecond / baseline.PerSecond,6:F1}x");
                }

                Console.WriteLine();
            }

            // The point of the whole exercise: sharding buys throughput, and it must not cost
            // accuracy. A run that is fast but wrong has not solved anything.
            Console.WriteLine(
                results.All(r => r.Total == expected)
                    ? "Every configuration counted exactly. Sharding bought throughput without losing an update."
                    : "WARNING: at least one configuration lost updates. That is a bug, not a tuning result.");
        }
    }
}
