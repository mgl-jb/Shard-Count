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
    /// <param name="Rejected">
    /// Increments the library refused with <see cref="ShardContentionException"/> after exhausting
    /// its retry and shed budget. These are not lost data: the caller was told the write did not
    /// happen and can retry. They are the symptom of a counter that is too narrow for its load.
    /// </param>
    /// <param name="Failures">Increments that failed for any other reason.</param>
    internal sealed record RunResult(
        string Label,
        int ShardCount,
        Durability Durability,
        TimeSpan Elapsed,
        long Total,
        long Rejected,
        long Failures)
    {
        internal double PerSecond => Elapsed.TotalSeconds <= 0 ? 0 : Total / Elapsed.TotalSeconds;

        /// <summary>
        /// Every increment the run can account for. Data is lost only if this falls short of the
        /// expected count: a rejected increment was explicitly refused, not quietly dropped.
        /// </summary>
        internal long Accounted => Total + Rejected + Failures;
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

            var rejected = 0L;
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
                        // Every candidate shard stayed contended through the retry and shed budget,
                        // so the library refused the write rather than guessing. Counted rather than
                        // rethrown so the run can report how narrow the counter was.
                        Interlocked.Increment(ref rejected);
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
                label, shardCount, durability, stopwatch.Elapsed, total, rejected, failures);
        }
    }

    internal static class Report
    {
        internal static void Print(IReadOnlyList<RunResult> results, long expected)
        {
            Console.WriteLine();
            Console.WriteLine($"{"Configuration",-28} {"Elapsed",10} {"Increments/s",14} {"Rejected",10} {"Total",10}  Accounted");
            Console.WriteLine(new string('-', 92));

            foreach (var result in results)
            {
                // Accounted, not Total, is the correctness check. An increment the library refused
                // is a caller's problem to retry; an increment that vanished is a defect.
                var accounted = result.Accounted == expected
                    ? "all"
                    : $"MISSING {expected - result.Accounted}";

                Console.WriteLine(
                    $"{result.Label,-28} {result.Elapsed.TotalSeconds,9:F2}s {result.PerSecond,14:N0} " +
                    $"{result.Rejected,10:N0} {result.Total,10:N0}  {accounted}");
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

            var lost = results.Where(r => r.Accounted != expected).ToList();
            var rejecting = results.Where(r => r.Rejected > 0).ToList();

            if (lost.Count > 0)
            {
                Console.WriteLine("WARNING: increments went missing without being reported as failures. That is a bug.");
            }
            else
            {
                Console.WriteLine("Every increment is accounted for. No configuration silently lost an update.");
            }

            foreach (var result in rejecting)
            {
                // Worth calling out rather than burying in a column: this is the failure mode the
                // whole pattern exists to prevent, showing up exactly where it should.
                Console.WriteLine(
                    $"  {result.Label}: the store refused {result.Rejected:N0} increments as too contended. " +
                    "The counter is too narrow for this load.");
            }
        }
    }
}
