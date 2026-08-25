using System.ComponentModel.DataAnnotations;
using Microsoft.Azure.Functions.Worker;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using ShardedCounters.Tables;

namespace ShardedCounters.Functions;

/// <summary>Scheduling and behaviour for the background maintenance jobs.</summary>
public sealed class MaintenanceOptions
{
    /// <summary>Configuration section these options bind to by convention.</summary>
    public const string SectionName = "Maintenance";

    /// <summary>NCRONTAB schedule for the expiry sweep.</summary>
    [Required]
    public string PurgeSchedule { get; set; } = "0 */15 * * * *";

    /// <summary>NCRONTAB schedule for epoch compaction.</summary>
    [Required]
    public string CompactionSchedule { get; set; } = "0 0 * * * *";

    /// <summary>
    /// Counter families to compact, as <c>namespace|name</c>. Compaction needs to know which
    /// counters exist, and enumerating every counter in the store on a schedule would be a far more
    /// expensive operation than the cleanup it enables.
    /// </summary>
    public IList<string> CompactionTargets { get; set; } = [];

    /// <summary>Whether the maintenance jobs run at all.</summary>
    public bool Enabled { get; set; } = true;
}

/// <summary>
/// Timer-triggered upkeep: reclaiming expired records and removing shard records left behind by a
/// reset.
/// </summary>
/// <remarks>
/// Neither job is on the request path. Expiry is already enforced on read, and superseded epochs
/// are already ignored by readers, so these only reclaim storage. That means a failed run is never
/// a correctness problem — it just leaves space unreclaimed until the next one.
/// </remarks>
public sealed class MaintenanceFunctions
{
    private readonly IShardStore _store;
    private readonly IShardedCounterClient _client;
    private readonly MaintenanceOptions _options;
    private readonly ILogger<MaintenanceFunctions> _logger;

    /// <summary>Creates the function class.</summary>
    public MaintenanceFunctions(
        IShardStore store,
        IShardedCounterClient client,
        IOptions<MaintenanceOptions> options,
        ILogger<MaintenanceFunctions> logger)
    {
        ArgumentNullException.ThrowIfNull(store);
        ArgumentNullException.ThrowIfNull(client);
        ArgumentNullException.ThrowIfNull(options);
        ArgumentNullException.ThrowIfNull(logger);

        _store = store;
        _client = client;
        _options = options.Value;
        _logger = logger;
    }

    /// <summary>
    /// Deletes records whose recorded expiry has passed.
    /// </summary>
    /// <remarks>
    /// Only Table Storage needs this. Cosmos expires items itself through the native per-item TTL,
    /// so this job is a no-op there and says so rather than pretending to work (ADR-0010).
    /// </remarks>
    [Function("PurgeExpiredRecords")]
    public async Task PurgeExpiredAsync(
        [TimerTrigger("%Maintenance:PurgeSchedule%")] TimerInfo timer,
        CancellationToken cancellationToken)
    {
        if (!_options.Enabled)
        {
            return;
        }

        if (_store is not TableShardStore tableStore)
        {
            _logger.LogDebug(
                "Skipping expiry sweep: the {Store} store expires records itself.", _store.Name);

            return;
        }

        try
        {
            var removed = await tableStore.PurgeExpiredAsync(cancellationToken);

            _logger.LogInformation(
                "Expiry sweep removed {Removed} shard records. Next run {Next}.",
                removed,
                timer.ScheduleStatus?.Next);
        }
        catch (Exception ex)
        {
            // Reads already ignore expired records, so a failed sweep costs storage, not accuracy.
            _logger.LogError(ex, "Expiry sweep failed; expired records remain until the next run.");
        }
    }

    /// <summary>
    /// Removes shard records belonging to epochs a reset has superseded.
    /// </summary>
    [Function("CompactSupersededEpochs")]
    public async Task CompactAsync(
        [TimerTrigger("%Maintenance:CompactionSchedule%")] TimerInfo timer,
        CancellationToken cancellationToken)
    {
        if (!_options.Enabled || _options.CompactionTargets.Count == 0)
        {
            return;
        }

        var totalRemoved = 0;

        foreach (var target in _options.CompactionTargets)
        {
            if (!TryParseTarget(target, out var family))
            {
                _logger.LogWarning(
                    "Skipping compaction target '{Target}': expected the form namespace|name.", target);

                continue;
            }

            try
            {
                var metadata = await _client.GetMetadataAsync(family, cancellationToken);

                if (metadata.Epoch == 0)
                {
                    continue;
                }

                // Strictly older than the current epoch. Anything at the current epoch is live data.
                var removed = await _store.PurgeStaleEpochsAsync(family, metadata.Epoch, cancellationToken);
                totalRemoved += removed;

                if (removed > 0)
                {
                    _logger.LogInformation(
                        "Compacted {Removed} records from epochs before {Epoch} for {CounterId}.",
                        removed,
                        metadata.Epoch,
                        family.CounterId);
                }
            }
            catch (Exception ex)
            {
                // One bad target must not stop the rest of the sweep.
                _logger.LogError(ex, "Compaction failed for {Target}.", target);
            }
        }

        _logger.LogInformation(
            "Compaction removed {Removed} records across {Targets} targets. Next run {Next}.",
            totalRemoved,
            _options.CompactionTargets.Count,
            timer.ScheduleStatus?.Next);
    }

    private static bool TryParseTarget(string target, out CounterKey family)
    {
        family = null!;

        var parts = target.Split(CounterKey.Separator, StringSplitOptions.TrimEntries);

        if (parts.Length != 2)
        {
            return false;
        }

        try
        {
            family = CounterKey.Create(parts[0], parts[1]);
            return true;
        }
        catch (ArgumentException)
        {
            return false;
        }
    }
}
