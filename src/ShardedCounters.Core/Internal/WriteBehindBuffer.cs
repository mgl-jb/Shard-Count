using System.Collections.Concurrent;

namespace ShardedCounters.Internal;

/// <summary>
/// Coalesces many increments into one write per shard per flush (ADR-0008).
/// </summary>
/// <remarks>
/// This is the largest cost reduction the library offers: a thousand increments of the same
/// counter within a flush interval become a single backend write. The price is durability —
/// anything still buffered when the process dies without a graceful shutdown is lost — which is
/// why write-behind is opt-in rather than the default.
/// <para>
/// The epoch is part of the buffer key. A reset between buffering and flushing must not let
/// pre-reset deltas land on the post-reset epoch, and keying by epoch means those deltas flush
/// into records that readers of the current epoch ignore.
/// </para>
/// <para>
/// <b>Draining concurrently with writes.</b> The subtle failure here is losing a delta that is
/// added to a slot the drain has already taken from and removed from the dictionary. Reading the
/// value before removing does not fix it either, only moves the window. Instead each slot is
/// explicitly <em>retired</em> under its own lock: retirement takes the value and permanently
/// closes the slot, so an <see cref="TryAdd"/> racing the drain either commits before retirement
/// and is included in the batch, or is refused and retries into a fresh slot for the next flush.
/// No interleaving drops a delta.
/// </para>
/// </remarks>
internal sealed class WriteBehindBuffer
{
    private readonly ConcurrentDictionary<BufferKey, Slot> _pending = new();
    private readonly int _capacity;

    internal WriteBehindBuffer(int capacity)
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(capacity, 1);
        _capacity = capacity;
    }

    /// <summary>Number of distinct shard records currently buffered.</summary>
    internal int PendingCount => _pending.Count;

    /// <summary>
    /// Adds a delta to the buffer.
    /// </summary>
    /// <returns>
    /// <see langword="false"/> when the buffer is at capacity and this key is not already present,
    /// telling the caller to write through instead. The buffer degrades into write-through under
    /// pressure rather than growing without bound.
    /// </returns>
    internal bool TryAdd(CounterKey key, int shard, long epoch, long delta)
    {
        var bufferKey = new BufferKey(key.CounterId, shard, epoch);

        while (true)
        {
            if (_pending.TryGetValue(bufferKey, out var existing))
            {
                if (existing.TryAdd(delta))
                {
                    return true;
                }

                // Retired by a concurrent drain. Clear it out — but only if it is still the mapped
                // slot, so a replacement installed by another writer is never discarded.
                _pending.TryRemove(new KeyValuePair<BufferKey, Slot>(bufferKey, existing));
                continue;
            }

            if (_pending.Count >= _capacity)
            {
                return false;
            }

            if (_pending.GetOrAdd(bufferKey, _ => new Slot(key)).TryAdd(delta))
            {
                return true;
            }
        }
    }

    /// <summary>Removes and returns everything buffered, grouped by epoch.</summary>
    internal IReadOnlyList<EpochBatch> Drain()
    {
        if (_pending.IsEmpty)
        {
            return [];
        }

        var byEpoch = new Dictionary<long, List<ShardDelta>>();

        foreach (var bufferKey in _pending.Keys.ToArray())
        {
            if (!_pending.TryGetValue(bufferKey, out var slot))
            {
                continue;
            }

            var delta = slot.Retire();

            // Remove only this exact slot; a writer may already have installed a successor.
            _pending.TryRemove(new KeyValuePair<BufferKey, Slot>(bufferKey, slot));

            if (delta == 0)
            {
                continue;
            }

            if (!byEpoch.TryGetValue(bufferKey.Epoch, out var list))
            {
                list = [];
                byEpoch[bufferKey.Epoch] = list;
            }

            list.Add(new ShardDelta(slot.Key, bufferKey.Shard, delta));
        }

        return byEpoch.Count == 0
            ? []
            : byEpoch.Select(pair => new EpochBatch(pair.Key, pair.Value)).ToList();
    }

    /// <summary>Returns buffered deltas to the buffer after a failed flush, so they are retried.</summary>
    internal void Restore(EpochBatch batch)
    {
        foreach (var delta in batch.Deltas)
        {
            var bufferKey = new BufferKey(delta.Key.CounterId, delta.Shard, batch.Epoch);

            // Deliberately bypasses the capacity check: these deltas were already accepted, and
            // dropping them here would lose data a retry could still persist.
            while (true)
            {
                if (_pending.TryGetValue(bufferKey, out var existing))
                {
                    if (existing.TryAdd(delta.Delta))
                    {
                        break;
                    }

                    _pending.TryRemove(new KeyValuePair<BufferKey, Slot>(bufferKey, existing));
                    continue;
                }

                if (_pending.GetOrAdd(bufferKey, _ => new Slot(delta.Key)).TryAdd(delta.Delta))
                {
                    break;
                }
            }
        }
    }

    private readonly record struct BufferKey(string CounterId, int Shard, long Epoch);

    /// <summary>
    /// One buffered shard record. The lock is held only for an addition or a retirement, and under
    /// instance affinity a given process contends for at most one slot per counter, so it is not a
    /// throughput concern. Correctness here is worth far more than lock-free cleverness.
    /// </summary>
    private sealed class Slot(CounterKey key)
    {
        private readonly Lock _gate = new();
        private long _delta;
        private bool _retired;

        internal CounterKey Key { get; } = key;

        internal bool TryAdd(long delta)
        {
            lock (_gate)
            {
                if (_retired)
                {
                    return false;
                }

                _delta += delta;
                return true;
            }
        }

        internal long Retire()
        {
            lock (_gate)
            {
                _retired = true;
                var taken = _delta;
                _delta = 0;
                return taken;
            }
        }
    }
}

/// <summary>A drained group of deltas that all belong to the same epoch.</summary>
/// <param name="Epoch">Epoch the deltas were accumulated under.</param>
/// <param name="Deltas">Coalesced shard deltas.</param>
internal sealed record EpochBatch(long Epoch, IReadOnlyList<ShardDelta> Deltas);
