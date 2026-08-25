# Benchmarks

Measurements from `samples/ShardedCounters.LoadTest`, which runs the same workload at several shard
counts so the cost of write contention is visible rather than asserted.

## What was measured

Many concurrent writers incrementing **one logical counter** — the workload sharded counters exist
to handle, and the one a single row handles worst.

```
dotnet run --project samples/ShardedCounters.LoadTest -c Release -- \
  --store tables --writers 24 --per-writer 50 --shards 1 4 16 32
```

- 24 concurrent writer tasks × 50 increments = 1,200 expected
- Backing store: **Azurite** (the Table Storage emulator) on localhost
- Selection: `Random`, so writers genuinely contend. Instance affinity would put this single process
  on one shard and hide the effect entirely.
- Adaptive growth: **off**, so each row measures the shard count it names rather than one the
  library widened partway through.
- The final flush is **inside** the timed region. Under write-behind the work is not finished until
  buffered deltas are persisted, and excluding it would flatter the result by timing only the
  enqueue.

## Results

Three consecutive runs.

| Configuration | Run 1 | Run 2 | Run 3 | Rejected | Accounted |
| --- | ---: | ---: | ---: | ---: | --- |
| 1 shard | 291/s | 252/s | 289/s | 8, 8, 5 | all |
| 4 shards | 292/s | 332/s | 329/s | 0 | all |
| 16 shards | 539/s | 558/s | 566/s | 0 | all |
| 32 shards | 670/s | 613/s | 642/s | 0 | all |
| 32 shards + write-behind | 12,644/s | 17,394/s | 11,991/s | 0 | all |

Relative to the unsharded baseline, using run medians:

| Configuration | Speed-up |
| --- | ---: |
| 1 shard | 1.0× |
| 4 shards | 1.1× |
| 16 shards | 2.0× |
| 32 shards | 2.3× |
| 32 shards + write-behind | **45×** |

## What the numbers show

**Only the unsharded counter rejected writes.** Every 1-shard run refused 5–8 increments with
`ShardContentionException` after exhausting its retry budget. That is precisely the failure mode
sharding prevents, reproducing exactly where the theory says it should: with one record and 24
writers, ETag conflicts stop being occasional and become the normal case.

Note what the library did *not* do — it did not silently drop those increments. It told the caller
the write had not happened. **Every configuration accounted for all 1,200 increments** as either
applied or explicitly refused. A counter that is fast and wrong has solved nothing; that column is
the one that matters most.

**Sharding buys throughput, with diminishing returns.** 1 → 16 shards roughly doubles it; 16 → 32
adds perhaps 15% more. Past the writer count, extra shards absorb no additional contention while
still costing read time and storage. This is the evidence behind the sizing guidance in
[`operations.md`](operations.md): shard count should track the number of concurrent *writers*, not
the request rate.

**Write-behind dominates everything else.** Coalescing is roughly 20× better than the widest
unbuffered configuration and ~45× better than the baseline, because it changes the number of backend
round trips rather than how they are distributed. Nothing else in the library comes close.

That is also why it is opt-in. The mechanism that makes it fast — holding deltas in memory — is the
one thing here that can lose data if a process dies without draining. See
[ADR-0008](adr/0008-write-behind.md).

**4 shards is roughly break-even.** With 24 writers on 4 shards, six writers share each record, so
conflicts and retries eat most of the gain. Under-sharding is nearly as unhelpful as not sharding.

## Caveats

These are **relative indications, not production figures.**

- Azurite is a single-process Node.js emulator on localhost. Its absolute throughput has little to
  do with Azure Table Storage, and it does not reproduce real network latency, partition
  distribution, or service-side throttling.
- The write-behind numbers vary widely between runs (12k–17k/s) because the run finishes in under
  100 ms, so scheduling noise dominates.
- One process, so all contention is intra-process. Real deployments spread writers across machines,
  where instance-affinity selection applies and conflicts fall further than shown here.
- No Cosmos figures. Cosmos increments server-side and never conflicts, so a contention benchmark
  would measure emulator latency rather than the pattern. The relevant Cosmos metric is
  `shardedcounters.store.request_charge` against a real account.

The qualitative conclusions — unsharded counters reject writes under load, sharding removes that,
returns diminish past the writer count, coalescing dominates — hold regardless of the absolute
numbers.

## Reproducing

```bash
npm install -g azurite
azurite-table --tableHost 127.0.0.1 --tablePort 10002 --silent &

dotnet run --project samples/ShardedCounters.LoadTest -c Release -- \
  --store tables --writers 24 --per-writer 50 --shards 1 4 16 32
```

Pass `--store memory` for a contention-free baseline that isolates library overhead from storage
cost.
