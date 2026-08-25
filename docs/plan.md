# Sharded Counters on .NET 10 + Azure

> **Historical document.** This is the implementation plan the project was built from, kept in the
> repository as the user requested. It records intent at the outset, not the finished state — a few
> details changed once the code met reality. The differences are listed at the end.

## Context

`mgl-jb/Shard-Count` is an empty repository (no commits). We are building it greenfield.

**The problem being solved.** A single counter row is a single point of write contention. In Azure Cosmos DB a logical partition caps at **10,000 RU/s**, so every write to one hot key funnels into one physical partition and starts returning 429s. In Azure Table Storage a single entity is limited to ~500 ops/sec and every concurrent update fights over one ETag, producing 412 storms. The classic fix is the **sharded counter**: split one logical counter into *N* physical shard rows, write to one shard, read the total as the sum of shards. Writes fan out and scale ~linearly; reads get more expensive, which we buy back with caching and rollups.

**Outcome.** A production-shaped, reusable .NET 10 solution implementing the pattern properly — pluggable storage, a Redis total-cache, idempotent and batched writes, write-behind coalescing, adaptive shard counts, time-bucketed counters with TTL — plus API and Functions hosts, Bicep infra, CI, tests, a load-test sample that demonstrates the hot-partition problem the shards solve, **and a full architecture-documentation set committed inside the repository.**

**Confirmed decisions** (from the user): pluggable `IShardStore` with **Cosmos + Table + InMemory**, **plus** a Redis read-cache layer; **library + Minimal API + Functions**; **all four** feature groups; tests + emulators + Bicep + CI. Additionally: **all architecture decisions below are to be written into in-repo docs, and this plan ships in the project.**

## Environment findings (verified this session)

| Fact | Result | Consequence |
|---|---|---|
| .NET SDK | **not installed**; `dot.net`, `builds.dotnet.microsoft.com`, `dotnetcli.blob.core.windows.net` are **403 from the egress proxy** | Do **not** use `dotnet-install.sh`. Install via `sudo apt-get install -y dotnet-sdk-10.0` — `10.0.104` is in `noble-updates/universe`. |
| Target framework | .NET 10 is current LTS; Functions 4.x isolated worker + Flex Consumption support `net10.0` | Target `net10.0` everywhere. Functions needs `Microsoft.Azure.Functions.Worker` ≥ 2.50.0, `.Worker.Sdk` ≥ 2.0.5. |
| nuget.org | reachable (200) | Restore works. |
| Docker | `dockerd` present, daemon **not running**, near-full caps | Attempt to start `dockerd` for the Cosmos emulator; gate those tests to skip cleanly on failure. |
| Azurite | npm `azurite@3.36.0`; `registry.npmjs.org` bypasses the proxy | Run Azurite **natively on Node 22 — no Docker needed** for Table integration tests. |
| Redis | `redis-server` 7.0.15 **already installed** | Cache tests run locally, no Docker needed. |

Pinned latest stable: `Microsoft.Azure.Cosmos 3.62.1`, `Azure.Data.Tables 12.12.0`, `StackExchange.Redis 3.1.31`, `Azure.Identity 1.21.0`, `Polly.Core 8.7.0`, `Microsoft.Extensions.Http.Resilience 10.9.0`, `OpenTelemetry.Extensions.Hosting 1.18.0`, `xunit.v3 4.0.0`, `Testcontainers.* 4.14.0`.

## Solution layout

```
ShardedCounters.sln   Directory.Build.props   Directory.Packages.props (CPM)
src/
  ShardedCounters.Abstractions/     contracts only, zero Azure deps
  ShardedCounters.Core/             engine + InMemory store + DI
  ShardedCounters.Cosmos/           CosmosShardStore
  ShardedCounters.Tables/           TableShardStore
  ShardedCounters.Redis/            RedisTotalCache
  ShardedCounters.Api/              ASP.NET Core Minimal API
  ShardedCounters.Functions/        isolated worker: HTTP + Timer + change feed
tests/
  ShardedCounters.UnitTests/        InMemory, deterministic, no external deps
  ShardedCounters.IntegrationTests/ Azurite / Redis / Cosmos emulator, trait-gated
samples/
  ShardedCounters.LoadTest/         hot-key demo: sharded vs unsharded
docs/                               ← shipped deliverable, see "Documentation" below
infra/main.bicep + infra/modules/
.github/workflows/ci.yml
```

Dependency rule: `Abstractions` ← `Core` ← providers ← hosts. `Abstractions` and `Core` take **no Azure dependency**, so the library is testable and reusable without any cloud account.

---

# Architecture decisions

Each becomes a numbered ADR file under `docs/adr/`, in the standard *Context → Decision → Consequences* form.

### ADR-0001 — Shard the counter at all
**Decision.** Represent one logical counter as *N* physical shard records; total = sum of shards.
**Why.** Cosmos caps a logical partition at 10,000 RU/s and 20 GB; Table Storage caps a single entity at ~500 ops/sec with one ETag. Both make a single counter row the bottleneck.
**Consequences.** Writes scale ~linearly with shard count. **Reads become O(N)** and the total is only ever a point-in-time snapshot under concurrent writes. Every other decision here exists to manage that read cost.

### ADR-0002 — `IShardStore` abstraction with three providers
**Decision.** A narrow port — `IncrementAsync`, `IncrementBatchAsync`, `SumAsync`, `ReadShardsAsync`, `ReadRangeAsync`, `ResetAsync`, metadata get/set — implemented by Cosmos, Tables, and InMemory.
**Why.** The interesting logic (selection, buffering, idempotency, bucketing, adaptation) is storage-independent and belongs in `Core`, tested against InMemory at full speed. It also lets the reader compare how the *same* pattern lands on two very different Azure services.
**Consequences.** The port is the lowest common denominator; provider-specific wins (Cosmos server-side `SUM`, Table entity-group transactions) are used *inside* each implementation rather than leaking into the interface.

### ADR-0003 — `PartitionMode` is an explicit, first-class option (default `Spread`)
This is the heart of the pattern, so it is configurable rather than a hidden choice.

| Mode | Cosmos PK | Table PK / RK | Write scale | Read total |
|---|---|---|---|---|
| **`Spread`** (default) | `counterId\|shard` | `counterId\|shard` / `s{n:D4}` | past the 10K RU/s ceiling | cross-partition `SELECT VALUE SUM(c.value) … WHERE c.counterId=@id` (server-side aggregate) |
| `Colocated` | `counterId` | `counterId` / `s{n:D4}` | capped at one physical partition | single-partition query — cheap; enables Table EGT batches |

**Rule of thumb documented in `docs/`:** one blazing-hot counter → `Spread`; many warm counters → `Colocated`.

### ADR-0004 — `InstanceAffinity` shard selection by default
**Decision.** `ShardSelectionStrategy { InstanceAffinity (default), Random, KeyHash }`. `InstanceAffinity` = `hash(instanceId) % shardCount`.
**Why.** Paired with write-behind (ADR-0008) **one process owns one shard, so ETag/patch contention falls to ~zero**. This pairing is the single biggest throughput win in the design.
**Consequences.** Skew if instance count ≪ shard count (harmless: totals are still exact, some shards just stay at zero). `Random` is the right pick for ephemeral/serverless writers; `KeyHash` when the caller wants a stable shard per business key.

### ADR-0005 — Provider-native increment mechanics
- **Cosmos:** `PatchOperation.Increment("/value", delta)` — atomic server-side, **no read-modify-write, no ETag round trip**. Upsert-on-404 creates the shard. Batches use `TransactionalBatch` per partition plus `AllowBulkExecution`.
- **Tables:** read → `UpdateEntityAsync(entity, ifMatch: etag, TableUpdateMode.Merge)` → **bounded retry with full jitter on 412**, and after *N* conflicts **shed to a different shard** rather than keep fighting the same one. Batches use `TableTransactionAction` (100 max, same partition).
- **InMemory:** `Interlocked.Add` — the reference oracle for correctness tests.

**Key charset note:** Table `PartitionKey`/`RowKey` forbid `/ \ # ?` and control characters. The canonical separator is therefore `|`, and keys are validated + rejected early rather than silently mangled.

### ADR-0006 — Redis is a fail-open read-through total cache
**Decision.** `ReadConsistency { Cached, Fresh }`. `Fresh` bypasses cache and queries the store. `Cached` reads Redis; on miss, store `SUM` → `SETEX` (default TTL 5s). Writes additionally `INCRBY` the cached entry so it stays warm and monotonic between refreshes; the TTL refresh reconciles any drift. Jittered TTL + `SET NX` lock for stampede protection.
**Why.** Sharding makes reads expensive; a short-TTL cache makes hot reads O(1) again.
**Consequences.** **Staleness is bounded by exactly the TTL and the README says so.** `ITotalCache` is wrapped in a fail-open decorator: a Redis outage degrades to store reads and increments a metric — it never surfaces an error. Redis is a cache, never the system of record.

### ADR-0007 — Idempotency via reserve-then-apply, with an honest guarantee
**Decision.** Caller supplies `Idempotency-Key`. Reserve a dedupe record *first* (Cosmos `CreateItemAsync` / Tables `AddEntityAsync` → 409 means duplicate; Redis `SET NX EX` as the fast front line), apply the increment, then mark `applied`. TTL default 24h. A `pending` record past its lease is re-applied.
**Consequences.** This is **at-least-once with a dedupe window, not exactly-once** — a crash between reserve and apply is resolved by lease expiry, which can double-count in a narrow window. Documented plainly. Honored only in `Durability.Immediate` (see ADR-0008).

### ADR-0008 — Write-behind is opt-in, and its durability cost is stated
**Decision.** `Durability { Immediate (default), WriteBehind }`. Write-behind coalesces deltas in a `ConcurrentDictionary<CounterKey, long>` flushed by a `BackgroundService` on `FlushInterval` (default 1s) or when `MaxBufferedCounters` / `MaxPendingDelta` trip. Graceful drain on `ApplicationStopping` and `IAsyncDisposable`.
**Consequences.** Collapses thousands of increments into one backend write — the largest cost reduction available — but **buffered deltas are lost on a hard crash (or SIGKILL, which defeats graceful drain)**. Opt-in precisely because that is a real tradeoff, not a free win. Called out in README, XML docs, and `docs/architecture.md`.

### ADR-0009 — Adaptive shard count grows only; shrinking is offline
**Decision.** A contention signal (412/429/retry rate) per counter drives growth, recorded in a metadata document (`shardCount`, `epoch`) cached in-process with a TTL. **Shard count only ever increases.** Readers sum by `counterId` regardless of the recorded count, so a growth race can never lose a value.
**Why.** Shrinking inline would strand values on shards nobody reads any more.
**Consequences.** Shard docs accumulate. A Functions compaction job merges surplus shard values into shard 0 under an **epoch guard** and deletes the emptied docs.

### ADR-0010 — Time bucketing on an injected `TimeProvider`; TTL differs per provider
**Decision.** `TimeGrain { None, Minute, Hour, Day, Month }`; the bucket is derived from an injected `TimeProvider`, so boundary math is unit-testable with a fake clock. `GetRangeAsync(key, from, to, grain)` returns per-bucket totals plus the sum.
**Consequences.** Expiry is **asymmetric and must be documented**: Cosmos uses native per-item `ttl` (container `DefaultTimeToLive = -1`); **Table Storage has no TTL**, so a Functions timer purge job scans the lexicographic bucket range instead.

### ADR-0011 — Reset is an epoch bump, not a delete
**Decision.** `ResetAsync` increments `epoch` in the metadata doc; new writes carry the new epoch, reads filter to the current epoch, and stale-epoch shards TTL out (or are removed by compaction).
**Why.** Delete-then-recreate races concurrent writers and can resurrect a partial pre-reset value.
**Consequences.** Reset is O(1) and race-free; old shard docs linger briefly.

### ADR-0012 — Value semantics
`long` values; **decrements are supported** (negative deltas), with an optional `FloorAtZero` policy for counters that must not go negative — enforced on read, not on write, because per-shard values are legitimately negative under `Spread`. Overflow is checked and surfaced as a typed error rather than silently wrapping. `Namespace` provides multi-tenancy and is part of every key.

### ADR-0013 — Rollup documents for cheap reads at scale
**Decision.** A `RollupTimer` (and optionally a Cosmos change-feed trigger) periodically recomputes each counter's total into a rollup document and warms the cache.
**Why.** With `Spread` + a large *N*, a cold cross-partition `SUM` is the worst-case read. A rollup doc turns the common read into a point read.
**Consequences.** A third consistency tier (rollup ≤ cache ≤ store) — documented in a consistency table rather than left implicit.

### ADR-0014 — Resilience via Polly v8 pipelines *plus* SDK-native retry
Jittered exponential retry on 429/449/503/408 honoring the Cosmos `RetryAfter` hint, request timeout, and a circuit breaker; the Cosmos SDK's own `MaxRetryAttemptsOnRateLimitedRequests` is configured alongside so the two layers cooperate rather than multiply.

### ADR-0015 — OpenTelemetry as the single observability surface
Meter/`ActivitySource` named `ShardedCounters`: increment count and duration, flush batch size, shard-conflict count, cache hit/miss, pending-buffer observable gauge, **Cosmos RU-charge histogram** (the metric that actually tells you whether sharding is working). Health checks for store, Redis, and buffer backlog.

### ADR-0016 — Managed identity only in Azure
`DefaultAzureCredential` everywhere; connection strings exist solely for emulator/local development. Bicep provisions a user-assigned managed identity with Cosmos SQL data-plane role, Storage Table Data Contributor, and a Redis access policy. Options are bound with `ValidateDataAnnotations().ValidateOnStart()` so misconfiguration fails at startup, not at first request.

### ADR-0017 — `net10.0` everywhere, Central Package Management
Single TFM across all projects; `Directory.Packages.props` for CPM and `Directory.Build.props` for shared analyzer/nullable/warnings-as-errors settings.

---

## Hosts

**API** (`src/ShardedCounters.Api`) — Minimal API, `Microsoft.AspNetCore.OpenApi` + Scalar, `ProblemDetails`, built-in rate limiting, URL-segment versioning, optional Entra JWT bearer (off in dev):

```
POST   /api/v1/counters/{ns}/{name}/increment      body {delta, idempotencyKey?, bucketAt?}
POST   /api/v1/counters/{ns}/{name}/decrement
GET    /api/v1/counters/{ns}/{name}?consistency=cached|fresh
GET    /api/v1/counters/{ns}/{name}/shards          diagnostics: per-shard values + skew
GET    /api/v1/counters/{ns}/{name}/range?from=&to=&grain=hour
POST   /api/v1/counters:batch-increment
POST   /api/v1/counters:batch-get
DELETE /api/v1/counters/{ns}/{name}                 reset (epoch bump, ADR-0011)
GET    /health/live | /health/ready
```

**Functions** (`src/ShardedCounters.Functions`) — isolated worker `net10.0`: HTTP triggers mirroring the core ops; `RollupTimer` (ADR-0013); `CompactionTimer` (merge surplus shards under epoch guard, purge expired Table buckets); optional Cosmos change-feed trigger.

## Infrastructure (`infra/`)

Bicep: Cosmos account (serverless) + `counters` container (`/pk`, `DefaultTimeToLive=-1`) + `dedupe` container; Storage account + table; Azure Managed Redis; Log Analytics + App Insights; user-assigned managed identity + RBAC role assignments; Container App for the API; Flex Consumption Function App.

## Documentation — shipped inside the repository

A first-class deliverable, not an afterthought:

| Path | Contents |
|---|---|
| `README.md` | What it is, the problem diagram, quickstart against Azurite, config reference, the three tradeoff warnings (cache staleness, write-behind durability, at-least-once idempotency) |
| `docs/architecture.md` | Full architecture: component and sequence **Mermaid diagrams** (increment path, cached vs fresh read, write-behind flush, adaptive growth), the layering rules, and the consistency tier table |
| `docs/data-model.md` | Shard/metadata/dedupe/rollup document shapes, key formats and charset constraints, partition-key layout per provider and per `PartitionMode` |
| `docs/adr/0001-…` → `0017-…` | One file per decision above, in Context → Decision → Consequences form |
| `docs/operations.md` | Choosing a shard count, reading the RU/conflict metrics, hot-partition diagnosis, compaction and purge jobs, failure modes and what degrades |
| `docs/benchmarks.md` | Load-test methodology and the measured sharded-vs-unsharded numbers from step 7 below |
| `docs/plan.md` | **This implementation plan, committed into the project** as the user requested |

## Verification

1. `sudo apt-get install -y dotnet-sdk-10.0` → `dotnet --version` shows 10.0.x.
2. `dotnet build` clean; `dotnet format --verify-no-changes`.
3. `dotnet test tests/ShardedCounters.UnitTests` — shard-selection distribution; **adaptive growth never loses a value**; write-behind coalescing and drain-on-shutdown; idempotent replay incl. concurrent duplicates; time-bucket boundaries with a fake `TimeProvider`; cache fail-open on Redis error; epoch-bump reset under concurrent writes; negative deltas and overflow; retry/backoff behavior.
4. **Concurrency correctness:** 64 tasks × 10,000 increments against InMemory and Azurite — total must equal exactly 640,000, zero lost updates.
5. **Integration:** `npm i -g azurite` + start (no Docker) for Tables; `redis-server --daemonize yes` for the cache; attempt `dockerd` for the Cosmos emulator and let those tests skip cleanly if it won't start. Report exactly which suites ran and which skipped.
6. Run the API against Azurite and exercise every endpoint with `curl` — including a replayed `Idempotency-Key` proving the second call does not double-count.
7. Run `samples/ShardedCounters.LoadTest`: identical workload at `ShardCount=1` vs `32`, write-behind off vs on, printing throughput and conflict counts. Real numbers land in `docs/benchmarks.md`.
8. `az bicep build --file infra/main.bicep` if the Azure CLI is present; otherwise record it as unverified.
9. Commit and push to `claude/sharded-counters-csharp-azure-5xzkb7`. No PR unless asked.

## Build order

1. Solution scaffold, CPM, `Directory.Build.props`, `docs/` skeleton with ADR template.
2. `Abstractions` + `Core` (InMemory store, selector, buffer, idempotency, buckets, epoch/reset, DI) + unit tests — **green before touching Azure**.
3. `Tables` store + Azurite integration tests.
4. `Cosmos` store (emulator-gated tests).
5. `Redis` cache + fail-open decorator.
6. Resilience + OpenTelemetry wiring.
7. API host, then Functions host.
8. Load-test sample, Bicep, CI workflow.
9. Write out the full `docs/` set and README, filling `benchmarks.md` from step 7's real output.

**Scope note.** This is a large build, layered so each stage is independently verifiable; steps 1–3 alone produce a working, tested sharded-counter system. If anything cannot be verified here — most likely the Cosmos emulator, given the non-running Docker daemon — I will complete the code, gate those tests to skip cleanly, and say explicitly what went unverified rather than claim a green run.


---

## What changed during implementation

The plan was followed closely. These are the places reality corrected it, recorded so the document
stays honest rather than tidy:

- **`.NET SDK acquisition.** The plan assumed `apt-get install dotnet-sdk-10.0` would work directly;
  the package index was stale and needed `apt-get update` first. Version landed at 10.0.111.
- **Solution format.** The .NET 10 SDK creates a `.slnx` (XML) solution rather than a `.sln`.
- **Test framework.** xUnit v2 (2.9.3) was used rather than v3, matching the SDK template, with
  `Xunit.SkippableFact` for emulator-gated suites. No architectural consequence.
- **Cosmos emulator.** The Linux `vnext-preview` emulator serves **plain HTTP** on 8081 rather than
  terminating TLS with a self-signed certificate, so the fixture points at `http://`.
- **`value` is a reserved word in Cosmos SQL.** `SUM(c.value)` is rejected as a syntax error and had
  to become `SUM(c["value"])`. This was a real defect that would have broken every read against a
  live account, and only the emulator-backed suite caught it.
- **Shard shedding.** The plan said contended writes reroute to another shard. The first
  implementation picked the replacement at random and kept landing back on hot shards; it now probes
  successive ordinals so each attempt reaches a distinct record.
- **Write-behind draining.** The original drain took a slot's value and then removed it, which loses
  any delta added in between. A concurrency test caught it losing 237 of 40,000 updates. Slots are
  now retired under a lock.
- **ADR count and content.** Three decisions were added that the plan did not anticipate: reset by
  epoch (ADR-0011), value semantics (ADR-0012), and rollups (ADR-0013). ADR-0013 is recorded as
  **proposed and not implemented** — `TotalSource.Rollup` exists in the API surface but nothing
  returns it.
- **API contract fixes.** Found by exercising the running service: minimal-API enum binding is
  case-sensitive (`?consistency=fresh` failed), `BadHttpRequestException` was being reported as 500
  instead of the 400 it carries, and `ReadConsistency` needed an explicit string-enum converter so
  the OpenAPI schema advertises `cached`/`fresh` rather than `0`/`1`.
- **Load-test accounting.** The first version reported a 1-shard run as having "lost updates" when
  the library had in fact explicitly refused them. Applied, refused, and missing are now counted
  separately, since only the third is a defect.
