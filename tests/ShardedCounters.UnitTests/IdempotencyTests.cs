namespace ShardedCounters.UnitTests;

public sealed class IdempotencyTests
{
    private static readonly CounterKey Key = CounterKey.Create("orders", "placed");

    [Fact]
    public async Task A_replayed_key_is_applied_only_once()
    {
        var harness = TestHarness.Create();
        var options = new IncrementOptions { IdempotencyKey = "checkout-42" };

        var first = await harness.Client.IncrementAsync(Key, 10, options);
        var second = await harness.Client.IncrementAsync(Key, 10, options);

        Assert.True(first.Applied);
        Assert.True(second.Deduplicated);
        Assert.Equal(10, (await harness.Client.GetAsync(Key, ReadConsistency.Fresh)).Value);
    }

    [Fact]
    public async Task Different_keys_are_applied_independently()
    {
        var harness = TestHarness.Create();

        await harness.Client.IncrementAsync(Key, 10, new IncrementOptions { IdempotencyKey = "a" });
        await harness.Client.IncrementAsync(Key, 10, new IncrementOptions { IdempotencyKey = "b" });

        Assert.Equal(20, (await harness.Client.GetAsync(Key, ReadConsistency.Fresh)).Value);
    }

    [Fact]
    public async Task The_same_key_on_different_counters_does_not_collide()
    {
        var harness = TestHarness.Create();

        var alpha = CounterKey.Create("orders", "alpha");
        var beta = CounterKey.Create("orders", "beta");

        await harness.Client.IncrementAsync(alpha, 5, new IncrementOptions { IdempotencyKey = "shared" });
        await harness.Client.IncrementAsync(beta, 5, new IncrementOptions { IdempotencyKey = "shared" });

        Assert.Equal(5, (await harness.Client.GetAsync(alpha, ReadConsistency.Fresh)).Value);
        Assert.Equal(5, (await harness.Client.GetAsync(beta, ReadConsistency.Fresh)).Value);
    }

    // The realistic failure this protects against: a client that times out and retries in parallel
    // with its own original request still in flight.
    [Fact]
    public async Task Concurrent_replays_apply_exactly_one_delta()
    {
        var harness = TestHarness.Create();
        var options = new IncrementOptions { IdempotencyKey = "concurrent-retry" };

        var results = await Task.WhenAll(
            Enumerable.Range(0, 32).Select(_ => harness.Client.IncrementAsync(Key, 100, options)));

        Assert.Equal(1, results.Count(r => r.Applied));
        Assert.Equal(31, results.Count(r => r.Deduplicated));
        Assert.Equal(100, (await harness.Client.GetAsync(Key, ReadConsistency.Fresh)).Value);
    }

    [Fact]
    public async Task A_replay_after_retention_expires_is_applied_again()
    {
        // This is the documented boundary of the guarantee: deduplication is a window, not forever.
        var harness = TestHarness.Create(o =>
        {
            o.IdempotencyLease = TimeSpan.FromSeconds(5);
            o.IdempotencyRetention = TimeSpan.FromMinutes(10);
        });

        var options = new IncrementOptions { IdempotencyKey = "expiring" };

        await harness.Client.IncrementAsync(Key, 10, options);
        harness.Time.Advance(TimeSpan.FromMinutes(11));
        await harness.Client.IncrementAsync(Key, 10, options);

        Assert.Equal(20, (await harness.Client.GetAsync(Key, ReadConsistency.Fresh)).Value);
    }

    [Fact]
    public async Task A_failed_write_releases_the_reservation_so_a_retry_can_succeed()
    {
        var store = new FailingShardStore();
        var harness = TestHarness.Create(store: store);
        var options = new IncrementOptions { IdempotencyKey = "retry-after-failure" };

        await Assert.ThrowsAsync<InvalidOperationException>(
            () => harness.Client.IncrementAsync(Key, 10, options));

        // Without the abandon step the retry would be blocked for the whole lease window even
        // though nothing was ever written.
        store.Fail = false;
        var retry = await harness.Client.IncrementAsync(Key, 10, options);

        Assert.True(retry.Applied);
        Assert.Equal(10, (await harness.Client.GetAsync(Key, ReadConsistency.Fresh)).Value);
    }

    [Fact]
    public async Task An_idempotency_key_forces_write_through_even_under_write_behind()
    {
        // A deduplicated write must be durable before its reservation is committed, otherwise a
        // crash would leave the key marked applied with nothing persisted.
        var harness = TestHarness.Create(o => o.Durability = Durability.WriteBehind);

        var result = await harness.Client.IncrementAsync(
            Key, 10, new IncrementOptions { IdempotencyKey = "must-be-durable" });

        Assert.False(result.Buffered);
        Assert.Equal(10, (await harness.Client.GetAsync(Key, ReadConsistency.Fresh)).Value);
    }

    [Fact]
    public async Task An_in_flight_reservation_blocks_a_replay_until_its_lease_expires()
    {
        var harness = TestHarness.Create();

        Assert.Equal(
            IdempotencyOutcome.Reserved,
            await harness.Idempotency.TryReserveAsync("k", TimeSpan.FromSeconds(30), TimeSpan.FromHours(1)));

        Assert.Equal(
            IdempotencyOutcome.InFlight,
            await harness.Idempotency.TryReserveAsync("k", TimeSpan.FromSeconds(30), TimeSpan.FromHours(1)));

        harness.Time.Advance(TimeSpan.FromSeconds(31));

        Assert.Equal(
            IdempotencyOutcome.Reserved,
            await harness.Idempotency.TryReserveAsync("k", TimeSpan.FromSeconds(30), TimeSpan.FromHours(1)));
    }

    [Fact]
    public async Task A_committed_reservation_reports_already_applied()
    {
        var harness = TestHarness.Create();

        await harness.Idempotency.TryReserveAsync("k", TimeSpan.FromSeconds(30), TimeSpan.FromHours(1));
        await harness.Idempotency.CommitAsync("k", TimeSpan.FromHours(1));

        Assert.Equal(
            IdempotencyOutcome.AlreadyApplied,
            await harness.Idempotency.TryReserveAsync("k", TimeSpan.FromSeconds(30), TimeSpan.FromHours(1)));
    }

    [Fact]
    public async Task Abandon_does_not_clear_a_committed_reservation()
    {
        var harness = TestHarness.Create();

        await harness.Idempotency.TryReserveAsync("k", TimeSpan.FromSeconds(30), TimeSpan.FromHours(1));
        await harness.Idempotency.CommitAsync("k", TimeSpan.FromHours(1));
        await harness.Idempotency.AbandonAsync("k");

        Assert.Equal(
            IdempotencyOutcome.AlreadyApplied,
            await harness.Idempotency.TryReserveAsync("k", TimeSpan.FromSeconds(30), TimeSpan.FromHours(1)));
    }
}
