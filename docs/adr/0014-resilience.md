# ADR-0014: Layer Polly pipelines over SDK-native retry

**Status:** Accepted

## Context

Both Azure SDKs retry internally. Adding an outer retry policy without accounting for that
multiplies attempts: three outer attempts over nine inner ones is twenty-seven requests, and a
service already returning 429 is made measurably worse by the client trying to recover.

## Decision

Configure the SDK's own rate-limit retry explicitly rather than leaving it at defaults, and treat
contention retries as a distinct concern handled where the contention actually occurs.

- **Cosmos** — `MaxRetryAttemptsOnRateLimitedRequests` and `MaxRetryWaitTimeOnRateLimitedRequests`
  are set from options, so throttling is handled inside the SDK where the `RetryAfter` hint is
  available.
- **Table Storage** — ETag conflicts are retried in the store itself with full jitter, then escalate
  to shard shedding (ADR-0005) rather than retrying indefinitely.
- **Redis** — never retried. A cache failure is absorbed by the fail-open decorator, because
  retrying a cache is spending latency to avoid spending latency.

## Consequences

Each failure mode is handled once, at the layer that has the context to handle it. Throttling is the
SDK's job because it sees `RetryAfter`; contention is the store's job because it knows an ETag
conflict is retryable where a 400 is not; cache failure is the decorator's job because only it knows
the operation is optional.

`ContentionBackoff` and `MaxContentionRetries` deliberately govern retries against the *same*
record. Shedding needs no delay — it moves to an uncontended record — which also keeps the
increment path free of timer waits and therefore testable against a fake clock.

Nothing here retries a write whose outcome is unknown. Retrying a possibly-applied increment is how
a counter silently double-counts; that is what idempotency keys are for (ADR-0007).
