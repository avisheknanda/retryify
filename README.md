# retryify

Production-grade async retry with shared budgets, jittered backoff, and per-attempt timeouts.

## The problem

Naive retry loops cause **retry storms** — when a dependency fails, every caller retries simultaneously, multiplying load by `max_attempts`. This cascading amplification turns a partial outage into a total one. `retryify` solves this with:

- **Shared retry budgets** that cap the retry ratio across all callers
- **Jittered backoff** that decorrelates retry timing
- **Rich predicates** that handle real-world responses (HTTP 429, partial success)
- **Dual timeouts** that distinguish "this attempt is slow" from "give up entirely"

## Quick start

```rust
use retryify::*;
use std::time::Duration;

let result = retry(exponential())
    .with_full_jitter()
    .max_attempts(5)
    .per_attempt_timeout(Duration::from_secs(5))
    .total_timeout(Duration::from_secs(30))
    .run(
        |result: &Result<Response, MyError>, _attempt| match result {
            Err(e) if e.is_transient() => RetryDecision::Retry,
            _ => RetryDecision::Stop,
        },
        || async { call_service().await },
    )
    .await?;
```

## Shared budget

```rust
use retryify::*;
use std::time::Duration;

// Create once, clone to each retry site
let budget = RetryBudget::shared()
    .ratio(0.2)           // 20 retries per 100 successes
    .min_per_second(1.0)  // floor during low traffic
    .window(Duration::from_secs(60))
    .build();

// Service A
let b = budget.clone();
retry(exponential()).with_full_jitter().budget(b).run(/* ... */);

// Service B — shares the same token pool
let b = budget.clone();
retry(exponential()).with_full_jitter().budget(b).run(/* ... */);
```

When the budget is exhausted, retries halt immediately — the strongest protection against retry storms.

## Circuit breaker

A budget caps the retry *ratio*, but still lets every caller make a first attempt against a dead dependency. A circuit breaker stops calls entirely once a dependency trips it, then probes for recovery:

```rust
use retryify::*;
use std::time::Duration;

let breaker = CircuitBreaker::builder()
    .failure_threshold(5)               // trip after 5 consecutive failures
    .cooldown(Duration::from_secs(30))  // stay open 30s, then half-open probe
    .build();

retry(exponential())
    .with_full_jitter()
    .circuit_breaker(breaker.clone())   // clone to share across retry sites
    .run(predicate, || async { call_service().await })
    .await;
```

When the breaker is open, `run()` returns `RetryError::CircuitOpen` without invoking the task. A `Stop` decision records success (closing it); a `Retry` decision records a failure (advancing it toward open). After the cooldown, a single probe is allowed through — success closes the breaker, failure re-opens it.

## Cancellation

Pass a `tokio_util::sync::CancellationToken` to abort an in-flight retry sequence (graceful shutdown, request cancellation). The token is checked before each attempt and races against both the running task and the inter-attempt sleep:

```rust
use retryify::*;
use tokio_util::sync::CancellationToken;

let token = CancellationToken::new();
retry(exponential())
    .with_full_jitter()
    .cancel_on(token.clone())
    .run(predicate, task)
    .await; // returns Err(RetryError::Cancelled) if token fires

// elsewhere: token.cancel();
```

## Retry statistics

Use `run_with_stats()` to get aggregated [`RetryStats`] alongside the result — total attempts, elapsed time, and budget blocks:

```rust
let (result, stats) = retry(exponential())
    .with_full_jitter()
    .run_with_stats(predicate, task)
    .await;

println!("attempts={} elapsed={:?}", stats.total_attempts, stats.total_elapsed);
```

## Tower integration

Enable the `tower` feature to wrap any `tower::Service` with retries. The inner service and request must be `Clone` (the tower convention — wrap shared state in `Arc`):

```toml
retryify = { version = "0.1", features = ["tower"] }
```

```rust
use retryify::tower::RetryLayer;
use retryify::{exponential, FullJitter, RetryDecision};
use tower::service_fn;

// Your downstream service (must be Clone — wrap shared state in Arc).
let inner = service_fn(|req: u32| async move { Ok::<u32, &'static str>(req * 2) });

let svc = tower::ServiceBuilder::new()
    .layer(RetryLayer::new(
        exponential().build(),
        FullJitter,
        5,
        // The attempt arg needs an explicit type here, since the predicate's
        // type isn't pinned until the wrapped service is called.
        |result: &Result<u32, &'static str>, _attempt: u32| match result {
            Err(_) => RetryDecision::Retry,
            Ok(_) => RetryDecision::Stop,
        },
    ))
    .service(inner);
```

## Backoff strategies

| Strategy | Formula | Use case |
|----------|---------|----------|
| `exponential()` | `base * multiplier^attempt` (capped at `max`) | Default for network calls |
| `linear(base, step)` | `base + step * attempt` | Predictable growth |
| `constant(delay)` | Fixed delay | Idempotent operations |

```rust
// Exponential with custom parameters
exponential().base(Duration::from_millis(200)).multiplier(3.0).max(Duration::from_secs(60))

// Linear: 100ms, 200ms, 300ms, ...
linear(Duration::from_millis(100), Duration::from_millis(100))

// Constant: always 500ms
constant(Duration::from_millis(500))
```

## Jitter strategies

| Strategy | Formula | Notes |
|----------|---------|-------|
| `FullJitter` (`.with_full_jitter()`) | `rand(0, base)` | **AWS recommendation** — maximum decorrelation |
| `EqualJitter` (`.with_equal_jitter()`) | `base/2 + rand(0, base/2)` | Guaranteed minimum spacing |
| `NoJitter` (`.without_jitter()`) | `base` | **Tests only** — correlated retries in production cause cascading failures |
| `SeededJitter::new(seed)` (`.jitter(...)`) | `rand(0, base)`, deterministic | Reproducible jitter for tests |

The builder enforces jitter selection at compile time — you cannot accidentally forget it:

```rust
// Won't compile without choosing a jitter strategy:
retry(exponential())
    .with_full_jitter()  // or .without_jitter() for tests
    .max_attempts(5)
    // ...
```

## Timeout semantics

`retryify` deliberately avoids a single `.timeout()` method. Ambiguous timeout semantics are a common source of production incidents.

| Method | Scope | On expiry |
|--------|-------|-----------|
| `.per_attempt_timeout(d)` | Single attempt | Attempt is cancelled, retry continues |
| `.total_timeout(d)` | Entire lifecycle | Returns `RetryError::DeadlineExceeded` |

**Why this matters:** A 5-second "timeout" could mean "cancel this one slow call and try again" or "give up on the entire operation." These are radically different behaviors. Making the distinction explicit prevents a class of outages where per-attempt timeouts were accidentally used as total deadlines (or vice versa).

The total timeout also clamps sleep durations: if only 2 seconds remain in the budget, a 10-second backoff is reduced to 2 seconds.

## Error reference

`run()` and `run_with_stats()` return `Result<T, RetryError<E>>`, where `E` is your task's error type. The variants:

| Variant | Meaning |
|---------|---------|
| `RetryError::TaskFailed(E)` | The sequence ended on a failing result — attempts exhausted, a `Stop` decision on an `Err`, or the budget blocked a retry; holds the underlying error. |
| `RetryError::DeadlineExceeded` | The `total_timeout` elapsed before success. |
| `RetryError::AttemptTimeout` | The final attempt exceeded its `per_attempt_timeout`. |
| `RetryError::CircuitOpen` | The attached circuit breaker was open; the task was never invoked. |
| `RetryError::Cancelled` | The attached `CancellationToken` fired before success. |

## Design decisions

### Why `RetryDecision` instead of `bool`

Real retry logic is richer than retry/don't-retry:
- HTTP 429 responses include `Retry-After` headers
- Rate limiters may specify exact cooldown periods
- Some failures should use longer backoff than the default

`RetryDecision::RetryAfter(Duration)` captures this — the delay is `max(jittered_backoff, retry_after)`.

### Why `&Result<T, E>` instead of `&E`

Many retryable conditions are **not errors**:
- HTTP 429 (rate limited) — the request "succeeded" but must be retried
- HTTP 503 (service unavailable) — valid response, retryable condition
- Partial success responses that need full retry

The predicate sees the full result so it can match on `Ok` variants.

### Why shared budgets

Without a budget, `N` callers × `M` max_attempts = `N*M` requests hitting a failing dependency. A shared budget (token bucket) ensures the **total** retry rate stays proportional to the success rate, regardless of how many retry sites exist. This is the single most important mechanism for preventing retry-induced cascading failures.

## Telemetry

```rust
// Closure hook
.on_retry(|event: &RetryEvent| {
    metrics::counter!("retries", 1, "attempt" => event.attempt.to_string());
})

// Structured tracing
.instrument()  // emits tracing::warn! at target "retryify"
```

## Cargo features

| Feature | Default | Description |
|---------|---------|-------------|
| _(core)_ | always on | Builder API, backoff, jitter, budget, circuit breaker, cancellation, telemetry. |
| `tower` | off | `RetryLayer` / `RetryService` for wrapping a `tower::Service`. See [Tower integration](#tower-integration). |

```toml
# core only
retryify = "0.1"

# with the tower integration
retryify = { version = "0.1", features = ["tower"] }
```

## Minimum supported Rust version

Developed and tested on stable Rust. No formal MSRV is guaranteed — if you need
to build on an older toolchain, pin a compatible version and open an issue.

## License

MIT OR Apache-2.0
