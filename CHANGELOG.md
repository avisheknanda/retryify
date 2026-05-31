# Changelog

All notable changes to this project are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [0.2.0]

### Added
- **Circuit breaker** (`CircuitBreaker`, `CircuitState`): a shared, cloneable
  breaker with closed/open/half-open states, a consecutive-failure threshold,
  and cooldown-gated probing. Attach via `.circuit_breaker(...)`. When open,
  `run()` returns the new `RetryError::CircuitOpen` without invoking the task.
- **Cancellation** (`.cancel_on(token)`): accepts a
  `tokio_util::sync::CancellationToken` that aborts an in-flight retry sequence,
  racing against both the running task and inter-attempt sleeps. Returns the new
  `RetryError::Cancelled`.
- **`run_with_stats()`**: executes the retry loop and returns
  `(Result<T, RetryError<E>>, RetryStats)` with total attempts, elapsed time,
  and budget blocks.
- **`SeededJitter`**: deterministic full-jitter source for reproducible tests.
- **`.with_equal_jitter()`**: builder shortcut for the existing `EqualJitter`
  strategy.
- **Tower integration** (`tower` feature): `RetryLayer` / `RetryService` for
  wrapping any `tower::Service` with retry behavior.

### Changed
- `RetryError` gained two variants (`CircuitOpen`, `Cancelled`) and is now
  `#[non_exhaustive]`. Matches on `RetryError` must include a wildcard arm;
  future variants will no longer be breaking.
- crates.io `description` and `keywords` updated to reflect the new feature set.
- Dropped the formal MSRV declaration; the crate is developed and tested on
  stable Rust.

## [0.1.1]

- crates.io metadata fixes (repository URL, keywords, categories).

## [0.1.0]

- Initial release: builder API, exponential/linear/constant backoff,
  full/equal/no jitter, shared retry budget, rich `RetryDecision` predicates,
  per-attempt and total timeouts, and telemetry hooks.
