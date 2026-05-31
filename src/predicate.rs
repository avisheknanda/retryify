//! Retry predicates — the logic that decides whether to retry, stop, or delay.

use std::time::Duration;

/// The decision returned by a retry predicate after inspecting an attempt's result.
///
/// This is an enum rather than a bool because real-world retry logic needs
/// more than yes/no: HTTP 429 responses include `Retry-After` headers,
/// and partial failures may warrant different backoff behavior.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RetryDecision {
    /// Retry using the configured backoff + jitter delay.
    Retry,
    /// Retry, but wait at least this long (takes the max of jittered backoff and this value).
    /// Use for `Retry-After` headers or server-specified cooldowns.
    RetryAfter(Duration),
    /// Do not retry — accept the current result as final.
    Stop,
}

/// Trait for deciding whether to retry based on the full result of an attempt.
///
/// The predicate receives `&Result<T, E>` — not just `&E` — because many
/// retryable conditions come back as `Ok` variants: HTTP 429, 503, rate
/// limits, and partial successes all produce valid response objects.
pub trait RetryPredicate<T, E>: Send + Sync + 'static {
    /// Inspect the attempt result and the current attempt number (0-indexed)
    /// to decide whether to retry.
    fn should_retry(&self, result: &Result<T, E>, attempt: u32) -> RetryDecision;
}

/// Blanket implementation: any `Fn(&Result<T, E>, u32) -> RetryDecision` is a predicate.
impl<T, E, F> RetryPredicate<T, E> for F
where
    F: Fn(&Result<T, E>, u32) -> RetryDecision + Send + Sync + 'static,
{
    fn should_retry(&self, result: &Result<T, E>, attempt: u32) -> RetryDecision {
        (self)(result, attempt)
    }
}

/// Marker trait for error types that can distinguish transient from permanent failures.
///
/// Implement this once on your error type:
/// ```
/// use retryify::IsTransient;
///
/// enum MyError { Timeout, ConnectionReset, BadRequest }
///
/// impl IsTransient for MyError {
///     fn is_transient(&self) -> bool {
///         matches!(self, MyError::Timeout | MyError::ConnectionReset)
///     }
/// }
/// ```
pub trait IsTransient {
    /// Returns `true` if this error is transient and the operation should be retried.
    fn is_transient(&self) -> bool;
}

/// A predicate that retries any `Err(e)` where `e.is_transient()` returns true.
///
/// All `Ok` results are treated as final (Stop).
pub struct OnTransientError;

impl<T, E> RetryPredicate<T, E> for OnTransientError
where
    T: Send + Sync + 'static,
    E: IsTransient + Send + Sync + 'static,
{
    fn should_retry(&self, result: &Result<T, E>, _attempt: u32) -> RetryDecision {
        match result {
            Err(e) if e.is_transient() => RetryDecision::Retry,
            _ => RetryDecision::Stop,
        }
    }
}
