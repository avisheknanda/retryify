//! Telemetry hooks for observing retry behavior in production.
//!
//! Wire up metrics, logging, or tracing by implementing [`OnRetry`] or
//! passing a closure to `.on_retry()` on the builder.

use std::time::Duration;

use crate::predicate::RetryDecision;

/// Emitted after each retry attempt, before sleeping.
///
/// Contains all the information needed to emit useful metrics:
/// attempt count, total elapsed time, the decision that triggered
/// the retry, the computed delay, and whether the budget blocked it.
#[derive(Debug, Clone)]
pub struct RetryEvent {
    /// The attempt number that just completed (0-indexed).
    pub attempt: u32,
    /// Wall-clock time elapsed since the first attempt started.
    pub elapsed: Duration,
    /// The predicate's decision for this attempt.
    pub decision: RetryDecision,
    /// The delay that will be applied before the next attempt.
    pub next_delay: Duration,
    /// Whether the retry budget blocked this retry (budget exhausted).
    pub budget_blocked: bool,
}

/// Trait for observing retry events.
///
/// Implement this for custom metrics collectors, or use a closure.
pub trait OnRetry: Send + Sync + 'static {
    /// Called after each failed attempt, before sleeping.
    fn on_retry(&self, event: &RetryEvent);
}

/// Blanket implementation: any `Fn(&RetryEvent)` is an [`OnRetry`] hook.
impl<F> OnRetry for F
where
    F: Fn(&RetryEvent) + Send + Sync + 'static,
{
    fn on_retry(&self, event: &RetryEvent) {
        (self)(event);
    }
}

/// Aggregated statistics for a completed retry sequence.
#[derive(Debug, Clone)]
pub struct RetryStats {
    /// Total number of attempts made (including the final one).
    pub total_attempts: u32,
    /// Total wall-clock time from first attempt to final result.
    pub total_elapsed: Duration,
    /// Number of times the budget blocked a retry.
    pub budget_blocks: u32,
}

/// A tracing-based retry hook that emits structured `warn!` events.
///
/// Activated by calling `.instrument()` on the builder. Events are
/// emitted at `target = "retryify"` with fields: attempt, elapsed_ms,
/// decision, next_delay_ms, budget_blocked.
pub struct TracingHook;

impl OnRetry for TracingHook {
    fn on_retry(&self, event: &RetryEvent) {
        tracing::warn!(
            target: "retryify",
            attempt = event.attempt,
            elapsed_ms = event.elapsed.as_millis() as u64,
            decision = ?event.decision,
            next_delay_ms = event.next_delay.as_millis() as u64,
            budget_blocked = event.budget_blocked,
            "retry attempt"
        );
    }
}

/// No-op hook used when no telemetry is configured.
pub(crate) struct NoopHook;

impl OnRetry for NoopHook {
    fn on_retry(&self, _event: &RetryEvent) {}
}
