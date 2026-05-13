//! Fluent builder API and async retry executor.
//!
//! The builder enforces a two-phase construction: jitter must be selected
//! before any other configuration. This prevents accidentally running
//! production retries with no jitter (a common source of retry storms).

use std::future::Future;
use std::time::Duration;

use crate::backoff::Backoff;
use crate::budget::RetryBudget;
use crate::jitter::{FullJitter, Jitter, NoJitter};
use crate::predicate::{RetryDecision, RetryPredicate};
use crate::telemetry::{NoopHook, OnRetry, RetryEvent, TracingHook};

/// Error returned when all retry attempts are exhausted or a deadline is exceeded.
#[derive(Debug)]
pub enum RetryError<E> {
    /// The task failed and no more retries are available (max_attempts exhausted).
    TaskFailed(E),
    /// The total timeout elapsed before the task could succeed.
    DeadlineExceeded,
    /// An individual attempt timed out (only surfaces if it was the final attempt).
    AttemptTimeout,
}

impl<E: std::fmt::Display> std::fmt::Display for RetryError<E> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::TaskFailed(e) => write!(f, "retry exhausted: {e}"),
            Self::DeadlineExceeded => write!(f, "total deadline exceeded"),
            Self::AttemptTimeout => write!(f, "attempt timed out"),
        }
    }
}

impl<E: std::fmt::Debug + std::fmt::Display> std::error::Error for RetryError<E> {}

/// Initial builder state — jitter has not been selected yet.
///
/// You must call `.with_full_jitter()`, `.without_jitter()`, or `.jitter(j)`
/// before configuring retries. This compile-time enforcement prevents
/// accidentally deploying correlated retries to production.
pub struct RetryBuilderNoJitter<B> {
    backoff: B,
}

/// Creates a [`RetryBuilderNoJitter`] with the given backoff strategy.
///
/// This is the entry point to the retry builder API:
/// ```ignore
/// retry(exponential())
///     .with_full_jitter()
///     .max_attempts(5)
///     .run(predicate, || async { ... })
///     .await
/// ```
pub fn retry<B: Backoff>(backoff: B) -> RetryBuilderNoJitter<B> {
    RetryBuilderNoJitter { backoff }
}

impl<B: Backoff> RetryBuilderNoJitter<B> {
    /// Applies a custom jitter strategy.
    pub fn jitter<J: Jitter>(self, j: J) -> RetryBuilder<B, J> {
        RetryBuilder {
            backoff: self.backoff,
            jitter: j,
            max_attempts: 3,
            per_attempt_timeout: None,
            total_timeout: None,
            budget: None,
            hook: Box::new(NoopHook),
        }
    }

    /// Uses [`FullJitter`] — the AWS-recommended default for production.
    pub fn with_full_jitter(self) -> RetryBuilder<B, FullJitter> {
        self.jitter(FullJitter)
    }

    /// Uses [`NoJitter`] — only appropriate for deterministic tests.
    pub fn without_jitter(self) -> RetryBuilder<B, NoJitter> {
        self.jitter(NoJitter)
    }
}

/// Fully-configured retry builder. Call `.run()` to execute.
pub struct RetryBuilder<B, J> {
    backoff: B,
    jitter: J,
    max_attempts: u32,
    per_attempt_timeout: Option<Duration>,
    total_timeout: Option<Duration>,
    budget: Option<RetryBudget>,
    hook: Box<dyn OnRetry>,
}

impl<B: Backoff, J: Jitter> RetryBuilder<B, J> {
    /// Sets the maximum number of attempts (including the initial one).
    /// Defaults to 3.
    pub fn max_attempts(mut self, n: u32) -> Self {
        self.max_attempts = n;
        self
    }

    /// Sets a timeout for each individual attempt.
    ///
    /// If an attempt exceeds this duration it is cancelled via `tokio::time::timeout`
    /// and counts as a failed attempt eligible for retry.
    pub fn per_attempt_timeout(mut self, d: Duration) -> Self {
        self.per_attempt_timeout = Some(d);
        self
    }

    /// Sets the total deadline for the entire retry sequence.
    ///
    /// Once elapsed, no further attempts are made and `RetryError::DeadlineExceeded`
    /// is returned. The sleep between attempts is clamped so it never exceeds
    /// the remaining budget.
    pub fn total_timeout(mut self, d: Duration) -> Self {
        self.total_timeout = Some(d);
        self
    }

    /// Attaches a shared retry budget.
    ///
    /// When the budget is exhausted, retries stop immediately regardless of
    /// the predicate's decision. This is the key mechanism for preventing
    /// retry storms in production.
    pub fn budget(mut self, budget: RetryBudget) -> Self {
        self.budget = Some(budget);
        self
    }

    /// Registers a hook that fires after each retry decision.
    pub fn on_retry<H: OnRetry>(mut self, hook: H) -> Self {
        self.hook = Box::new(hook);
        self
    }

    /// Enables tracing integration, emitting structured `warn!` events at `target = "retryify"`.
    pub fn instrument(mut self) -> Self {
        self.hook = Box::new(TracingHook);
        self
    }

    /// Executes the retry loop.
    ///
    /// - `predicate`: inspects `&Result<T, E>` after each attempt to decide Retry/Stop/RetryAfter
    /// - `task`: the async operation to retry; called fresh on each attempt
    pub async fn run<T, E, F, Fut, P>(self, predicate: P, mut task: F) -> Result<T, RetryError<E>>
    where
        F: FnMut() -> Fut,
        Fut: Future<Output = Result<T, E>>,
        P: RetryPredicate<T, E>,
    {
        let start = tokio::time::Instant::now();

        let mut last_error: Option<E> = None;

        for attempt in 0..self.max_attempts {
            // Check total deadline before starting the attempt
            if let Some(total) = self.total_timeout {
                if start.elapsed() >= total {
                    return Err(RetryError::DeadlineExceeded);
                }
            }

            // Execute the attempt, optionally with a per-attempt timeout
            let result = if let Some(pat) = self.per_attempt_timeout {
                match tokio::time::timeout(pat, task()).await {
                    Ok(r) => r,
                    Err(_elapsed) => {
                        // Attempt timed out — treat as a retryable failure
                        if attempt + 1 >= self.max_attempts {
                            return Err(RetryError::AttemptTimeout);
                        }

                        // Check total deadline
                        if let Some(total) = self.total_timeout {
                            if start.elapsed() >= total {
                                return Err(RetryError::DeadlineExceeded);
                            }
                        }

                        // Compute delay and sleep
                        let base_delay = self.backoff.next(attempt);
                        let jittered = self.jitter.apply(base_delay);
                        let delay = clamp_to_remaining(jittered, start, self.total_timeout);

                        let event = RetryEvent {
                            attempt,
                            elapsed: start.elapsed(),
                            decision: RetryDecision::Retry,
                            next_delay: delay,
                            budget_blocked: false,
                        };
                        self.hook.on_retry(&event);

                        tokio::time::sleep(delay).await;
                        continue;
                    }
                }
            } else {
                task().await
            };

            // Ask the predicate what to do
            let decision = predicate.should_retry(&result, attempt);

            match decision {
                RetryDecision::Stop => {
                    // Record success in the budget
                    if let Some(ref b) = self.budget {
                        b.record_success();
                    }
                    return result.map_err(RetryError::TaskFailed);
                }
                RetryDecision::Retry | RetryDecision::RetryAfter(_) => {
                    // Last attempt — no more retries
                    if attempt + 1 >= self.max_attempts {
                        return result.map_err(RetryError::TaskFailed);
                    }

                    // Check budget
                    let budget_blocked = if let Some(ref b) = self.budget {
                        !b.try_acquire()
                    } else {
                        false
                    };

                    if budget_blocked {
                        let event = RetryEvent {
                            attempt,
                            elapsed: start.elapsed(),
                            decision: decision.clone(),
                            next_delay: Duration::ZERO,
                            budget_blocked: true,
                        };
                        self.hook.on_retry(&event);
                        return result.map_err(RetryError::TaskFailed);
                    }

                    // Compute delay
                    let base_delay = self.backoff.next(attempt);
                    let jittered = self.jitter.apply(base_delay);
                    let delay = match &decision {
                        RetryDecision::RetryAfter(min) => jittered.max(*min),
                        _ => jittered,
                    };
                    let delay = clamp_to_remaining(delay, start, self.total_timeout);

                    let event = RetryEvent {
                        attempt,
                        elapsed: start.elapsed(),
                        decision: decision.clone(),
                        next_delay: delay,
                        budget_blocked: false,
                    };
                    self.hook.on_retry(&event);

                    // Stash error for potential return
                    if let Err(e) = result {
                        last_error = Some(e);
                    }

                    tokio::time::sleep(delay).await;
                }
            }
        }

        match last_error {
            Some(e) => Err(RetryError::TaskFailed(e)),
            None => Err(RetryError::DeadlineExceeded),
        }
    }
}

fn clamp_to_remaining(
    delay: Duration,
    start: tokio::time::Instant,
    total_timeout: Option<Duration>,
) -> Duration {
    match total_timeout {
        Some(total) => {
            let elapsed = start.elapsed();
            if elapsed >= total {
                Duration::ZERO
            } else {
                let remaining = total - elapsed;
                delay.min(remaining)
            }
        }
        None => delay,
    }
}
