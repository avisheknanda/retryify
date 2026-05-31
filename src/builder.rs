//! Fluent builder API and async retry executor.
//!
//! The builder enforces a two-phase construction: jitter must be selected
//! before any other configuration. This prevents accidentally running
//! production retries with no jitter (a common source of retry storms).

use std::future::Future;
use std::time::Duration;

use crate::backoff::Backoff;
use crate::budget::RetryBudget;
use crate::circuit::CircuitBreaker;
use tokio_util::sync::CancellationToken;
use crate::jitter::{EqualJitter, FullJitter, Jitter, NoJitter};
use crate::predicate::{RetryDecision, RetryPredicate};
use crate::telemetry::{NoopHook, OnRetry, RetryEvent, RetryStats, TracingHook};

/// Error returned when all retry attempts are exhausted or a deadline is exceeded.
///
/// Marked `#[non_exhaustive]`: always include a wildcard arm when matching, so
/// that future variants can be added without breaking your code.
#[derive(Debug)]
#[non_exhaustive]
pub enum RetryError<E> {
    /// The task failed and no more retries are available (max_attempts exhausted).
    TaskFailed(E),
    /// The total timeout elapsed before the task could succeed.
    DeadlineExceeded,
    /// An individual attempt timed out (only surfaces if it was the final attempt).
    AttemptTimeout,
    /// The circuit breaker was open, so the call was rejected without an attempt.
    CircuitOpen,
    /// The cancellation token was triggered before the task could succeed.
    Cancelled,
}

impl<E: std::fmt::Display> std::fmt::Display for RetryError<E> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::TaskFailed(e) => write!(f, "retry exhausted: {e}"),
            Self::DeadlineExceeded => write!(f, "total deadline exceeded"),
            Self::AttemptTimeout => write!(f, "attempt timed out"),
            Self::CircuitOpen => write!(f, "circuit breaker open"),
            Self::Cancelled => write!(f, "retry cancelled"),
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
/// ```no_run
/// use retryify::*;
///
/// # #[tokio::main]
/// # async fn main() {
/// let _ = retry(exponential())
///     .with_full_jitter()
///     .max_attempts(5)
///     .run(
///         |r: &Result<u32, &str>, _| match r {
///             Ok(_) => RetryDecision::Stop,
///             Err(_) => RetryDecision::Retry,
///         },
///         || async { Ok::<u32, &str>(42) },
///     )
///     .await;
/// # }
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
            circuit: None,
            cancel: None,
            hook: Box::new(NoopHook),
        }
    }

    /// Uses [`FullJitter`] — the AWS-recommended default for production.
    pub fn with_full_jitter(self) -> RetryBuilder<B, FullJitter> {
        self.jitter(FullJitter)
    }

    /// Uses [`EqualJitter`] — guarantees at least half the base delay while
    /// still decorrelating retries. Prefer this when you need a minimum spacing
    /// between attempts.
    pub fn with_equal_jitter(self) -> RetryBuilder<B, EqualJitter> {
        self.jitter(EqualJitter)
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
    circuit: Option<CircuitBreaker>,
    cancel: Option<CancellationToken>,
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

    /// Attaches a shared circuit breaker.
    ///
    /// Before each attempt the breaker is consulted: if it is open, the call is
    /// rejected immediately with [`RetryError::CircuitOpen`] and the task is
    /// never invoked. A `Stop` decision records success (closing the breaker);
    /// a `Retry`/`RetryAfter` decision records a failure (advancing it toward
    /// open). Whereas a [`budget`](Self::budget) caps the retry *ratio*, the
    /// breaker stops calls entirely to a dependency that is hard-down.
    pub fn circuit_breaker(mut self, circuit: CircuitBreaker) -> Self {
        self.circuit = Some(circuit);
        self
    }

    /// Attaches a [`CancellationToken`] that aborts the retry sequence.
    ///
    /// The token is checked before each attempt and races against both the
    /// in-flight task and the inter-attempt sleep. If it is cancelled at any of
    /// those points, [`run`](Self::run) returns [`RetryError::Cancelled`]
    /// promptly — useful for graceful shutdown or caller-side request
    /// cancellation. An in-flight attempt is dropped (cancelled) when the token
    /// fires mid-task.
    pub fn cancel_on(mut self, token: CancellationToken) -> Self {
        self.cancel = Some(token);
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
    pub async fn run<T, E, F, Fut, P>(self, predicate: P, task: F) -> Result<T, RetryError<E>>
    where
        F: FnMut() -> Fut,
        Fut: Future<Output = Result<T, E>>,
        P: RetryPredicate<T, E>,
    {
        self.run_with_stats(predicate, task).await.0
    }

    /// Executes the retry loop and also returns aggregated [`RetryStats`].
    ///
    /// Identical behavior to [`run`](Self::run), but additionally reports how many
    /// attempts were made, the total wall-clock time, and how many retries the
    /// budget blocked. The stats are returned regardless of whether the final
    /// result was `Ok` or `Err`.
    pub async fn run_with_stats<T, E, F, Fut, P>(
        self,
        predicate: P,
        mut task: F,
    ) -> (Result<T, RetryError<E>>, RetryStats)
    where
        F: FnMut() -> Fut,
        Fut: Future<Output = Result<T, E>>,
        P: RetryPredicate<T, E>,
    {
        let start = tokio::time::Instant::now();

        let mut last_error: Option<E> = None;
        let mut attempts_made: u32 = 0;
        let mut budget_blocks: u32 = 0;

        let stats = |attempts: u32, blocks: u32| RetryStats {
            total_attempts: attempts,
            total_elapsed: start.elapsed(),
            budget_blocks: blocks,
        };

        for attempt in 0..self.max_attempts {
            // Check total deadline before starting the attempt
            if let Some(total) = self.total_timeout {
                if start.elapsed() >= total {
                    return (
                        Err(RetryError::DeadlineExceeded),
                        stats(attempts_made, budget_blocks),
                    );
                }
            }

            // Bail out early if cancellation has already been requested
            if let Some(ref token) = self.cancel {
                if token.is_cancelled() {
                    return (
                        Err(RetryError::Cancelled),
                        stats(attempts_made, budget_blocks),
                    );
                }
            }

            // Consult the circuit breaker before spending an attempt
            if let Some(ref c) = self.circuit {
                if !c.allow() {
                    let event = RetryEvent {
                        attempt,
                        elapsed: start.elapsed(),
                        decision: RetryDecision::Stop,
                        next_delay: Duration::ZERO,
                        budget_blocked: false,
                    };
                    self.hook.on_retry(&event);
                    return (
                        Err(RetryError::CircuitOpen),
                        stats(attempts_made, budget_blocks),
                    );
                }
            }

            // Execute the attempt, racing it against cancellation if a token is set.
            attempts_made += 1;
            let attempt_outcome = match self.cancel {
                Some(ref token) => {
                    tokio::select! {
                        biased;
                        _ = token.cancelled() => {
                            return (
                                Err(RetryError::Cancelled),
                                stats(attempts_made, budget_blocks),
                            );
                        }
                        o = run_attempt(&mut task, self.per_attempt_timeout) => o,
                    }
                }
                None => run_attempt(&mut task, self.per_attempt_timeout).await,
            };

            let result = match attempt_outcome {
                AttemptOutcome::Completed(r) => r,
                AttemptOutcome::TimedOut => {
                    // Attempt timed out — treat as a retryable failure
                    if let Some(ref c) = self.circuit {
                        c.record_failure();
                    }
                    if attempt + 1 >= self.max_attempts {
                        return (
                            Err(RetryError::AttemptTimeout),
                            stats(attempts_made, budget_blocks),
                        );
                    }

                    // Check total deadline
                    if let Some(total) = self.total_timeout {
                        if start.elapsed() >= total {
                            return (
                                Err(RetryError::DeadlineExceeded),
                                stats(attempts_made, budget_blocks),
                            );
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

                    if cancellable_sleep(delay, &self.cancel).await {
                        return (
                            Err(RetryError::Cancelled),
                            stats(attempts_made, budget_blocks),
                        );
                    }
                    continue;
                }
            };

            // Ask the predicate what to do
            let decision = predicate.should_retry(&result, attempt);

            match decision {
                RetryDecision::Stop => {
                    // Record success in the budget and circuit breaker
                    if let Some(ref b) = self.budget {
                        b.record_success();
                    }
                    if let Some(ref c) = self.circuit {
                        c.record_success();
                    }
                    return (
                        result.map_err(RetryError::TaskFailed),
                        stats(attempts_made, budget_blocks),
                    );
                }
                RetryDecision::Retry | RetryDecision::RetryAfter(_) => {
                    // A retry decision means this attempt is a failure from the
                    // dependency's perspective — advance the breaker.
                    if let Some(ref c) = self.circuit {
                        c.record_failure();
                    }
                    // Last attempt — no more retries
                    if attempt + 1 >= self.max_attempts {
                        return (
                            result.map_err(RetryError::TaskFailed),
                            stats(attempts_made, budget_blocks),
                        );
                    }

                    // Check budget
                    let budget_blocked = if let Some(ref b) = self.budget {
                        !b.try_acquire()
                    } else {
                        false
                    };

                    if budget_blocked {
                        budget_blocks += 1;
                        let event = RetryEvent {
                            attempt,
                            elapsed: start.elapsed(),
                            decision: decision.clone(),
                            next_delay: Duration::ZERO,
                            budget_blocked: true,
                        };
                        self.hook.on_retry(&event);
                        return (
                            result.map_err(RetryError::TaskFailed),
                            stats(attempts_made, budget_blocks),
                        );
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

                    if cancellable_sleep(delay, &self.cancel).await {
                        return (
                            Err(RetryError::Cancelled),
                            stats(attempts_made, budget_blocks),
                        );
                    }
                }
            }
        }

        let result = match last_error {
            Some(e) => Err(RetryError::TaskFailed(e)),
            None => Err(RetryError::DeadlineExceeded),
        };
        (result, stats(attempts_made, budget_blocks))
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

/// The result of running a single attempt.
enum AttemptOutcome<T, E> {
    /// The task produced a result (success or error) within its time budget.
    Completed(Result<T, E>),
    /// A per-attempt timeout elapsed before the task finished.
    TimedOut,
}

/// Runs one attempt, applying the per-attempt timeout if configured.
async fn run_attempt<T, E, F, Fut>(
    task: &mut F,
    per_attempt_timeout: Option<Duration>,
) -> AttemptOutcome<T, E>
where
    F: FnMut() -> Fut,
    Fut: Future<Output = Result<T, E>>,
{
    match per_attempt_timeout {
        Some(pat) => match tokio::time::timeout(pat, task()).await {
            Ok(r) => AttemptOutcome::Completed(r),
            Err(_elapsed) => AttemptOutcome::TimedOut,
        },
        None => AttemptOutcome::Completed(task().await),
    }
}

/// Sleeps for `delay`, returning early if the cancellation token fires.
/// Returns `true` if cancellation interrupted the sleep, `false` otherwise.
async fn cancellable_sleep(delay: Duration, cancel: &Option<CancellationToken>) -> bool {
    match cancel {
        Some(token) => {
            tokio::select! {
                biased;
                _ = token.cancelled() => true,
                _ = tokio::time::sleep(delay) => false,
            }
        }
        None => {
            tokio::time::sleep(delay).await;
            false
        }
    }
}
