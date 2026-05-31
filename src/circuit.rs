//! Circuit breaker — fail fast when a dependency is hard-down.
//!
//! A retry budget caps the *ratio* of retries to successes, but it still lets
//! every caller make its first attempt against a dependency that is completely
//! unavailable. A circuit breaker closes that gap: once a dependency trips the
//! breaker, calls are rejected immediately — without even the first attempt —
//! until a cooldown elapses and a single probe is allowed through to test
//! recovery.
//!
//! Like [`RetryBudget`](crate::budget::RetryBudget), a [`CircuitBreaker`] is
//! cloneable and shares one state across every retry site that holds a clone.

use std::sync::Arc;
use std::time::Duration;

use parking_lot::Mutex;

/// The observable state of a [`CircuitBreaker`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CircuitState {
    /// Calls flow normally; consecutive failures are being counted.
    Closed,
    /// Calls are rejected immediately until the cooldown elapses.
    Open,
    /// The cooldown has elapsed; a single probe call is permitted to test recovery.
    HalfOpen,
}

/// A shared, cloneable circuit breaker backed by `Arc<Mutex<_>>`.
///
/// Clone it to share one breaker across multiple retry sites guarding the same
/// dependency. When the breaker is open, [`RetryBuilder::run`](crate::builder::RetryBuilder::run)
/// returns [`RetryError::CircuitOpen`](crate::builder::RetryError::CircuitOpen)
/// without invoking the task.
#[derive(Clone)]
pub struct CircuitBreaker {
    inner: Arc<Mutex<Inner>>,
}

/// Builder for a [`CircuitBreaker`].
pub struct CircuitBreakerBuilder {
    failure_threshold: u32,
    cooldown: Duration,
}

impl CircuitBreaker {
    /// Creates a builder with sensible defaults: trips after 5 consecutive
    /// failures, stays open for 30 seconds before probing.
    pub fn builder() -> CircuitBreakerBuilder {
        CircuitBreakerBuilder {
            failure_threshold: 5,
            cooldown: Duration::from_secs(30),
        }
    }

    /// Returns whether a call should be allowed right now, performing any state
    /// transition that the current time warrants.
    ///
    /// - `Closed` → always allowed.
    /// - `Open` → allowed only once the cooldown has elapsed, at which point the
    ///   breaker moves to `HalfOpen` and this single caller becomes the probe.
    /// - `HalfOpen` → allowed only if no probe is already in flight.
    pub fn allow(&self) -> bool {
        let mut inner = self.inner.lock();
        match inner.state {
            State::Closed { .. } => true,
            State::Open { until } => {
                if now() >= until {
                    inner.state = State::HalfOpen { probing: true };
                    true
                } else {
                    false
                }
            }
            State::HalfOpen { probing } => {
                if probing {
                    false
                } else {
                    inner.state = State::HalfOpen { probing: true };
                    true
                }
            }
        }
    }

    /// Records a successful call, closing the breaker and clearing the failure count.
    pub fn record_success(&self) {
        let mut inner = self.inner.lock();
        inner.state = State::Closed { failures: 0 };
    }

    /// Records a failed call.
    ///
    /// In `Closed`, increments the consecutive-failure count and trips to `Open`
    /// once it reaches the threshold. In `HalfOpen`, a failed probe re-opens the
    /// breaker for another cooldown.
    pub fn record_failure(&self) {
        let mut inner = self.inner.lock();
        let threshold = inner.failure_threshold;
        let cooldown = inner.cooldown;
        match inner.state {
            State::Closed { failures } => {
                let failures = failures + 1;
                if failures >= threshold {
                    inner.state = State::Open {
                        until: now() + cooldown,
                    };
                } else {
                    inner.state = State::Closed { failures };
                }
            }
            State::HalfOpen { .. } => {
                inner.state = State::Open {
                    until: now() + cooldown,
                };
            }
            State::Open { .. } => {}
        }
    }

    /// Returns the current externally-visible state. Primarily for telemetry and tests.
    pub fn state(&self) -> CircuitState {
        match self.inner.lock().state {
            State::Closed { .. } => CircuitState::Closed,
            State::Open { .. } => CircuitState::Open,
            State::HalfOpen { .. } => CircuitState::HalfOpen,
        }
    }
}

impl CircuitBreakerBuilder {
    /// Sets the number of consecutive failures that trips the breaker open.
    pub fn failure_threshold(mut self, n: u32) -> Self {
        self.failure_threshold = n;
        self
    }

    /// Sets how long the breaker stays open before allowing a probe.
    pub fn cooldown(mut self, d: Duration) -> Self {
        self.cooldown = d;
        self
    }

    /// Builds the shared [`CircuitBreaker`].
    pub fn build(self) -> CircuitBreaker {
        CircuitBreaker {
            inner: Arc::new(Mutex::new(Inner {
                state: State::Closed { failures: 0 },
                failure_threshold: self.failure_threshold.max(1),
                cooldown: self.cooldown,
            })),
        }
    }
}

struct Inner {
    state: State,
    failure_threshold: u32,
    cooldown: Duration,
}

#[derive(Clone, Copy)]
enum State {
    Closed { failures: u32 },
    Open { until: tokio::time::Instant },
    HalfOpen { probing: bool },
}

fn now() -> tokio::time::Instant {
    tokio::time::Instant::now()
}
