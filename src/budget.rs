//! Retry budget — a shared token bucket that prevents retry storms.
//!
//! A retry budget limits the ratio of retries to successes across all retry
//! sites sharing the same budget instance. This is critical in distributed
//! systems: without a budget, a single failing dependency can cause every
//! caller to retry simultaneously, amplifying load by `max_attempts`x.

use std::sync::Arc;
use std::time::Duration;

use parking_lot::Mutex;

/// A shared retry budget backed by an `Arc<Mutex<TokenBucket>>`.
///
/// Clone this to share the same budget across multiple retry sites.
/// When tokens are exhausted, retries are blocked regardless of what
/// the predicate says — this is a hard stop to prevent retry storms.
#[derive(Clone)]
pub struct RetryBudget {
    inner: Arc<Mutex<TokenBucket>>,
}

/// Builder for constructing a [`RetryBudget`].
pub struct RetryBudgetBuilder {
    ratio: f64,
    min_per_second: f64,
    window: Duration,
}

impl RetryBudget {
    /// Creates a builder for a shared retry budget.
    pub fn shared() -> RetryBudgetBuilder {
        RetryBudgetBuilder {
            ratio: 0.2,
            min_per_second: 1.0,
            window: Duration::from_secs(60),
        }
    }

    /// Records a successful request, depositing tokens proportional to the configured ratio.
    pub fn record_success(&self) {
        let mut inner = self.inner.lock();
        inner.refill_time_based();
        inner.tokens += inner.ratio;
        if inner.tokens > inner.max_tokens {
            inner.tokens = inner.max_tokens;
        }
    }

    /// Attempts to acquire a token for a retry. Returns `false` if the budget is exhausted.
    pub fn try_acquire(&self) -> bool {
        let mut inner = self.inner.lock();
        inner.refill_time_based();
        if inner.tokens >= 1.0 {
            inner.tokens -= 1.0;
            true
        } else {
            false
        }
    }
}

impl RetryBudgetBuilder {
    /// Sets the ratio of retry tokens deposited per success.
    /// A ratio of 0.2 means 20 retries are allowed per 100 successes.
    pub fn ratio(mut self, ratio: f64) -> Self {
        self.ratio = ratio;
        self
    }

    /// Sets the minimum token refill rate per second.
    /// This floor prevents starvation during low-traffic periods.
    pub fn min_per_second(mut self, rate: f64) -> Self {
        self.min_per_second = rate;
        self
    }

    /// Sets the sliding window duration for token accounting.
    pub fn window(mut self, window: Duration) -> Self {
        self.window = window;
        self
    }

    /// Builds the shared [`RetryBudget`].
    pub fn build(self) -> RetryBudget {
        let max_tokens = self.ratio * 100.0;
        RetryBudget {
            inner: Arc::new(Mutex::new(TokenBucket {
                tokens: max_tokens,
                max_tokens,
                ratio: self.ratio,
                min_per_second: self.min_per_second,
                last_refill: now_instant(),
            })),
        }
    }
}

struct TokenBucket {
    tokens: f64,
    max_tokens: f64,
    ratio: f64,
    min_per_second: f64,
    last_refill: tokio::time::Instant,
}

impl TokenBucket {
    fn refill_time_based(&mut self) {
        let now = now_instant();
        let elapsed = now.duration_since(self.last_refill);
        if elapsed.is_zero() {
            return;
        }
        self.last_refill = now;
        let refill = self.min_per_second * elapsed.as_secs_f64();
        self.tokens += refill;
        if self.tokens > self.max_tokens {
            self.tokens = self.max_tokens;
        }
    }
}

fn now_instant() -> tokio::time::Instant {
    tokio::time::Instant::now()
}
