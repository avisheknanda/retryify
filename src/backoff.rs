//! Backoff strategies: exponential, linear, and constant.

use std::time::Duration;

/// Trait for computing the delay before the next retry attempt.
///
/// Implementations must be thread-safe and stateless — the attempt number
/// is passed in so the same `Backoff` instance can be shared or reused.
pub trait Backoff: Send + Sync + 'static {
    /// Returns the base delay for the given attempt (0-indexed).
    /// Jitter is applied separately after this call.
    fn next(&self, attempt: u32) -> Duration;
}

/// Exponential backoff: `base * multiplier^attempt`, capped at `max`.
///
/// This is the recommended default for network retries. The exponential
/// growth ensures rapid backpressure under sustained failures while the
/// cap prevents absurdly long waits.
pub struct ExponentialBackoff {
    base: Duration,
    multiplier: f64,
    max: Duration,
}

/// Builder for [`ExponentialBackoff`].
pub struct ExponentialBackoffBuilder {
    base: Duration,
    multiplier: f64,
    max: Duration,
}

/// Creates a new [`ExponentialBackoffBuilder`] with sensible defaults:
/// base = 100ms, multiplier = 2.0, max = 30s.
pub fn exponential() -> ExponentialBackoffBuilder {
    ExponentialBackoffBuilder {
        base: Duration::from_millis(100),
        multiplier: 2.0,
        max: Duration::from_secs(30),
    }
}

impl ExponentialBackoffBuilder {
    /// Sets the initial delay before the first retry.
    pub fn base(mut self, base: Duration) -> Self {
        self.base = base;
        self
    }

    /// Sets the growth factor applied per attempt.
    pub fn multiplier(mut self, multiplier: f64) -> Self {
        self.multiplier = multiplier;
        self
    }

    /// Sets the maximum delay cap.
    pub fn max(mut self, max: Duration) -> Self {
        self.max = max;
        self
    }

    /// Builds the [`ExponentialBackoff`] strategy.
    pub fn build(self) -> ExponentialBackoff {
        ExponentialBackoff {
            base: self.base,
            multiplier: self.multiplier,
            max: self.max,
        }
    }
}

impl Backoff for ExponentialBackoff {
    fn next(&self, attempt: u32) -> Duration {
        let factor = self.multiplier.powi(attempt as i32);
        let delay = self.base.mul_f64(factor);
        if delay > self.max {
            self.max
        } else {
            delay
        }
    }
}

impl Backoff for ExponentialBackoffBuilder {
    fn next(&self, attempt: u32) -> Duration {
        let built = ExponentialBackoff {
            base: self.base,
            multiplier: self.multiplier,
            max: self.max,
        };
        built.next(attempt)
    }
}

/// Linear backoff: `base + step * attempt`.
///
/// Useful when you want predictable, evenly-spaced growth in delay.
pub struct LinearBackoff {
    base: Duration,
    step: Duration,
}

/// Creates a [`LinearBackoff`] with the given base delay and per-attempt step.
pub fn linear(base: Duration, step: Duration) -> LinearBackoff {
    LinearBackoff { base, step }
}

impl Backoff for LinearBackoff {
    fn next(&self, attempt: u32) -> Duration {
        self.base + self.step * attempt
    }
}

/// Constant backoff: always returns the same delay regardless of attempt number.
///
/// Appropriate for idempotent operations where you simply want a fixed
/// pause between retries with no escalation.
pub struct ConstantBackoff {
    delay: Duration,
}

/// Creates a [`ConstantBackoff`] that always waits the given duration.
pub fn constant(delay: Duration) -> ConstantBackoff {
    ConstantBackoff { delay }
}

impl Backoff for ConstantBackoff {
    fn next(&self, _attempt: u32) -> Duration {
        self.delay
    }
}
