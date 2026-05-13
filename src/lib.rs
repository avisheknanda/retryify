//! # retryify
//!
//! Production-grade async retry with shared budgets, jittered backoff, and per-attempt timeouts.
//!
//! `retryify` is a resilience primitive for distributed systems. It goes beyond simple retry loops
//! by providing:
//!
//! - **Shared retry budgets** that prevent retry storms across all callers of a dependency
//! - **Jittered backoff** to decorrelate retry waves (AWS-recommended full jitter by default)
//! - **Dual timeouts** — per-attempt and total — with proper deadline clamping
//! - **Rich predicates** that inspect `&Result<T, E>`, not just errors (handles HTTP 429, partial success)
//! - **Telemetry hooks** for metrics, logging, and tracing integration
//!
//! ## Quick start
//!
//! ```ignore
//! use retryify::*;
//! use std::time::Duration;
//!
//! let result = retry(exponential())
//!     .with_full_jitter()
//!     .max_attempts(5)
//!     .per_attempt_timeout(Duration::from_secs(5))
//!     .run(
//!         |result: &Result<String, MyError>, _attempt| match result {
//!             Err(e) if e.is_transient() => RetryDecision::Retry,
//!             _ => RetryDecision::Stop,
//!         },
//!         || async { do_work().await },
//!     )
//!     .await?;
//! ```

pub mod backoff;
pub mod budget;
pub mod builder;
pub mod jitter;
pub mod predicate;
pub mod telemetry;

pub use backoff::{constant, exponential, linear, Backoff, ConstantBackoff, LinearBackoff};
pub use budget::RetryBudget;
pub use builder::{retry, RetryBuilder, RetryBuilderNoJitter, RetryError};
pub use jitter::{EqualJitter, FullJitter, Jitter, NoJitter};
pub use predicate::{IsTransient, OnTransientError, RetryDecision, RetryPredicate};
pub use telemetry::{OnRetry, RetryEvent, RetryStats, TracingHook};
