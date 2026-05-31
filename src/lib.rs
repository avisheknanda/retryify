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
//! ```no_run
//! use retryify::*;
//! use std::time::Duration;
//!
//! #[derive(Debug)]
//! struct MyError;
//! impl std::fmt::Display for MyError {
//!     fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
//!         write!(f, "my error")
//!     }
//! }
//! impl MyError {
//!     fn is_transient(&self) -> bool { true }
//! }
//!
//! async fn do_work() -> Result<String, MyError> { Ok("ok".into()) }
//!
//! # #[tokio::main]
//! # async fn main() -> Result<(), Box<dyn std::error::Error>> {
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
//! # Ok(())
//! # }
//! ```

pub mod backoff;
pub mod budget;
pub mod builder;
pub mod circuit;
pub mod jitter;
pub mod predicate;
pub mod telemetry;
#[cfg(feature = "tower")]
pub mod tower;

pub use backoff::{constant, exponential, linear, Backoff, ConstantBackoff, LinearBackoff};
pub use budget::RetryBudget;
pub use builder::{retry, RetryBuilder, RetryBuilderNoJitter, RetryError};
pub use circuit::{CircuitBreaker, CircuitState};
pub use jitter::{EqualJitter, FullJitter, Jitter, NoJitter, SeededJitter};
pub use predicate::{IsTransient, OnTransientError, RetryDecision, RetryPredicate};
pub use telemetry::{OnRetry, RetryEvent, RetryStats, TracingHook};
