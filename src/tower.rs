//! Tower integration — a [`Layer`] that adds retries to any [`Service`].
//!
//! Enabled with the `tower` feature. Wraps an inner service so that calls are
//! retried according to a [`Backoff`] strategy, [`Jitter`], a maximum attempt
//! count, and a [`RetryPredicate`] that inspects each `Result<Response, Error>`.
//!
//! The inner service and the request must both be `Clone`: each retry clones a
//! fresh, ready copy of the service and re-issues a clone of the request. Keep
//! the inner service cheaply cloneable (the tower convention — e.g. wrap shared
//! state in `Arc`).
//!
//! ```no_run
//! use retryify::tower::RetryLayer;
//! use retryify::{exponential, FullJitter, RetryDecision};
//! use tower::{service_fn, ServiceBuilder};
//!
//! let inner = service_fn(|req: u32| async move { Ok::<u32, &'static str>(req * 2) });
//!
//! let svc = ServiceBuilder::new()
//!     .layer(RetryLayer::new(
//!         exponential().build(),
//!         FullJitter,
//!         5,
//!         |result: &Result<u32, &'static str>, _attempt: u32| match result {
//!             Err(_) => RetryDecision::Retry,
//!             Ok(_) => RetryDecision::Stop,
//!         },
//!     ))
//!     .service(inner);
//! ```

use std::future::poll_fn;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};

use tower::{Layer, Service};

use crate::backoff::Backoff;
use crate::jitter::Jitter;
use crate::predicate::{RetryDecision, RetryPredicate};

struct Config {
    max_attempts: u32,
    backoff: Box<dyn Backoff>,
    jitter: Box<dyn Jitter>,
}

/// A tower [`Layer`] that wraps a service with retry behavior.
pub struct RetryLayer<P> {
    config: Arc<Config>,
    predicate: P,
}

impl<P> RetryLayer<P> {
    /// Creates a retry layer.
    ///
    /// - `backoff`: base delay strategy (jitter is applied on top)
    /// - `jitter`: decorrelation strategy; use `FullJitter` in production
    /// - `max_attempts`: total attempts including the first
    /// - `predicate`: decides Retry / RetryAfter / Stop per response
    pub fn new<B, J>(backoff: B, jitter: J, max_attempts: u32, predicate: P) -> Self
    where
        B: Backoff,
        J: Jitter,
    {
        Self {
            config: Arc::new(Config {
                max_attempts,
                backoff: Box::new(backoff),
                jitter: Box::new(jitter),
            }),
            predicate,
        }
    }
}

impl<P: Clone> Clone for RetryLayer<P> {
    fn clone(&self) -> Self {
        Self {
            config: self.config.clone(),
            predicate: self.predicate.clone(),
        }
    }
}

impl<S, P: Clone> Layer<S> for RetryLayer<P> {
    type Service = RetryService<S, P>;

    fn layer(&self, inner: S) -> Self::Service {
        RetryService {
            inner,
            config: self.config.clone(),
            predicate: self.predicate.clone(),
        }
    }
}

/// The [`Service`] produced by [`RetryLayer`].
pub struct RetryService<S, P> {
    inner: S,
    config: Arc<Config>,
    predicate: P,
}

impl<S: Clone, P: Clone> Clone for RetryService<S, P> {
    fn clone(&self) -> Self {
        Self {
            inner: self.inner.clone(),
            config: self.config.clone(),
            predicate: self.predicate.clone(),
        }
    }
}

impl<S, P, Req> Service<Req> for RetryService<S, P>
where
    S: Service<Req> + Clone + Send + 'static,
    S::Future: Send,
    S::Response: Send,
    S::Error: Send,
    Req: Clone + Send + 'static,
    P: RetryPredicate<S::Response, S::Error> + Clone + Send + 'static,
{
    type Response = S::Response;
    type Error = S::Error;
    type Future = Pin<Box<dyn Future<Output = Result<S::Response, S::Error>> + Send>>;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.inner.poll_ready(cx)
    }

    fn call(&mut self, req: Req) -> Self::Future {
        let base = self.inner.clone();
        let config = self.config.clone();
        let predicate = self.predicate.clone();

        Box::pin(async move {
            let mut last: Option<Result<S::Response, S::Error>> = None;

            for attempt in 0..config.max_attempts.max(1) {
                let mut svc = base.clone();
                poll_fn(|cx| svc.poll_ready(cx)).await?;
                let result = svc.call(req.clone()).await;

                match predicate.should_retry(&result, attempt) {
                    RetryDecision::Stop => return result,
                    decision @ (RetryDecision::Retry | RetryDecision::RetryAfter(_)) => {
                        if attempt + 1 >= config.max_attempts.max(1) {
                            return result;
                        }
                        let base_delay = config.backoff.next(attempt);
                        let jittered = config.jitter.apply(base_delay);
                        let delay = match decision {
                            RetryDecision::RetryAfter(min) => jittered.max(min),
                            _ => jittered,
                        };
                        last = Some(result);
                        tokio::time::sleep(delay).await;
                    }
                }
            }

            // Unreachable in practice: the loop always returns on the final
            // attempt. Returning the last observed result keeps this total.
            last.expect("retry loop produced no result")
        })
    }
}
