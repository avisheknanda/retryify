use std::time::Duration;

use retryify::*;

#[derive(Debug, Clone)]
struct Response {
    status: u16,
    body: String,
}

#[derive(Debug)]
#[allow(dead_code)]
enum ServiceError {
    Timeout,
    ConnectionReset,
    InvalidInput,
}

impl std::fmt::Display for ServiceError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{:?}", self)
    }
}

impl IsTransient for ServiceError {
    fn is_transient(&self) -> bool {
        matches!(self, Self::Timeout | Self::ConnectionReset)
    }
}

async fn call_service() -> Result<Response, ServiceError> {
    Ok(Response {
        status: 200,
        body: "ok".into(),
    })
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    tracing_subscriber::fmt::init();

    // Create a shared budget across retry sites
    let shared_budget = RetryBudget::shared()
        .ratio(0.2)
        .min_per_second(1.0)
        .window(Duration::from_secs(60))
        .build();

    let result = retry(
        exponential()
            .base(Duration::from_millis(100))
            .multiplier(2.0)
            .max(Duration::from_secs(30)),
    )
    .with_full_jitter()
    .max_attempts(5)
    .per_attempt_timeout(Duration::from_secs(5))
    .total_timeout(Duration::from_secs(30))
    .budget(shared_budget.clone())
    .on_retry(|event: &RetryEvent| {
        eprintln!(
            "retry attempt={} elapsed={:?} decision={:?} next_delay={:?}",
            event.attempt, event.elapsed, event.decision, event.next_delay
        );
    })
    .instrument()
    .run(
        |result: &Result<Response, ServiceError>, _attempt| match result {
            Ok(r) if r.status == 429 => RetryDecision::RetryAfter(Duration::from_secs(1)),
            Ok(r) if r.status >= 500 => RetryDecision::Retry,
            Err(e) if e.is_transient() => RetryDecision::Retry,
            _ => RetryDecision::Stop,
        },
        || async { call_service().await },
    )
    .await;

    match result {
        Ok(resp) => println!("Success: {} {}", resp.status, resp.body),
        Err(RetryError::TaskFailed(e)) => eprintln!("Failed: {e}"),
        Err(RetryError::DeadlineExceeded) => eprintln!("Total deadline exceeded"),
        Err(RetryError::AttemptTimeout) => eprintln!("Final attempt timed out"),
        Err(RetryError::CircuitOpen) => eprintln!("Circuit breaker open"),
        Err(RetryError::Cancelled) => eprintln!("Retry cancelled"),
        Err(_) => eprintln!("Unknown retry error"),
    }

    Ok(())
}
