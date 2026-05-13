use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::Arc;
use std::time::Duration;

use retryify::*;

#[tokio::test]
async fn succeeds_on_first_attempt() {
    let calls = Arc::new(AtomicU32::new(0));
    let calls_clone = calls.clone();

    let result = retry(constant(Duration::from_millis(10)))
        .without_jitter()
        .max_attempts(5)
        .run(
            |result: &Result<u32, &str>, _| match result {
                Ok(_) => RetryDecision::Stop,
                Err(_) => RetryDecision::Retry,
            },
            || {
                let c = calls_clone.clone();
                async move {
                    c.fetch_add(1, Ordering::SeqCst);
                    Ok::<u32, &str>(42)
                }
            },
        )
        .await;

    assert_eq!(result.unwrap(), 42);
    assert_eq!(calls.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn retries_until_success() {
    let calls = Arc::new(AtomicU32::new(0));
    let calls_clone = calls.clone();

    let result = retry(constant(Duration::from_millis(1)))
        .without_jitter()
        .max_attempts(5)
        .run(
            |result: &Result<u32, &str>, _| match result {
                Ok(_) => RetryDecision::Stop,
                Err(_) => RetryDecision::Retry,
            },
            || {
                let c = calls_clone.clone();
                async move {
                    let n = c.fetch_add(1, Ordering::SeqCst);
                    if n < 2 {
                        Err("not yet")
                    } else {
                        Ok(99)
                    }
                }
            },
        )
        .await;

    assert_eq!(result.unwrap(), 99);
    assert_eq!(calls.load(Ordering::SeqCst), 3);
}

#[tokio::test]
async fn exhausts_max_attempts() {
    let calls = Arc::new(AtomicU32::new(0));
    let calls_clone = calls.clone();

    let result = retry(constant(Duration::from_millis(1)))
        .without_jitter()
        .max_attempts(3)
        .run(
            |_: &Result<u32, &str>, _| RetryDecision::Retry,
            || {
                let c = calls_clone.clone();
                async move {
                    c.fetch_add(1, Ordering::SeqCst);
                    Err::<u32, &str>("always fails")
                }
            },
        )
        .await;

    assert!(matches!(
        result,
        Err(RetryError::TaskFailed("always fails"))
    ));
    assert_eq!(calls.load(Ordering::SeqCst), 3);
}

#[tokio::test(start_paused = true)]
async fn total_timeout_stops_retries() {
    let calls = Arc::new(AtomicU32::new(0));
    let calls_clone = calls.clone();

    let result = retry(constant(Duration::from_secs(10)))
        .without_jitter()
        .max_attempts(100)
        .total_timeout(Duration::from_secs(25))
        .run(
            |_: &Result<u32, String>, _| RetryDecision::Retry,
            || {
                let c = calls_clone.clone();
                async move {
                    c.fetch_add(1, Ordering::SeqCst);
                    Err::<u32, String>("timeout test".into())
                }
            },
        )
        .await;

    assert!(matches!(result, Err(RetryError::DeadlineExceeded)));
    // With 10s backoff and 25s total: attempt 0 at t=0, sleep 10s, attempt 1 at t=10, sleep 10s,
    // attempt 2 at t=20, sleep clamped to 5s, deadline hit at t=25
    let count = calls.load(Ordering::SeqCst);
    assert!((2..=3).contains(&count), "calls={count}");
}

#[tokio::test(start_paused = true)]
async fn retry_after_overrides_backoff_delay() {
    let calls = Arc::new(AtomicU32::new(0));
    let calls_clone = calls.clone();

    let start = tokio::time::Instant::now();

    let _ = retry(constant(Duration::from_millis(100)))
        .without_jitter()
        .max_attempts(2)
        .run(
            |_: &Result<u32, &str>, _| RetryDecision::RetryAfter(Duration::from_secs(5)),
            || {
                let c = calls_clone.clone();
                async move {
                    c.fetch_add(1, Ordering::SeqCst);
                    Err::<u32, &str>("fail")
                }
            },
        )
        .await;

    let elapsed = start.elapsed();
    // RetryAfter(5s) > constant(100ms), so delay should be ~5s
    assert!(elapsed >= Duration::from_secs(5));
    assert_eq!(calls.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn budget_exhaustion_stops_retries() {
    let budget = RetryBudget::shared()
        .ratio(0.0)
        .min_per_second(0.0)
        .window(Duration::from_secs(60))
        .build();

    // Drain all tokens
    while budget.try_acquire() {}

    let calls = Arc::new(AtomicU32::new(0));
    let calls_clone = calls.clone();

    let result = retry(constant(Duration::from_millis(1)))
        .without_jitter()
        .max_attempts(10)
        .budget(budget)
        .run(
            |_: &Result<u32, &str>, _| RetryDecision::Retry,
            || {
                let c = calls_clone.clone();
                async move {
                    c.fetch_add(1, Ordering::SeqCst);
                    Err::<u32, &str>("budget test")
                }
            },
        )
        .await;

    assert!(matches!(result, Err(RetryError::TaskFailed("budget test"))));
    // Only 1 attempt: the first attempt runs, then budget blocks the retry
    assert_eq!(calls.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn predicate_on_ok_variant() {
    let calls = Arc::new(AtomicU32::new(0));
    let calls_clone = calls.clone();

    #[derive(Debug, Clone)]
    struct Response {
        status: u16,
    }

    let result = retry(constant(Duration::from_millis(1)))
        .without_jitter()
        .max_attempts(5)
        .run(
            |result: &Result<Response, &str>, _| match result {
                Ok(r) if r.status == 429 => RetryDecision::RetryAfter(Duration::from_millis(10)),
                Ok(r) if r.status >= 500 => RetryDecision::Retry,
                Ok(_) => RetryDecision::Stop,
                Err(_) => RetryDecision::Retry,
            },
            || {
                let c = calls_clone.clone();
                async move {
                    let n = c.fetch_add(1, Ordering::SeqCst);
                    match n {
                        0 => Ok(Response { status: 429 }),
                        1 => Ok(Response { status: 503 }),
                        _ => Ok(Response { status: 200 }),
                    }
                }
            },
        )
        .await;

    let resp = result.unwrap();
    assert_eq!(resp.status, 200);
    assert_eq!(calls.load(Ordering::SeqCst), 3);
}

#[tokio::test(start_paused = true)]
async fn per_attempt_timeout_triggers_retry() {
    let calls = Arc::new(AtomicU32::new(0));
    let calls_clone = calls.clone();

    let result = retry(constant(Duration::from_millis(10)))
        .without_jitter()
        .max_attempts(3)
        .per_attempt_timeout(Duration::from_millis(50))
        .run(
            |result: &Result<u32, &str>, _| match result {
                Ok(_) => RetryDecision::Stop,
                Err(_) => RetryDecision::Retry,
            },
            || {
                let c = calls_clone.clone();
                async move {
                    let n = c.fetch_add(1, Ordering::SeqCst);
                    if n < 2 {
                        // Hang longer than per_attempt_timeout
                        tokio::time::sleep(Duration::from_secs(10)).await;
                    }
                    Ok::<u32, &str>(42)
                }
            },
        )
        .await;

    assert_eq!(result.unwrap(), 42);
    assert_eq!(calls.load(Ordering::SeqCst), 3);
}

#[tokio::test]
async fn on_retry_hook_fires() {
    let hook_calls = Arc::new(AtomicU32::new(0));
    let hook_clone = hook_calls.clone();

    let _ = retry(constant(Duration::from_millis(1)))
        .without_jitter()
        .max_attempts(4)
        .on_retry(move |_: &RetryEvent| {
            hook_clone.fetch_add(1, Ordering::SeqCst);
        })
        .run(
            |_: &Result<u32, &str>, _| RetryDecision::Retry,
            || async { Err::<u32, &str>("fail") },
        )
        .await;

    // Hook fires for each retry decision (attempts 0, 1, 2 — not the last since it doesn't retry)
    assert_eq!(hook_calls.load(Ordering::SeqCst), 3);
}
