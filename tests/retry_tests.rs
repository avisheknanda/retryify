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

#[tokio::test(start_paused = true)]
async fn circuit_breaker_opens_and_rejects() {
    let breaker = CircuitBreaker::builder()
        .failure_threshold(3)
        .cooldown(Duration::from_secs(30))
        .build();

    // Run a sequence that always fails; 3 failures should trip the breaker.
    let _ = retry(constant(Duration::from_millis(1)))
        .without_jitter()
        .max_attempts(5)
        .circuit_breaker(breaker.clone())
        .run(
            |_: &Result<u32, &str>, _| RetryDecision::Retry,
            || async { Err::<u32, &str>("down") },
        )
        .await;

    assert_eq!(breaker.state(), CircuitState::Open);

    // While open, a fresh run is rejected immediately without invoking the task.
    let calls = Arc::new(AtomicU32::new(0));
    let calls_clone = calls.clone();
    let result = retry(constant(Duration::from_millis(1)))
        .without_jitter()
        .max_attempts(5)
        .circuit_breaker(breaker.clone())
        .run(
            |_: &Result<u32, &str>, _| RetryDecision::Stop,
            || {
                let c = calls_clone.clone();
                async move {
                    c.fetch_add(1, Ordering::SeqCst);
                    Ok::<u32, &str>(1)
                }
            },
        )
        .await;

    assert!(matches!(result, Err(RetryError::CircuitOpen)));
    assert_eq!(calls.load(Ordering::SeqCst), 0);
}

#[tokio::test(start_paused = true)]
async fn circuit_breaker_half_open_recovers() {
    let breaker = CircuitBreaker::builder()
        .failure_threshold(2)
        .cooldown(Duration::from_secs(10))
        .build();

    breaker.record_failure();
    breaker.record_failure();
    assert_eq!(breaker.state(), CircuitState::Open);

    // Before cooldown, calls are rejected.
    assert!(!breaker.allow());

    // After cooldown, a single probe is allowed (half-open).
    tokio::time::advance(Duration::from_secs(11)).await;
    assert!(breaker.allow());
    assert_eq!(breaker.state(), CircuitState::HalfOpen);
    // A second concurrent probe is not allowed while one is in flight.
    assert!(!breaker.allow());

    // A successful probe closes the breaker.
    breaker.record_success();
    assert_eq!(breaker.state(), CircuitState::Closed);
    assert!(breaker.allow());
}

#[tokio::test]
async fn run_with_stats_reports_attempts() {
    let (result, stats) = retry(constant(Duration::from_millis(1)))
        .without_jitter()
        .max_attempts(3)
        .run_with_stats(
            |_: &Result<u32, &str>, _| RetryDecision::Retry,
            || async { Err::<u32, &str>("always") },
        )
        .await;

    assert!(matches!(result, Err(RetryError::TaskFailed("always"))));
    assert_eq!(stats.total_attempts, 3);
}

#[tokio::test]
async fn seeded_jitter_is_deterministic() {
    fn collect_delays(seed: u64) -> Vec<Duration> {
        use retryify::Jitter;
        let j = SeededJitter::new(seed);
        (0..5)
            .map(|_| j.apply(Duration::from_millis(100)))
            .collect()
    }

    let a = collect_delays(42);
    let b = collect_delays(42);
    assert_eq!(a, b, "same seed must yield same sequence");

    // All within [0, base]
    for d in &a {
        assert!(*d <= Duration::from_millis(100));
    }
}

#[tokio::test(start_paused = true)]
async fn cancellation_stops_retries_during_sleep() {
    use tokio_util::sync::CancellationToken;

    let token = CancellationToken::new();
    let token_clone = token.clone();

    // Cancel after a short delay, while the retry loop is sleeping between attempts.
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_secs(2)).await;
        token_clone.cancel();
    });

    let calls = Arc::new(AtomicU32::new(0));
    let calls_clone = calls.clone();

    let result = retry(constant(Duration::from_secs(10)))
        .without_jitter()
        .max_attempts(100)
        .cancel_on(token)
        .run(
            |_: &Result<u32, &str>, _| RetryDecision::Retry,
            || {
                let c = calls_clone.clone();
                async move {
                    c.fetch_add(1, Ordering::SeqCst);
                    Err::<u32, &str>("fail")
                }
            },
        )
        .await;

    assert!(matches!(result, Err(RetryError::Cancelled)));
    // First attempt runs, then it sleeps 10s; cancellation fires at 2s.
    assert_eq!(calls.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn cancellation_before_start_makes_no_attempts() {
    use tokio_util::sync::CancellationToken;

    let token = CancellationToken::new();
    token.cancel();

    let calls = Arc::new(AtomicU32::new(0));
    let calls_clone = calls.clone();

    let result = retry(constant(Duration::from_millis(1)))
        .without_jitter()
        .max_attempts(5)
        .cancel_on(token)
        .run(
            |_: &Result<u32, &str>, _| RetryDecision::Stop,
            || {
                let c = calls_clone.clone();
                async move {
                    c.fetch_add(1, Ordering::SeqCst);
                    Ok::<u32, &str>(1)
                }
            },
        )
        .await;

    assert!(matches!(result, Err(RetryError::Cancelled)));
    assert_eq!(calls.load(Ordering::SeqCst), 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn circuit_breaker_half_open_allows_exactly_one_concurrent_probe() {
    use tokio::sync::Barrier;

    let breaker = CircuitBreaker::builder()
        .failure_threshold(1)
        .cooldown(Duration::from_millis(20))
        .build();

    // Trip it open.
    breaker.record_failure();
    assert_eq!(breaker.state(), CircuitState::Open);

    // Wait past the cooldown so every racer sees an eligible (Open, expired) breaker.
    tokio::time::sleep(Duration::from_millis(40)).await;

    // Launch many tasks that all hit allow() at the same instant.
    let n = 64;
    let barrier = Arc::new(Barrier::new(n));
    let granted = Arc::new(AtomicU32::new(0));

    let mut handles = Vec::with_capacity(n);
    for _ in 0..n {
        let b = breaker.clone();
        let barrier = barrier.clone();
        let granted = granted.clone();
        handles.push(tokio::spawn(async move {
            barrier.wait().await;
            if b.allow() {
                granted.fetch_add(1, Ordering::SeqCst);
            }
        }));
    }
    for h in handles {
        h.await.unwrap();
    }

    // Exactly one probe is admitted; the breaker is now half-open with that probe in flight.
    assert_eq!(granted.load(Ordering::SeqCst), 1);
    assert_eq!(breaker.state(), CircuitState::HalfOpen);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn budget_does_not_over_grant_under_contention() {
    use tokio::sync::Barrier;

    // ratio 0.25 -> exactly 25.0 initial tokens (0.25 is exact in f64);
    // min_per_second 0.0 disables time-based refill so the count is deterministic.
    let budget = RetryBudget::shared()
        .ratio(0.25)
        .min_per_second(0.0)
        .window(Duration::from_secs(60))
        .build();

    let n = 200;
    let barrier = Arc::new(Barrier::new(n));
    let acquired = Arc::new(AtomicU32::new(0));

    let mut handles = Vec::with_capacity(n);
    for _ in 0..n {
        let b = budget.clone();
        let barrier = barrier.clone();
        let acquired = acquired.clone();
        handles.push(tokio::spawn(async move {
            barrier.wait().await;
            if b.try_acquire() {
                acquired.fetch_add(1, Ordering::SeqCst);
            }
        }));
    }
    for h in handles {
        h.await.unwrap();
    }

    // Never hand out more than the 25 tokens we started with.
    assert_eq!(acquired.load(Ordering::SeqCst), 25);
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
