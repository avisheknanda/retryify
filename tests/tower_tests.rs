#![cfg(feature = "tower")]

use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::Arc;
use std::time::Duration;

use retryify::tower::RetryLayer;
use retryify::{constant, NoJitter, RetryDecision};
use tower::{service_fn, Service, ServiceExt};

#[tokio::test]
async fn tower_layer_retries_until_success() {
    let calls = Arc::new(AtomicU32::new(0));
    let calls_clone = calls.clone();

    let inner = service_fn(move |req: u32| {
        let c = calls_clone.clone();
        async move {
            let n = c.fetch_add(1, Ordering::SeqCst);
            if n < 2 {
                Err::<u32, &'static str>("transient")
            } else {
                Ok(req * 10)
            }
        }
    });

    let layer = RetryLayer::new(
        constant(Duration::from_millis(1)),
        NoJitter,
        5,
        |result: &Result<u32, &'static str>, _attempt| match result {
            Err(_) => RetryDecision::Retry,
            Ok(_) => RetryDecision::Stop,
        },
    );

    let mut svc = tower::ServiceBuilder::new().layer(layer).service(inner);

    let resp = svc.ready().await.unwrap().call(7).await.unwrap();
    assert_eq!(resp, 70);
    assert_eq!(calls.load(Ordering::SeqCst), 3);
}

#[tokio::test]
async fn tower_layer_exhausts_attempts() {
    let calls = Arc::new(AtomicU32::new(0));
    let calls_clone = calls.clone();

    let inner = service_fn(move |_req: u32| {
        let c = calls_clone.clone();
        async move {
            c.fetch_add(1, Ordering::SeqCst);
            Err::<u32, &'static str>("always")
        }
    });

    let layer = RetryLayer::new(
        constant(Duration::from_millis(1)),
        NoJitter,
        3,
        |result: &Result<u32, &'static str>, _attempt| match result {
            Err(_) => RetryDecision::Retry,
            Ok(_) => RetryDecision::Stop,
        },
    );

    let mut svc = tower::ServiceBuilder::new().layer(layer).service(inner);

    let result = svc.ready().await.unwrap().call(1).await;
    assert_eq!(result, Err("always"));
    assert_eq!(calls.load(Ordering::SeqCst), 3);
}
