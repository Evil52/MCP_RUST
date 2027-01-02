use std::sync::atomic::{AtomicUsize, Ordering};

use axum::{Router, routing::post};
use mcp_transport::meter::{Admission, Budget};
use serde_json::json;

use super::*;

struct Charges {
    path: &'static str,
    count: AtomicUsize,
}

impl Admission for Charges {
    fn admit(&self, market: &str, account: &str, endpoint: &str) -> bool {
        assert_eq!((market, account, endpoint), ("ozon", "ofk", self.path));
        self.count.fetch_add(1, Ordering::SeqCst);
        true
    }
}

#[derive(Clone, Copy, Debug)]
enum Request {
    Direct,
    Queued,
    Checkpoint,
}

async fn check_accrual(path: &'static str, delay: u64, mode: Request) {
    let calls = Arc::new(AtomicUsize::new(0));
    let observed = Arc::clone(&calls);
    let response = if path.ends_with("types") {
        r#"{"accrual_types":[]}"#
    } else {
        r#"{"accruals":[],"last_id":""}"#
    };
    let started = Instant::now();
    let router = Router::new().route(
        path,
        post(move || {
            let n = observed.fetch_add(1, Ordering::SeqCst);
            async move {
                if n == 0 {
                    (
                        StatusCode::TOO_MANY_REQUESTS,
                        [("retry-after", delay.to_string())],
                        "{}",
                    )
                } else {
                    assert!(
                        started.elapsed() >= Duration::from_secs(delay),
                        "retried early"
                    );
                    (
                        StatusCode::OK,
                        [("content-type", "application/json".to_owned())],
                        response,
                    )
                }
            }
        }),
    );
    let socket = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let origin = format!("http://{}", socket.local_addr().unwrap());
    let server = tokio::spawn(async move { axum::serve(socket, router).await.unwrap() });
    let charges = Arc::new(Charges {
        path,
        count: AtomicUsize::new(0),
    });
    let client = OzonClient::new_for_test(origin, Duration::from_secs(8), credentials())
        .unwrap()
        .with_budget(Budget::new(Arc::clone(&charges) as Arc<dyn Admission>));
    let store = StoreId::from("ofk");
    let payload = if path.ends_with("types") {
        json!({})
    } else {
        json!({"date":"2026-10-12","last_id":""})
    };
    let operation = async {
        match mode {
            Request::Direct => client.post(&store, path, payload).await,
            Request::Queued => client.post_queued(&store, path, payload).await,
            Request::Checkpoint => client.post_checkpoint_page(&store, path, &payload).await,
        }
    };
    // Step the test clock in small increments so polling real loopback I/O
    // cannot cause an automatic jump straight to the request timeout.
    let result = tokio::select! {
        result = operation => result,
        () = async {
            loop {
                tokio::time::advance(Duration::from_millis(1)).await;
                assert!(started.elapsed() < Duration::from_secs(80));
            }
        } => unreachable!(),
    };
    server.abort();
    assert!(server.await.unwrap_err().is_cancelled());
    let expected = if matches!(mode, Request::Checkpoint) || delay > 60 {
        assert!(
            matches!(result,Err(OzonError::RateLimited { retry_after:Some(wait), .. })
            if wait == Duration::from_secs(delay)),
            "{mode:?} {path}: {result:?}"
        );
        assert!(started.elapsed() < Duration::from_secs(delay));
        1
    } else {
        assert_eq!(
            result.unwrap(),
            serde_json::from_str::<Value>(response).unwrap()
        );
        2
    };
    assert_eq!(calls.load(Ordering::SeqCst), expected);
    assert_eq!(charges.count.load(Ordering::SeqCst), expected);
}

#[tokio::test(start_paused = true)]
async fn accrual_retry_after_has_one_owner_and_one_reservation_per_attempt() {
    for path in ["/v1/finance/accrual/types", "/v1/finance/accrual/by-day"] {
        for delay in [15, 60, 61] {
            for mode in [Request::Checkpoint, Request::Direct, Request::Queued] {
                check_accrual(path, delay, mode).await;
            }
        }
    }
}

#[tokio::test]
async fn seller_checkpoint_defers_aliases_on_long_or_unspecified_retry_after() {
    for delay in [
        Some("30"),
        None,
        Some("invalid"),
        Some("18446744073709551615"),
    ] {
        let response = MockResponse::new(429, "{}");
        let response = if let Some(value) = delay {
            response.header("Retry-After", value)
        } else {
            response
        };
        let (origin, calls) = mock_server(vec![response]);
        let mut stores = credentials();
        stores.insert(
            StoreId::from("alias"),
            StoreCredentials {
                client_id: "test-client".into(),
                api_key: "other-key".into(),
            },
        );
        let client = OzonClient::new_for_test(origin, Duration::from_secs(2), stores).unwrap();
        let reply = client
            .post_checkpoint_page(&StoreId::from("ofk"), "/v1/rating/summary", &json!({}))
            .await;
        assert!(matches!(reply, Err(OzonError::RateLimited { .. })));
        let refused = tokio::time::timeout(
            Duration::from_millis(500),
            client.post_checkpoint_page(
                &StoreId::from("alias"),
                "/v1/finance/accrual/types",
                &json!({}),
            ),
        )
        .await
        .expect("checkpoint must defer rather than wait for a sibling cooldown");
        let expected = match delay {
            Some("30") => Duration::from_secs(30),
            Some("18446744073709551615") => Duration::from_hours(24),
            _ => Duration::from_secs(1),
        };
        assert!(
            matches!(refused,Err(OzonError::LocalRateLimited { retry_after })
            if retry_after > expected.checked_sub(Duration::from_millis(500)).unwrap() && retry_after <= expected),
            "{delay:?}: {refused:?}"
        );
        assert_request_count(&calls, 1);
    }
}
