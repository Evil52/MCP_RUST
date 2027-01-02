use super::*;

#[tokio::test]
async fn retry_backoff_without_retry_after_releases_permits_for_a_shared_client_id() {
    let (base_url, requests) = mock_server(vec![
        MockResponse::new(503, r#"{"error":"temporary"}"#).header("X-Request-Id", "retry-origin"),
        MockResponse::new(200, r#"{"caller":"quiet"}"#),
        MockResponse::new(200, r#"{"caller":"retried"}"#),
    ]);
    let stores = BTreeMap::from([
        (
            StoreId::from("noisy"),
            StoreCredentials {
                client_id: "shared-client".to_owned(),
                api_key: "noisy-key".to_owned(),
            },
        ),
        (
            StoreId::from("quiet"),
            StoreCredentials {
                client_id: "shared-client".to_owned(),
                api_key: "quiet-key".to_owned(),
            },
        ),
    ]);
    let client = OzonClient::new_for_test(base_url, Duration::from_secs(2), stores).unwrap();
    let limiter = Arc::clone(&client.rate_limiters[&StoreId::from("noisy")]);
    let _global_reservations = client
        .global_in_flight
        .acquire_many(u32::try_from(MAX_GLOBAL_IN_FLIGHT_REQUESTS - 1).unwrap())
        .await
        .unwrap();
    let _client_reservations = limiter
        .in_flight
        .acquire_many(u32::try_from(MAX_IN_FLIGHT_REQUESTS_PER_CLIENT - 1).unwrap())
        .await
        .unwrap();
    let noisy_client = client.clone();
    let noisy = tokio::spawn(async move {
        noisy_client
            .post(
                &StoreId::from("noisy"),
                "/v1/rating/summary",
                serde_json::json!({}),
            )
            .await
    });

    tokio::time::timeout(Duration::from_secs(1), async {
        loop {
            if requests.try_recv().is_ok() {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("the initial retryable request must reach the mock");
    tokio::time::timeout(Duration::from_millis(500), async {
        loop {
            if client.global_in_flight.available_permits() == 1
                && limiter.in_flight.available_permits() == 1
            {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("retry backoff must release both network permits");

    let quiet = tokio::time::timeout(
        Duration::from_millis(500),
        client.post(
            &StoreId::from("quiet"),
            "/v1/rating/summary",
            serde_json::json!({}),
        ),
    )
    .await
    .expect("an alias must use the released permits during retry backoff")
    .unwrap();
    assert_eq!(quiet["caller"], "quiet");
    assert_eq!(noisy.await.unwrap().unwrap()["caller"], "retried");
    assert_request_count(&requests, 2);
}

#[tokio::test]
async fn bounded_retry_after_blocks_only_same_client_id_and_releases_network_permits() {
    let (base_url, requests) = mock_server(vec![
        MockResponse::new(429, r#"{"error":"slow down"}"#)
            .header("Retry-After", "1")
            .header("X-Request-Id", "shared-cooldown"),
        MockResponse::new(200, r#"{"caller":"other"}"#),
        MockResponse::new(200, r#"{"caller":"shared"}"#),
        MockResponse::new(200, r#"{"caller":"shared"}"#),
    ]);
    let stores = BTreeMap::from([
        (
            StoreId::from("noisy"),
            StoreCredentials {
                client_id: "shared-client".to_owned(),
                api_key: "noisy-key".to_owned(),
            },
        ),
        (
            StoreId::from("sibling"),
            StoreCredentials {
                client_id: "shared-client".to_owned(),
                api_key: "sibling-key".to_owned(),
            },
        ),
        (
            StoreId::from("other"),
            StoreCredentials {
                client_id: "other-client".to_owned(),
                api_key: "other-key".to_owned(),
            },
        ),
    ]);
    let client = OzonClient::new_for_test(base_url, Duration::from_secs(2), stores).unwrap();
    let shared_limiter = Arc::clone(&client.rate_limiters[&StoreId::from("noisy")]);
    let noisy_client = client.clone();
    let noisy = tokio::spawn(async move {
        noisy_client
            .post(
                &StoreId::from("noisy"),
                "/v1/rating/summary",
                serde_json::json!({}),
            )
            .await
    });

    let first_request = tokio::time::timeout(Duration::from_secs(1), async {
        loop {
            if let Ok(request) = requests.try_recv() {
                break request;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("the rate-limited request reaches Ozon");
    assert!(
        first_request
            .to_ascii_lowercase()
            .contains("api-key: noisy-key")
    );
    tokio::time::timeout(Duration::from_secs(1), async {
        loop {
            let ready_in = shared_limiter
                .next_allowed
                .lock()
                .await
                .saturating_duration_since(Instant::now());
            if ready_in > Duration::from_millis(500)
                && client.global_in_flight.available_permits() == MAX_GLOBAL_IN_FLIGHT_REQUESTS
                && shared_limiter.in_flight.available_permits() == MAX_IN_FLIGHT_REQUESTS_PER_CLIENT
            {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("Retry-After reaches the shared gate before permits are released");

    let sibling_client = client.clone();
    let mut sibling = tokio::spawn(async move {
        sibling_client
            .post(
                &StoreId::from("sibling"),
                "/v1/rating/summary",
                serde_json::json!({}),
            )
            .await
    });
    let other = tokio::time::timeout(
        Duration::from_millis(300),
        client.post(
            &StoreId::from("other"),
            "/v1/rating/summary",
            serde_json::json!({}),
        ),
    )
    .await
    .expect("another Client-Id must not inherit the cooldown")
    .unwrap();
    assert_eq!(other["caller"], "other");
    let other_request = requests.recv_timeout(Duration::from_secs(1)).unwrap();
    assert!(
        other_request
            .to_ascii_lowercase()
            .contains("api-key: other-key")
    );
    assert!(
        tokio::time::timeout(Duration::from_millis(150), &mut sibling)
            .await
            .is_err(),
        "a same-Client-Id sibling must remain behind Retry-After"
    );

    assert_eq!(
        tokio::time::timeout(Duration::from_secs(2), noisy)
            .await
            .expect("the original request retries after the cooldown")
            .unwrap()
            .unwrap()["caller"],
        "shared"
    );
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(2), sibling)
            .await
            .expect("the sibling proceeds after the cooldown")
            .unwrap()
            .unwrap()["caller"],
        "shared"
    );
    assert_request_count(&requests, 2);
    assert_eq!(
        client.global_in_flight.available_permits(),
        MAX_GLOBAL_IN_FLIGHT_REQUESTS
    );
    assert_eq!(
        shared_limiter.in_flight.available_permits(),
        MAX_IN_FLIGHT_REQUESTS_PER_CLIENT
    );
}

#[tokio::test]
async fn final_attempt_retry_after_still_extends_the_shared_client_gate() {
    let (base_url, requests) = mock_server(vec![
        MockResponse::new(429, r#"{"error":"first"}"#).header("Retry-After", "0"),
        MockResponse::new(429, r#"{"error":"second"}"#).header("Retry-After", "0"),
        MockResponse::new(429, r#"{"error":"final"}"#)
            .header("Retry-After", "1")
            .header("X-Request-Id", "final-cooldown"),
        MockResponse::new(200, r#"{"caller":"other"}"#),
        MockResponse::new(200, r#"{"caller":"sibling"}"#),
    ]);
    let stores = BTreeMap::from([
        (
            StoreId::from("primary"),
            StoreCredentials {
                client_id: "shared-client".to_owned(),
                api_key: "primary-key".to_owned(),
            },
        ),
        (
            StoreId::from("sibling"),
            StoreCredentials {
                client_id: "shared-client".to_owned(),
                api_key: "sibling-key".to_owned(),
            },
        ),
        (
            StoreId::from("other"),
            StoreCredentials {
                client_id: "other-client".to_owned(),
                api_key: "other-key".to_owned(),
            },
        ),
    ]);
    let client = OzonClient::new_for_test(base_url, Duration::from_secs(2), stores).unwrap();
    let error = client
        .post(
            &StoreId::from("primary"),
            "/v1/rating/summary",
            serde_json::json!({}),
        )
        .await
        .unwrap_err();
    assert!(matches!(
        &error,
        OzonError::RateLimited {
            request_id: Some(request_id),
            retry_after: Some(delay),
            local_cooldown: None,
        } if request_id.as_ref() == "final-cooldown" && *delay == Duration::from_secs(1)
    ));
    let shared_limiter = Arc::clone(&client.rate_limiters[&StoreId::from("primary")]);
    assert!(
        shared_limiter
            .next_allowed
            .lock()
            .await
            .saturating_duration_since(Instant::now())
            > Duration::from_millis(500)
    );
    assert_eq!(
        client.global_in_flight.available_permits(),
        MAX_GLOBAL_IN_FLIGHT_REQUESTS
    );
    assert_eq!(
        shared_limiter.in_flight.available_permits(),
        MAX_IN_FLIGHT_REQUESTS_PER_CLIENT
    );

    let sibling_client = client.clone();
    let mut sibling = tokio::spawn(async move {
        sibling_client
            .post(
                &StoreId::from("sibling"),
                "/v1/rating/summary",
                serde_json::json!({}),
            )
            .await
    });
    assert_eq!(
        tokio::time::timeout(
            Duration::from_millis(300),
            client.post(
                &StoreId::from("other"),
                "/v1/rating/summary",
                serde_json::json!({}),
            ),
        )
        .await
        .expect("another Client-Id remains available")
        .unwrap()["caller"],
        "other"
    );
    assert!(
        tokio::time::timeout(Duration::from_millis(150), &mut sibling)
            .await
            .is_err(),
        "the final attempt must leave same-Client-Id callers cooling down"
    );
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(2), sibling)
            .await
            .expect("the sibling proceeds after the final cooldown")
            .unwrap()
            .unwrap()["caller"],
        "sibling"
    );
    assert_request_count(&requests, 5);
}

#[tokio::test]
async fn logical_deadline_preserves_the_preceding_upstream_error_and_releases_permits() {
    let (base_url, requests) = mock_server(vec![
        MockResponse::new(503, r#"{"error":"temporary"}"#).header("X-Request-Id", "deadline-cause"),
    ]);
    let mut client =
        OzonClient::new_for_test(base_url, Duration::from_secs(2), credentials()).unwrap();
    client.request_deadline = Duration::from_millis(80);
    let limiter = Arc::clone(&client.rate_limiters[&StoreId::from("ofk")]);

    let error = client
        .post(
            &StoreId::from("ofk"),
            "/v1/rating/summary",
            serde_json::json!({}),
        )
        .await
        .unwrap_err();

    assert!(matches!(
        &error,
        OzonError::Server {
            status: StatusCode::SERVICE_UNAVAILABLE,
            request_id: Some(request_id),
            retry_after: None,
            body,
        } if request_id.as_ref() == "deadline-cause" && body.contains("temporary")
    ));
    assert_eq!(
        client.global_in_flight.available_permits(),
        MAX_GLOBAL_IN_FLIGHT_REQUESTS
    );
    assert_eq!(
        limiter.in_flight.available_permits(),
        MAX_IN_FLIGHT_REQUESTS_PER_CLIENT
    );
    assert_request_count(&requests, 1);
}

#[tokio::test]
async fn retry_reacquire_overload_keeps_the_original_upstream_error() {
    let (base_url, requests) = mock_server(vec![
        MockResponse::new(503, r#"{"error":"temporary"}"#)
            .header("Retry-After", "1")
            .header("X-Request-Id", "causal-request-id"),
    ]);
    let client = OzonClient::new_for_test(base_url, Duration::from_secs(2), credentials()).unwrap();
    let limiter = Arc::clone(&client.rate_limiters[&StoreId::from("ofk")]);
    let _global_reservations = client
        .global_in_flight
        .acquire_many(u32::try_from(MAX_GLOBAL_IN_FLIGHT_REQUESTS - 1).unwrap())
        .await
        .unwrap();
    let _client_reservations = limiter
        .in_flight
        .acquire_many(u32::try_from(MAX_IN_FLIGHT_REQUESTS_PER_CLIENT - 1).unwrap())
        .await
        .unwrap();
    let retrying_client = client.clone();
    let retrying = tokio::spawn(async move {
        retrying_client
            .post(
                &StoreId::from("ofk"),
                "/v1/rating/summary",
                serde_json::json!({}),
            )
            .await
    });

    tokio::time::timeout(Duration::from_secs(1), async {
        loop {
            if requests.try_recv().is_ok() {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("the initial retryable request must reach the mock");
    tokio::time::timeout(Duration::from_millis(500), async {
        loop {
            if client.global_in_flight.available_permits() == 1
                && limiter.in_flight.available_permits() == 1
            {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("retry backoff must release both network permits");
    let _last_global_permit = client.global_in_flight.try_acquire().unwrap();
    let _last_client_permit = limiter.in_flight.try_acquire().unwrap();

    let error = retrying.await.unwrap().unwrap_err();
    assert!(matches!(
        &error,
        OzonError::Server {
            status: StatusCode::SERVICE_UNAVAILABLE,
            request_id: Some(request_id),
            retry_after: Some(delay),
            body,
        } if request_id.as_ref() == "causal-request-id" && body.contains("temporary")
            && *delay == Duration::from_secs(1)
    ));
    assert_eq!(error.kind(), OzonErrorKind::Server);
    assert_eq!(error.request_id(), Some("causal-request-id"));
    assert!(requests.try_recv().is_err());
}

#[tokio::test]
async fn shared_per_client_concurrency_limit_fails_fast() {
    let stores = BTreeMap::from([
        (
            StoreId::from("first"),
            StoreCredentials {
                client_id: "shared-client".to_owned(),
                api_key: "first-key".to_owned(),
            },
        ),
        (
            StoreId::from("second"),
            StoreCredentials {
                client_id: "shared-client".to_owned(),
                api_key: "second-key".to_owned(),
            },
        ),
    ]);
    let client =
        OzonClient::new_for_test("http://127.0.0.1:1", Duration::from_secs(1), stores).unwrap();
    let limiter = Arc::clone(&client.rate_limiters[&StoreId::from("first")]);
    assert!(Arc::ptr_eq(
        &limiter,
        &client.rate_limiters[&StoreId::from("second")]
    ));
    let mut permits = Vec::new();
    for _ in 0..MAX_IN_FLIGHT_REQUESTS_PER_CLIENT {
        permits.push(limiter.in_flight.try_acquire().unwrap());
    }
    assert_eq!(limiter.in_flight.available_permits(), 0);

    let error = client
        .post(
            &StoreId::from("second"),
            "/v1/rating/summary",
            serde_json::json!({}),
        )
        .await
        .unwrap_err();

    assert_eq!(error.kind(), OzonErrorKind::Overloaded);
    assert_eq!(error.kind().code(), "local_overloaded");
    assert_eq!(error.request_id(), None);
    assert!(!error.to_string().contains("shared-client"));
    drop(permits);
}

#[tokio::test]
async fn aggregate_concurrency_budget_fails_fast_before_network() {
    let client =
        OzonClient::new_for_test("http://127.0.0.1:1", Duration::from_secs(1), credentials())
            .unwrap();
    let permits = client
        .global_in_flight
        .acquire_many(u32::try_from(MAX_GLOBAL_IN_FLIGHT_REQUESTS).unwrap())
        .await
        .unwrap();

    let error = client
        .post(
            &StoreId::from("ofk"),
            "/v1/rating/summary",
            serde_json::json!({}),
        )
        .await
        .unwrap_err();

    assert_eq!(error.kind(), OzonErrorKind::Overloaded);
    drop(permits);
}
