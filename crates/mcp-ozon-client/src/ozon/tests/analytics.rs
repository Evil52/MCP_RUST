use super::*;

#[tokio::test]
async fn per_store_rate_limiter_spaces_requests_at_fifty_per_second() {
    let limiter = RateLimiter::new();
    let started_at = Instant::now();
    for _ in 0..3 {
        limiter.wait_until_ready().await;
        limiter.try_claim().await.unwrap();
    }

    assert!(started_at.elapsed() >= MIN_REQUEST_INTERVAL.saturating_mul(2));
}

#[tokio::test]
async fn analytics_departures_are_spaced_once_per_minute_without_blocking_other_routes() {
    let limiter = RateLimiter::new();
    limiter.try_claim_for(ANALYTICS_DATA_PATH).await.unwrap();

    let remaining = limiter
        .try_claim_for(ANALYTICS_DATA_PATH)
        .await
        .unwrap_err();
    assert!(remaining > Duration::from_secs(59));
    assert!(remaining <= ANALYTICS_REQUEST_INTERVAL);

    // The one-request-per-minute restriction belongs only to Analytics;
    // an unrelated Seller read still uses the ordinary 50 req/s gate.
    *limiter.next_allowed.lock().await = Instant::now();
    limiter.try_claim_for("/v1/rating/summary").await.unwrap();
    assert!(
        limiter
            .analytics_next_allowed
            .lock()
            .await
            .saturating_duration_since(Instant::now())
            > Duration::from_secs(59)
    );
}

#[tokio::test]
async fn analytics_429_without_header_fails_fast_and_installs_exponential_cooldown() {
    let (base_url, requests) = mock_server(vec![
        MockResponse::new(429, r#"{"error":"slow down"}"#)
            .header("X-Request-Id", "analytics-limited"),
    ]);
    let client = OzonClient::new_for_test(base_url, Duration::from_secs(3), credentials()).unwrap();
    let payload = serde_json::json!({"limit": 10, "offset": 0});

    let started_at = Instant::now();
    let error = client
        .post(&StoreId::from("ofk"), ANALYTICS_DATA_PATH, payload.clone())
        .await
        .unwrap_err();

    assert!(started_at.elapsed() < Duration::from_secs(1));
    assert!(matches!(
        &error,
        OzonError::RateLimited {
            request_id: Some(request_id),
            retry_after: None,
            local_cooldown: Some(delay),
        } if request_id.as_ref() == "analytics-limited"
            && *delay == ANALYTICS_RATE_LIMIT_BASE_COOLDOWN
    ));
    assert!(
        error.to_string().contains("vendor-retry-after: None"),
        "{error}"
    );
    assert!(
        error.to_string().contains("local-cooldown: Some(120s)"),
        "{error}"
    );

    let local = tokio::time::timeout(
        Duration::from_secs(1),
        client.post(&StoreId::from("ofk"), ANALYTICS_DATA_PATH, payload),
    )
    .await
    .expect("an active Analytics cooldown must be reported immediately")
    .unwrap_err();
    assert!(matches!(
        local,
        OzonError::LocalRateLimited { retry_after }
            if retry_after > Duration::from_secs(119)
    ));
    assert_request_count(&requests, 1);
}

#[tokio::test]
async fn analytics_vendor_retry_after_is_not_relabelled_as_the_local_cooldown() {
    let (base_url, requests) = mock_server(vec![
        MockResponse::new(429, r#"{"error":"slow down"}"#)
            .header("Retry-After", "1")
            .header("X-Request-Id", "analytics-vendor-delay"),
    ]);
    let client = OzonClient::new_for_test(base_url, Duration::from_secs(3), credentials()).unwrap();

    let error = client
        .post(
            &StoreId::from("ofk"),
            ANALYTICS_DATA_PATH,
            serde_json::json!({"limit": 10, "offset": 0}),
        )
        .await
        .unwrap_err();

    assert!(matches!(
        &error,
        OzonError::RateLimited {
            request_id: Some(request_id),
            retry_after: Some(vendor_delay),
            local_cooldown: Some(local_delay),
        } if request_id.as_ref() == "analytics-vendor-delay"
            && *vendor_delay == Duration::from_secs(1)
            && *local_delay == ANALYTICS_REQUEST_INTERVAL
    ));
    assert_request_count(&requests, 1);
}

#[tokio::test]
async fn repeated_analytics_429s_double_the_fallback_cooldown_until_success() {
    let limiter = RateLimiter::new();

    assert_eq!(
        limiter.record_analytics_rate_limit(None).await,
        ANALYTICS_RATE_LIMIT_BASE_COOLDOWN
    );
    assert_eq!(
        limiter.record_analytics_rate_limit(None).await,
        ANALYTICS_RATE_LIMIT_BASE_COOLDOWN.saturating_mul(2)
    );
    limiter.clear_analytics_rate_limit().await;
    assert_eq!(
        limiter.record_analytics_rate_limit(None).await,
        ANALYTICS_RATE_LIMIT_BASE_COOLDOWN
    );
}

#[tokio::test]
async fn identical_successful_analytics_requests_are_served_from_the_bounded_cache() {
    let (base_url, requests) =
        mock_server(vec![MockResponse::new(200, r#"{"result":{"data":[]}}"#)]);
    let client = OzonClient::new_for_test(base_url, Duration::from_secs(3), credentials()).unwrap();
    let payload = serde_json::json!({"limit": 10, "offset": 0});

    let first = client
        .post(&StoreId::from("ofk"), ANALYTICS_DATA_PATH, payload.clone())
        .await
        .unwrap();
    let second = client
        .post(&StoreId::from("ofk"), ANALYTICS_DATA_PATH, payload)
        .await
        .unwrap();

    assert_eq!(first, second);
    assert_request_count(&requests, 1);
}

#[tokio::test]
async fn concurrent_identical_analytics_requests_are_coalesced_behind_one_departure() {
    let (base_url, requests) = mock_server(vec![
        MockResponse::new(200, r#"{"result":{"data":[]}}"#).delay(Duration::from_millis(100)),
    ]);
    let client = OzonClient::new_for_test(base_url, Duration::from_secs(3), credentials()).unwrap();
    let payload = serde_json::json!({"limit": 10, "offset": 0});
    let store = StoreId::from("ofk");

    let first = client.post_queued(&store, ANALYTICS_DATA_PATH, &payload);
    let second = client.post_queued(&store, ANALYTICS_DATA_PATH, &payload);
    let (first, second) = tokio::join!(first, second);

    assert_eq!(first.unwrap(), second.unwrap());
    assert_request_count(&requests, 1);
    assert_eq!(
        analytics_cache::key(&store, &payload),
        format!("ofk\n{payload}")
    );
}

#[tokio::test]
async fn claim_reports_the_remaining_delay_after_another_caller_wins() {
    let limiter = RateLimiter::new();
    *limiter.next_allowed.lock().await = Instant::now() + Duration::from_secs(1);

    let remaining = limiter.try_claim().await.unwrap_err();

    assert!(!remaining.is_zero());
    assert!(remaining <= Duration::from_secs(1));
}

#[tokio::test]
async fn extending_a_client_cooldown_is_monotonic() {
    let limiter = RateLimiter::new();
    let existing = Instant::now() + Duration::from_secs(2);
    *limiter.next_allowed.lock().await = existing;

    limiter.extend_cooldown(Duration::from_millis(100)).await;
    assert_eq!(*limiter.next_allowed.lock().await, existing);

    limiter.extend_cooldown(Duration::from_secs(3)).await;
    assert!(*limiter.next_allowed.lock().await > existing);
}

#[tokio::test]
async fn losing_the_claim_race_releases_both_network_permits() {
    let client =
        OzonClient::new_for_test("http://127.0.0.1:1", Duration::from_secs(1), credentials())
            .unwrap();
    let limiter = Arc::clone(&client.rate_limiters[&StoreId::from("ofk")]);
    let (reached_sender, reached_receiver) = tokio::sync::oneshot::channel();
    let (resume_sender, resume_receiver) = tokio::sync::oneshot::channel();
    *limiter.before_claim.lock().await = Some((reached_sender, resume_receiver));

    let acquisition = tokio::spawn({
        let client = client.clone();
        let limiter = Arc::clone(&limiter);
        async move {
            let permits = client
                .acquire_request_permits(&limiter, "/v1/rating/summary", true, RetryOwner::Client)
                .await
                .unwrap();
            drop(permits);
        }
    });
    tokio::time::timeout(Duration::from_secs(1), reached_receiver)
        .await
        .expect("permit acquisition must reach the claim barrier")
        .expect("claim barrier sender must remain alive");
    assert_eq!(
        client.global_in_flight.available_permits(),
        MAX_GLOBAL_IN_FLIGHT_REQUESTS - 1
    );
    assert_eq!(
        limiter.in_flight.available_permits(),
        MAX_IN_FLIGHT_REQUESTS_PER_CLIENT - 1
    );

    *limiter.next_allowed.lock().await = Instant::now() + Duration::from_millis(250);
    resume_sender
        .send(())
        .expect("permit acquisition must remain at the claim barrier");
    tokio::time::timeout(Duration::from_secs(1), async {
        loop {
            if client.global_in_flight.available_permits() == MAX_GLOBAL_IN_FLIGHT_REQUESTS
                && limiter.in_flight.available_permits() == MAX_IN_FLIGHT_REQUESTS_PER_CLIENT
            {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("the losing caller must release both permits before pacing again");

    tokio::time::timeout(Duration::from_secs(1), acquisition)
        .await
        .expect("the caller must acquire fresh permits after pacing")
        .expect("permit acquisition task must not panic");
}

#[tokio::test]
async fn pacing_wait_does_not_reserve_the_last_network_permits() {
    let stores = BTreeMap::from([
        (
            StoreId::from("paced"),
            StoreCredentials {
                client_id: "paced-client".to_owned(),
                api_key: "paced-key".to_owned(),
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
    let client =
        OzonClient::new_for_test("http://127.0.0.1:1", Duration::from_secs(1), stores).unwrap();
    let paced = Arc::clone(&client.rate_limiters[&StoreId::from("paced")]);
    let other = Arc::clone(&client.rate_limiters[&StoreId::from("other")]);
    *paced.next_allowed.lock().await = Instant::now() + Duration::from_secs(1);
    let _global_reservations = client
        .global_in_flight
        .acquire_many(u32::try_from(MAX_GLOBAL_IN_FLIGHT_REQUESTS - 1).unwrap())
        .await
        .unwrap();
    let _paced_reservations = paced
        .in_flight
        .acquire_many(u32::try_from(MAX_IN_FLIGHT_REQUESTS_PER_CLIENT - 1).unwrap())
        .await
        .unwrap();

    let mut paced_acquisition = Box::pin(client.acquire_request_permits(
        &paced,
        "/v1/rating/summary",
        true,
        RetryOwner::Client,
    ));
    std::future::poll_fn(|context| {
        assert!(matches!(
            paced_acquisition.as_mut().poll(context),
            Poll::Pending
        ));
        Poll::Ready(())
    })
    .await;

    assert_eq!(client.global_in_flight.available_permits(), 1);
    assert_eq!(paced.in_flight.available_permits(), 1);
    let _last_global_permit = client
        .global_in_flight
        .try_acquire()
        .expect("a paced caller must leave global capacity available");
    let _other_client_permit = other
        .in_flight
        .try_acquire()
        .expect("a paced caller must not reserve another client's capacity");
    drop(paced_acquisition);
}
