use super::*;

#[tokio::test]
async fn credentials_fail_closed_before_network() {
    let empty = WbClient::new_for_test(
        Duration::from_secs(1),
        BTreeMap::new(),
        "http://127.0.0.1:1",
        "http://127.0.0.1:1",
    );
    let error = empty.ping("missing").await.unwrap_err();
    assert_eq!(error.kind(), WbErrorKind::MissingCredentials);
    assert_eq!(error.request_id(), None);

    let invalid = BTreeMap::from([(
        "account".to_owned(),
        WbCredentials {
            token: "invalid\nheader".to_owned(),
        },
    )]);
    let invalid = WbClient::new_for_test(
        Duration::from_secs(1),
        invalid,
        "http://127.0.0.1:1",
        "http://127.0.0.1:1",
    );
    assert_eq!(
        invalid.ping("account").await.unwrap_err().kind(),
        WbErrorKind::Unauthorized
    );
}

#[tokio::test]
async fn upstream_statuses_are_structured_and_diagnostics_are_redacted() {
    for (status, expected) in [
        (401, WbErrorKind::Unauthorized),
        (403, WbErrorKind::Forbidden),
        (429, WbErrorKind::RateLimited),
        (500, WbErrorKind::Http),
    ] {
        let (base_url, requests, task) = raw_http(vec![raw_response(
            status,
            "x-request-id: safe-id\r\n",
            b"secret-upstream-diagnostic",
        )]);
        let error = client(&base_url).ping("account").await.unwrap_err();
        assert_eq!(error.kind(), expected);
        assert_eq!(error.request_id(), Some("safe-id"));
        assert!(!format!("{error:?}").contains("secret-upstream-diagnostic"));
        requests.recv().unwrap();
        task.join().unwrap();
    }
}

#[test]
fn retry_headers_are_parsed_conservatively_and_bounded() {
    let now = DateTime::parse_from_rfc3339("2026-08-10T00:00:00Z")
        .unwrap()
        .with_timezone(&Utc);
    let mut headers = HeaderMap::new();
    assert_eq!(parse_retry_delay(&headers, now), ParsedRetryDelay::Absent);

    headers.insert(RETRY_AFTER, HeaderValue::from_static("7"));
    assert_eq!(
        parse_retry_delay(&headers, now),
        ParsedRetryDelay::Valid(Duration::from_secs(7))
    );
    headers.insert(
        RETRY_AFTER,
        HeaderValue::from_static("Mon, 10 Aug 2026 00:00:05 +0000"),
    );
    assert_eq!(
        parse_retry_delay(&headers, now),
        ParsedRetryDelay::Valid(Duration::from_secs(5))
    );
    headers.insert(
        RETRY_AFTER,
        HeaderValue::from_static("Sun, 09 Aug 2026 23:59:59 +0000"),
    );
    assert_eq!(
        parse_retry_delay(&headers, now),
        ParsedRetryDelay::Valid(Duration::ZERO)
    );
    headers.insert(RETRY_AFTER, HeaderValue::from_static("not-a-delay"));
    assert_eq!(parse_retry_delay(&headers, now), ParsedRetryDelay::Invalid);
    headers.insert(RETRY_AFTER, HeaderValue::from_bytes(&[0xff]).unwrap());
    assert_eq!(parse_retry_delay(&headers, now), ParsedRetryDelay::Invalid);

    headers.remove(RETRY_AFTER);
    headers.insert("x-ratelimit-retry", HeaderValue::from_static("8"));
    assert_eq!(
        parse_retry_delay(&headers, now),
        ParsedRetryDelay::Valid(Duration::from_secs(8))
    );
    headers.remove("x-ratelimit-retry");
    headers.insert("x-ratelimit-reset", HeaderValue::from_static("9"));
    assert_eq!(
        parse_retry_delay(&headers, now),
        ParsedRetryDelay::Valid(Duration::from_secs(9))
    );
    headers.insert("x-ratelimit-reset", HeaderValue::from_static("invalid"));
    assert_eq!(parse_retry_delay(&headers, now), ParsedRetryDelay::Invalid);

    let policy = retrying_policy(Duration::from_secs(2));
    assert_eq!(
        retry_plan(
            StatusCode::TOO_MANY_REQUESTS,
            1,
            ParsedRetryDelay::Valid(Duration::ZERO),
            &policy,
        ),
        Some(Duration::ZERO)
    );
    assert_eq!(
        retry_plan(
            StatusCode::BAD_GATEWAY,
            1,
            ParsedRetryDelay::Absent,
            &policy,
        ),
        Some(Duration::ZERO)
    );
    assert_eq!(
        retry_plan(
            StatusCode::TOO_MANY_REQUESTS,
            1,
            ParsedRetryDelay::Valid(Duration::from_secs(2)),
            &policy,
        ),
        None
    );
    assert_eq!(
        retry_plan(
            StatusCode::TOO_MANY_REQUESTS,
            1,
            ParsedRetryDelay::Invalid,
            &policy,
        ),
        None
    );
    assert_eq!(
        retry_plan(
            StatusCode::BAD_REQUEST,
            1,
            ParsedRetryDelay::Absent,
            &policy,
        ),
        None
    );
    assert_eq!(
        retry_plan(
            StatusCode::SERVICE_UNAVAILABLE,
            policy.max_attempts,
            ParsedRetryDelay::Absent,
            &policy,
        ),
        None
    );
    assert!(is_retriable(StatusCode::BAD_GATEWAY));
    assert!(is_retriable(StatusCode::SERVICE_UNAVAILABLE));
    assert!(is_retriable(StatusCode::GATEWAY_TIMEOUT));
    assert!(!is_retriable(StatusCode::INTERNAL_SERVER_ERROR));
}

#[tokio::test]
async fn retryable_wb_statuses_recover_without_long_test_sleeps() {
    let (base_url, requests, task) = raw_http(vec![
        raw_response(
            429,
            "x-ratelimit-retry: 0\r\nx-request-id: first\r\n",
            br#"{"error":"rate"}"#,
        ),
        raw_response(
            503,
            "Retry-After: 0\r\nx-request-id: second\r\n",
            br#"{"error":"temporary"}"#,
        ),
        raw_response(200, "x-request-id: final\r\n", br#"{"Status":"OK"}"#),
    ]);
    let client = WbClient::new_for_test_with_policy(
        Duration::from_secs(1),
        credentials(),
        &base_url,
        retrying_policy(Duration::from_secs(2)),
    );

    assert_eq!(client.ping("account").await.unwrap()["Status"], "OK");
    for _ in 0..3 {
        requests.recv_timeout(Duration::from_secs(1)).unwrap();
    }
    assert!(requests.try_recv().is_err());
    task.join().unwrap();
}

#[tokio::test]
async fn statistics_and_commission_classes_remain_non_retryable() {
    for path in [ORDERS_PATH, TARIFF_COMMISSIONS_PATH] {
        let (base_url, requests, task) = raw_http(vec![raw_response(
            503,
            "x-request-id: slow-original\r\n",
            br#"{"error":"temporary"}"#,
        )]);
        let mut policy = retrying_policy(Duration::from_millis(50));
        policy.statistics_interval = Duration::from_secs(1);
        policy.commission_interval = Duration::from_secs(1);
        policy.promotion_stats_interval = Duration::from_secs(1);
        let client = WbClient::new_for_test_with_policy(
            Duration::from_secs(1),
            credentials(),
            &base_url,
            policy,
        );

        let error = client
            .request("account", Method::GET, path, None, None)
            .await
            .expect_err("these minute-scale classes must make one attempt");
        assert!(matches!(
            error,
            WbError::Api {
                status: StatusCode::SERVICE_UNAVAILABLE,
                ref request_id,
                ..
            } if request_id.as_deref() == Some("slow-original")
        ));
        requests
            .recv_timeout(Duration::from_secs(1))
            .expect("exactly one request must reach WB");
        assert!(requests.try_recv().is_err());
        task.join().unwrap();
    }
}

#[tokio::test]
async fn promotion_stats_returns_the_upstream_error_when_quota_wait_cannot_fit() {
    let (base_url, requests, task) = raw_http(vec![raw_response(
        503,
        "x-request-id: promotion-original\r\n",
        br#"{"error":"temporary"}"#,
    )]);
    let mut policy = retrying_policy(Duration::from_millis(50));
    policy.promotion_stats_interval = Duration::from_secs(1);
    let client = WbClient::new_for_test_with_policy(
        Duration::from_secs(1),
        credentials(),
        &base_url,
        policy,
    );

    let error = client
        .promotion_stats(
            "account",
            vec![1],
            "2026-08-01".to_owned(),
            "2026-08-02".to_owned(),
        )
        .await
        .expect_err("the upstream 503 must remain causal when a retry cannot fit");
    assert!(matches!(
        error,
        WbError::Api {
            status: StatusCode::SERVICE_UNAVAILABLE,
            ref request_id,
            ref diagnostic,
        } if request_id.as_deref() == Some("promotion-original")
            && diagnostic == r#"{"error":"temporary"}"#
    ));
    requests
        .recv_timeout(Duration::from_secs(1))
        .expect("exactly one request must reach WB");
    assert!(requests.try_recv().is_err());
    task.join().unwrap();
}

#[tokio::test]
async fn oversized_retryable_error_body_is_bounded_without_losing_status_causality() {
    let declared = MAX_ERROR_BODY_BYTES as u64 + 1;
    let response = format!(
        "HTTP/1.1 503 Error\r\nContent-Type: application/json\r\nContent-Length: {declared}\r\nx-request-id: oversized-retry\r\nConnection: close\r\n\r\n"
    )
    .into_bytes();
    let (base_url, requests, task) = raw_http(vec![response]);
    let mut policy = retrying_policy(Duration::from_millis(50));
    policy.promotion_stats_interval = Duration::from_secs(1);
    let client = WbClient::new_for_test_with_policy(
        Duration::from_secs(1),
        credentials(),
        &base_url,
        policy,
    );

    let error = client
        .promotion_stats(
            "account",
            vec![1],
            "2026-08-01".to_owned(),
            "2026-08-02".to_owned(),
        )
        .await
        .unwrap_err();
    assert!(matches!(
        error,
        WbError::Api {
            status: StatusCode::SERVICE_UNAVAILABLE,
            ref request_id,
            ref diagnostic,
        } if request_id.as_deref() == Some("oversized-retry") && diagnostic.is_empty()
    ));
    requests.recv_timeout(Duration::from_secs(1)).unwrap();
    assert!(requests.try_recv().is_err());
    task.join().unwrap();
}

#[tokio::test]
async fn promotion_stats_internal_retry_waits_for_its_gate_and_recovers() {
    let (base_url, requests, task) = raw_http(vec![
        raw_response(
            503,
            "x-request-id: promotion-retry\r\n",
            br#"{"error":"temporary"}"#,
        ),
        raw_response(200, "", br#"{"status":"ok"}"#),
    ]);
    let mut policy = retrying_policy(Duration::from_secs(1));
    policy.promotion_stats_interval = Duration::from_millis(25);
    let client = WbClient::new_for_test_with_policy(
        Duration::from_secs(1),
        credentials(),
        &base_url,
        policy,
    );

    let response = client
        .promotion_stats(
            "account",
            vec![1],
            "2026-08-01".to_owned(),
            "2026-08-02".to_owned(),
        )
        .await
        .expect("the internal retry must wait instead of failing fast");
    assert_eq!(response["status"], "ok");
    for _ in 0..2 {
        requests
            .recv_timeout(Duration::from_secs(1))
            .expect("both promotion attempts must reach WB");
    }
    assert!(requests.try_recv().is_err());
    task.join().unwrap();
}

#[tokio::test]
async fn retry_admission_failure_preserves_the_preceding_upstream_error() {
    for status in [429, 503] {
        let (base_url, requests, task) = raw_http(vec![raw_response(
            status,
            "x-request-id: causal-upstream\r\n",
            br#"{"error":"temporary"}"#,
        )]);
        let mut policy = retrying_policy(Duration::from_secs(1));
        policy.base_retry_delay = Duration::from_millis(100);
        let client = WbClient::new_for_test_with_policy(
            Duration::from_secs(1),
            credentials(),
            &base_url,
            policy,
        );
        let limiter = Arc::clone(client.limiters.get("account").unwrap());
        let held_permits = limiter
            .in_flight
            .acquire_many(
                u32::try_from(MAX_IN_FLIGHT_REQUESTS_PER_TOKEN - 1)
                    .expect("per-token request limit fits u32"),
            )
            .await
            .unwrap();

        let request_client = client.clone();
        let pending = tokio::spawn(async move {
            request_client
                .promotion_stats(
                    "account",
                    vec![1],
                    "2026-08-01".to_owned(),
                    "2026-08-02".to_owned(),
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
        .expect("the first request must reach WB");
        let final_permit = limiter.in_flight.acquire().await.unwrap();

        let error = pending
            .await
            .unwrap()
            .expect_err("retry admission must fail while all token permits are held");
        if status == 429 {
            assert!(matches!(
                error,
                WbError::RateLimited {
                    ref request_id,
                    ..
                } if request_id.as_deref() == Some("causal-upstream")
            ));
        } else {
            assert_eq!(status, 503);
            assert!(matches!(
                error,
                WbError::Api {
                    status: StatusCode::SERVICE_UNAVAILABLE,
                    ref request_id,
                    ref diagnostic,
                } if request_id.as_deref() == Some("causal-upstream")
                    && diagnostic == r#"{"error":"temporary"}"#
            ));
        }
        assert!(requests.try_recv().is_err());
        drop(final_permit);
        drop(held_permits);
        task.join().unwrap();
    }
}

#[tokio::test]
async fn oversized_server_retry_delay_is_never_slept_or_retried() {
    let (base_url, requests, task) = raw_http(vec![raw_response(
        429,
        "Retry-After: 2\r\nx-request-id: bounded\r\n",
        br#"{"error":"rate"}"#,
    )]);
    let client = WbClient::new_for_test_with_policy(
        Duration::from_secs(1),
        credentials(),
        &base_url,
        retrying_policy(Duration::from_secs(2)),
    );

    let error = client.ping("account").await.unwrap_err();
    assert!(matches!(
        error,
        WbError::RateLimited {
            retry_after: Some(delay),
            ..
        } if delay == Duration::from_secs(2)
    ));
    requests.recv_timeout(Duration::from_secs(1)).unwrap();
    assert!(requests.try_recv().is_err());
    task.join().unwrap();
}

#[tokio::test]
async fn transport_failure_and_truncated_stream_are_retried_only_when_enabled() {
    let (base_url, requests, task) = raw_http(vec![
        Vec::new(),
        raw_response(200, "", br#"{"Status":"OK"}"#),
    ]);
    let client = WbClient::new_for_test_with_policy(
        Duration::from_secs(1),
        credentials(),
        &base_url,
        retrying_policy(Duration::from_secs(2)),
    );
    assert_eq!(client.ping("account").await.unwrap()["Status"], "OK");
    for _ in 0..2 {
        requests.recv_timeout(Duration::from_secs(1)).unwrap();
    }
    task.join().unwrap();

    let truncated = b"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: 20\r\nx-request-id: truncated-id\r\nConnection: close\r\n\r\n{}".to_vec();
    let (base_url, requests, task) = raw_http(vec![
        truncated,
        raw_response(200, "", br#"{"Status":"OK"}"#),
    ]);
    let client = WbClient::new_for_test_with_policy(
        Duration::from_secs(1),
        credentials(),
        &base_url,
        retrying_policy(Duration::from_secs(2)),
    );
    assert_eq!(client.ping("account").await.unwrap()["Status"], "OK");
    for _ in 0..2 {
        requests.recv_timeout(Duration::from_secs(1)).unwrap();
    }
    task.join().unwrap();
}

#[tokio::test]
async fn per_attempt_timeout_can_retry_inside_the_total_deadline() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    let task = thread::spawn(move || {
        let (mut first, _) = listener.accept().unwrap();
        let mut buffer = [0_u8; 4_096];
        let _ = first.read(&mut buffer);
        thread::sleep(Duration::from_millis(30));
        drop(first);
        let (mut second, _) = listener.accept().unwrap();
        let _ = second.read(&mut buffer);
        second
            .write_all(&raw_response(200, "", br#"{"Status":"OK"}"#))
            .unwrap();
    });
    let client = WbClient::new_for_test_with_policy(
        Duration::from_millis(20),
        credentials(),
        &format!("http://{address}"),
        retrying_policy(Duration::from_millis(200)),
    );
    assert_eq!(client.ping("account").await.unwrap()["Status"], "OK");
    task.join().unwrap();
}

#[tokio::test]
async fn logical_deadline_cancels_an_in_flight_attempt() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    let task = thread::spawn(move || {
        let (mut stream, _) = listener.accept().unwrap();
        let mut buffer = [0_u8; 4_096];
        let _ = stream.read(&mut buffer);
        thread::sleep(Duration::from_millis(100));
    });
    let client = WbClient::new_for_test_with_policy(
        Duration::from_secs(1),
        credentials(),
        &format!("http://{address}"),
        ClientPolicy::immediate_single_attempt(Duration::from_millis(20)),
    );

    assert!(matches!(
        client.ping("account").await.unwrap_err(),
        WbError::DeadlineExceeded
    ));
    task.join().unwrap();
}

/// The production case this rule exists for.
///
/// `StatisticsReport` paces at 60s and the logical timeout caps at 60s, so
/// a second concurrent caller could never win its slot in time: it was
/// guaranteed to sleep a full minute — holding an MCP request slot and an
/// HTTP connection throughout — and then fail with a bare `Timeout`.
#[tokio::test]
async fn a_statistics_caller_behind_a_full_interval_is_refused_not_queued() {
    let client = WbClient::new_for_test_with_policy(
        Duration::from_secs(30),
        credentials(),
        "http://127.0.0.1:1",
        ClientPolicy::production(Duration::from_secs(30)),
    );
    let limiter = client.limiters.get("account").unwrap();
    // Exactly the state a sibling call leaves behind after claiming.
    *limiter
        .gate(RequestClass::StatisticsReport)
        .next_allowed
        .lock()
        .await = Instant::now() + STATISTICS_MIN_REQUEST_INTERVAL;

    let started = Instant::now();
    let error = client
        .orders("account", "2026-08-01T00:00:00".to_owned(), 0)
        .await
        .unwrap_err();
    assert!(
        started.elapsed() < Duration::from_secs(1),
        "the caller must be refused, not parked for the whole interval"
    );
    assert!(matches!(
        error,
        WbError::LocalRateLimited { retry_after }
            if retry_after > Duration::from_secs(59)
                && retry_after <= STATISTICS_MIN_REQUEST_INTERVAL
    ));
}

/// The logical deadline still governs a local quota wait — but it now
/// decides the wait up front instead of being consumed by it.
///
/// Entering a wait that cannot end in time produced `DeadlineExceeded`
/// only once it expired, holding the caller's request slot and its HTTP
/// connection for the whole duration and saying nothing about when a
/// retry could succeed.
#[tokio::test]
async fn a_quota_wait_that_cannot_fit_the_deadline_is_refused_immediately() {
    let mut policy = ClientPolicy::immediate_single_attempt(Duration::from_millis(5));
    policy.ping_interval = Duration::from_secs(1);
    let client = WbClient::new_for_test_with_policy(
        Duration::from_secs(1),
        credentials(),
        "http://127.0.0.1:1",
        policy,
    );
    let limiter = client.limiters.get("account").unwrap();
    *limiter
        .gate(RequestClass::AnalyticsPing)
        .next_allowed
        .lock()
        .await = Instant::now() + Duration::from_millis(100);

    let started = Instant::now();
    let error = client.ping("account").await.unwrap_err();
    assert!(
        started.elapsed() < Duration::from_millis(50),
        "the refusal must not spend the wait it declined to make"
    );
    assert!(matches!(
        error,
        WbError::LocalRateLimited { retry_after }
            if retry_after > Duration::from_millis(50)
                && retry_after <= Duration::from_millis(100)
    ));
}

#[tokio::test]
async fn minute_scale_commission_quota_fails_fast_with_retry_after() {
    let (base_url, requests) = mock_http(vec![(200, r#"{"report":[]}"#.to_owned())]);
    let mut policy = ClientPolicy::immediate_single_attempt(Duration::from_secs(2));
    policy.commission_interval = Duration::from_secs(60);
    let client = WbClient::new_for_test_with_policy(
        Duration::from_secs(1),
        credentials(),
        &base_url,
        policy,
    );

    client.tariff_commissions("account", None).await.unwrap();
    let started = Instant::now();
    let error = client
        .tariff_commissions("account", None)
        .await
        .unwrap_err();
    assert!(started.elapsed() < Duration::from_millis(100));
    assert_eq!(error.kind(), WbErrorKind::RateLimited);
    assert_eq!(error.request_id(), None);
    assert!(matches!(
        error,
        WbError::LocalRateLimited { retry_after }
            if retry_after > Duration::from_secs(59)
                && retry_after <= Duration::from_secs(60)
    ));
    requests.recv_timeout(Duration::from_secs(1)).unwrap();
    assert!(requests.try_recv().is_err());
}

#[test]
fn trace_helpers_evaluate_only_safe_fields_when_enabled() {
    let subscriber = tracing_subscriber::fmt()
        .with_max_level(tracing::Level::TRACE)
        .with_writer(std::io::sink)
        .finish();
    tracing::subscriber::with_default(subscriber, || {
        let transport_error = WbError::DeadlineExceeded;
        trace_transport_failure(
            "account",
            "analytics:/ping",
            1,
            Instant::now(),
            &transport_error,
            true,
        );
        trace_response(
            "account",
            "analytics:/ping",
            1,
            Instant::now(),
            StatusCode::OK,
            Some("safe-request-id"),
            None,
            false,
        );
        trace_response(
            "account",
            "analytics:/ping",
            2,
            Instant::now(),
            StatusCode::BAD_GATEWAY,
            None,
            Some(&transport_error),
            true,
        );
        trace_response(
            "account",
            "analytics:/ping",
            3,
            Instant::now(),
            StatusCode::BAD_GATEWAY,
            None,
            None,
            true,
        );
    });
}
