use super::*;

#[test]
fn only_explicit_transient_statuses_are_retriable() {
    for status in [429, 502, 503, 504] {
        assert!(is_retriable(StatusCode::from_u16(status).unwrap()));
    }
    for status in [401, 403, 404, 408, 409, 500, 501, 505] {
        assert!(!is_retriable(StatusCode::from_u16(status).unwrap()));
    }
}

#[test]
fn request_id_is_strictly_sanitized_and_bounded() {
    let mut headers = HeaderMap::new();
    headers.insert(
        "x-request-id",
        HeaderValue::from_static("safe-Id_42:part/1"),
    );
    assert_eq!(
        safe_request_id(&headers).as_deref(),
        Some("safe-Id_42:part/1")
    );

    headers.insert("x-request-id", HeaderValue::from_static("unsafe value"));
    assert_eq!(safe_request_id(&headers), None);

    headers.insert(
        "x-request-id",
        HeaderValue::from_str(&"x".repeat(MAX_REQUEST_ID_BYTES + 1)).unwrap(),
    );
    assert_eq!(safe_request_id(&headers), None);
}

/// A header value carrying bytes that are not UTF-8 is legal on the wire and
/// must be skipped rather than end the search. Aborting on the first opaque
/// candidate would silently drop the request id from every log line for an
/// upstream that happens to emit a non-UTF-8 trace header first.
#[test]
fn an_opaque_request_id_header_is_skipped_without_hiding_a_later_valid_one() {
    let opaque = HeaderValue::from_bytes(&[0xff, 0xfe]).unwrap();
    assert!(opaque.to_str().is_err());

    let mut headers = HeaderMap::new();
    // The highest-priority candidate is unusable; a later one is fine.
    headers.insert("x-o3-trace-id", opaque.clone());
    headers.insert("x-request-id", HeaderValue::from_static("recoverable-id"));
    assert_eq!(
        safe_request_id(&headers).as_deref(),
        Some("recoverable-id"),
        "an opaque header must not mask a valid lower-priority candidate"
    );

    // Every candidate opaque: no request id, and no panic.
    let mut all_opaque = HeaderMap::new();
    for name in [
        "x-o3-trace-id",
        "x-request-id",
        "x-ozon-request-id",
        "request-id",
    ] {
        all_opaque.insert(name, opaque.clone());
    }
    assert_eq!(safe_request_id(&all_opaque), None);

    // A value that is valid UTF-8 but empty after trimming is rejected too,
    // so the header is never reported as a blank request id.
    let mut blank = HeaderMap::new();
    blank.insert("x-request-id", HeaderValue::from_static("   "));
    blank.insert("request-id", HeaderValue::from_static("fallback-id"));
    assert_eq!(safe_request_id(&blank).as_deref(), Some("fallback-id"));
}

/// The diagnostic body is capped at 4 KiB and marked with `…` when bytes may
/// have been dropped. With no `Content-Length` the reader cannot tell "the
/// body was exactly 4 KiB" from "the body was longer and got cut", so hitting
/// the cap must be reported as truncated — while a *declared* 4 KiB body,
/// which is known to be complete, must not be.
#[tokio::test]
async fn the_error_diagnostic_marks_truncation_exactly_at_the_cap() {
    /// Returns the retained server diagnostic, or `None` when the status did
    /// not classify as a server error.
    async fn server_diagnostic(status: u16, body: Vec<u8>, declare_length: bool) -> Option<String> {
        let mut response = MockResponse::new(status, body);
        if !declare_length {
            response = response.without_content_length();
        }
        let (base_url, requests) = mock_server(vec![response]);
        let client =
            OzonClient::new_for_test(base_url, Duration::from_secs(3), credentials()).unwrap();
        let error = client
            .post(
                &StoreId::from("ofk"),
                "/v1/rating/summary",
                serde_json::json!({}),
            )
            .await
            .unwrap_err();
        assert_request_count(&requests, 1);
        match error {
            OzonError::Server { body, .. } => Some(body.into_string()),
            _ => None,
        }
    }

    async fn diagnostic(body: Vec<u8>, declare_length: bool) -> String {
        server_diagnostic(500, body, declare_length)
            .await
            .expect("HTTP 500 must classify as a server error")
    }

    // A 404 is not a server error, so it carries no server diagnostic at all
    // — the body is dropped rather than surfaced under the wrong variant.
    assert!(
        server_diagnostic(404, b"not found".to_vec(), true)
            .await
            .is_none()
    );

    // Exactly at the cap with an unknown length: more bytes may have been
    // waiting, so the ellipsis must be present.
    let at_cap = diagnostic(vec![b'x'; MAX_ERROR_BODY_BYTES], false).await;
    assert!(
        at_cap.ends_with('…'),
        "an unknown-length body that fills the cap must be marked truncated"
    );
    assert_eq!(at_cap.chars().count(), MAX_ERROR_BODY_BYTES + 1);

    // One byte below the cap: the stream ended on its own, so it is complete.
    let below_cap = diagnostic(vec![b'x'; MAX_ERROR_BODY_BYTES - 1], false).await;
    assert!(
        !below_cap.ends_with('…'),
        "a body that ended before the cap is complete and must not be marked"
    );
    assert_eq!(below_cap.chars().count(), MAX_ERROR_BODY_BYTES - 1);

    // Exactly at the cap but *declared*: known-complete, so no ellipsis.
    let declared_at_cap = diagnostic(vec![b'x'; MAX_ERROR_BODY_BYTES], true).await;
    assert!(
        !declared_at_cap.ends_with('…'),
        "a declared body of exactly the cap is complete and must not be marked"
    );
    assert_eq!(declared_at_cap.chars().count(), MAX_ERROR_BODY_BYTES);

    // One byte over the declared cap: truncated, and the retained prefix is
    // still bounded by the cap.
    let declared_over_cap = diagnostic(vec![b'x'; MAX_ERROR_BODY_BYTES + 1], true).await;
    assert!(declared_over_cap.ends_with('…'));
    assert_eq!(
        declared_over_cap.chars().count(),
        MAX_ERROR_BODY_BYTES + 1,
        "the diagnostic must never retain more than the cap plus the marker"
    );
}

#[test]
fn retry_after_is_parsed_without_shortening_server_delay() {
    let now = DateTime::parse_from_rfc2822("Sun, 06 Nov 1994 08:49:37 GMT")
        .unwrap()
        .with_timezone(&Utc);
    let mut headers = HeaderMap::new();
    headers.insert(RETRY_AFTER, HeaderValue::from_static("2"));
    assert_eq!(
        parse_retry_after(&headers, now),
        ParsedRetryAfter::Valid(Duration::from_secs(2))
    );

    headers.insert(RETRY_AFTER, HeaderValue::from_static("3600"));
    assert_eq!(
        parse_retry_after(&headers, now),
        ParsedRetryAfter::Valid(Duration::from_secs(3_600))
    );

    headers.insert(
        RETRY_AFTER,
        HeaderValue::from_static("Sun, 06 Nov 1994 08:49:40 GMT"),
    );
    assert_eq!(
        parse_retry_after(&headers, now),
        ParsedRetryAfter::Valid(Duration::from_secs(3))
    );

    headers.insert(RETRY_AFTER, HeaderValue::from_static("not-a-date"));
    assert_eq!(parse_retry_after(&headers, now), ParsedRetryAfter::Invalid);

    headers.insert(
        RETRY_AFTER,
        HeaderValue::from_static("18446744073709551616"),
    );
    assert_eq!(parse_retry_after(&headers, now), ParsedRetryAfter::Invalid);
    assert_eq!(
        parse_retry_after(&HeaderMap::new(), now),
        ParsedRetryAfter::Absent
    );
}

#[test]
fn malformed_retry_after_values_are_rejected() {
    let now = Utc::now();
    let mut headers = HeaderMap::new();

    headers.insert(RETRY_AFTER, HeaderValue::from_bytes(&[0xff]).unwrap());
    assert_eq!(parse_retry_after(&headers, now), ParsedRetryAfter::Invalid);

    headers.insert(RETRY_AFTER, HeaderValue::from_static(""));
    assert_eq!(parse_retry_after(&headers, now), ParsedRetryAfter::Invalid);

    headers.insert(
        RETRY_AFTER,
        HeaderValue::from_str(&"x".repeat(MAX_REQUEST_ID_BYTES + 1)).unwrap(),
    );
    assert_eq!(parse_retry_after(&headers, now), ParsedRetryAfter::Invalid);
}

#[test]
fn retry_backoff_is_exponential_capped_and_overridden_by_server() {
    assert_eq!(retry_delay(1, None), BASE_RETRY_DELAY);
    assert_eq!(retry_delay(2, None), BASE_RETRY_DELAY * 2);
    assert_eq!(retry_delay(usize::MAX, None), MAX_RETRY_DELAY);
    assert_eq!(
        retry_delay(usize::MAX, Some(Duration::from_secs(3))),
        Duration::from_secs(3)
    );
}

#[test]
fn retry_plan_allows_only_bounded_transient_retries() {
    assert_eq!(
        retry_plan(
            "",
            StatusCode::SERVICE_UNAVAILABLE,
            1,
            ParsedRetryAfter::Absent,
        ),
        Some((BASE_RETRY_DELAY, OzonErrorKind::Server))
    );
    assert_eq!(
        retry_plan(
            "",
            StatusCode::TOO_MANY_REQUESTS,
            1,
            ParsedRetryAfter::Valid(Duration::from_secs(2)),
        ),
        Some((Duration::from_secs(2), OzonErrorKind::RateLimited))
    );
    assert_eq!(
        retry_plan(
            "",
            StatusCode::SERVICE_UNAVAILABLE,
            1,
            ParsedRetryAfter::Valid(MAX_RETRY_DELAY + Duration::from_secs(1)),
        ),
        None
    );
    assert_eq!(
        retry_plan(
            "",
            StatusCode::SERVICE_UNAVAILABLE,
            1,
            ParsedRetryAfter::Invalid,
        ),
        None
    );
    assert_eq!(
        retry_plan(
            "",
            StatusCode::INTERNAL_SERVER_ERROR,
            1,
            ParsedRetryAfter::Absent,
        ),
        None
    );
    assert_eq!(
        retry_plan(
            "",
            StatusCode::SERVICE_UNAVAILABLE,
            MAX_ATTEMPTS,
            ParsedRetryAfter::Absent,
        ),
        None
    );
    assert_eq!(
        retry_plan(
            ANALYTICS_DATA_PATH,
            StatusCode::TOO_MANY_REQUESTS,
            1,
            ParsedRetryAfter::Absent,
        ),
        None
    );
}

#[test]
fn queued_analytics_429_retry_is_bounded_and_interactive_calls_fail_fast() {
    assert_eq!(
        analytics_queued_retry_plan(
            ANALYTICS_DATA_PATH,
            StatusCode::TOO_MANY_REQUESTS,
            AnalyticsPacingMode::Queue,
            1,
            Some(ANALYTICS_RATE_LIMIT_BASE_COOLDOWN),
        ),
        Some((
            ANALYTICS_RATE_LIMIT_BASE_COOLDOWN,
            OzonErrorKind::RateLimited
        ))
    );
    assert_eq!(
        analytics_queued_retry_plan(
            ANALYTICS_DATA_PATH,
            StatusCode::TOO_MANY_REQUESTS,
            AnalyticsPacingMode::FailFast,
            1,
            Some(ANALYTICS_RATE_LIMIT_BASE_COOLDOWN),
        ),
        None
    );
    assert_eq!(
        analytics_queued_retry_plan(
            ANALYTICS_DATA_PATH,
            StatusCode::TOO_MANY_REQUESTS,
            AnalyticsPacingMode::Queue,
            MAX_ATTEMPTS,
            Some(ANALYTICS_RATE_LIMIT_BASE_COOLDOWN),
        ),
        None
    );
    assert_eq!(
        analytics_queued_retry_plan(
            ANALYTICS_DATA_PATH,
            StatusCode::TOO_MANY_REQUESTS,
            AnalyticsPacingMode::Queue,
            1,
            Some(ANALYTICS_QUEUED_RETRY_BUDGET + Duration::from_secs(1)),
        ),
        None
    );
}

#[test]
fn trace_helpers_evaluate_safe_fields_when_enabled() {
    let subscriber = tracing_subscriber::fmt()
        .with_max_level(tracing::Level::TRACE)
        .with_writer(std::io::sink)
        .finish();

    tracing::subscriber::with_default(subscriber, || {
        let store = StoreId::from("ofk");
        let request = RequestTrace {
            store: &store,
            endpoint: "/v1/rating/summary",
            started_at: Instant::now(),
            attempt: 1,
        };

        trace_transport_failure(&request, OzonErrorKind::Network, true);
        trace_response(
            &request,
            StatusCode::OK,
            Some("trace-success"),
            false,
            OzonErrorKind::Http,
        );
        trace_response(
            &request,
            StatusCode::BAD_GATEWAY,
            None,
            true,
            OzonErrorKind::Server,
        );
    });
}

#[test]
fn request_reader_handles_peer_closing_before_headers() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let peer = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
    let (stream, _) = listener.accept().unwrap();
    drop(peer);

    assert!(read_request(&stream).is_empty());
}

#[tokio::test]
async fn gateway_and_unknown_statuses_are_classified_without_unsafe_retry() {
    for (status, expected_kind) in [
        (502, OzonErrorKind::Server),
        (504, OzonErrorKind::Server),
        (418, OzonErrorKind::Http),
    ] {
        let mut response = MockResponse::new(status, r#"{"error":"test"}"#);
        if matches!(status, 502 | 504) {
            response = response.header("Retry-After", "60");
        }
        let (base_url, requests) = mock_server(vec![response]);
        let client =
            OzonClient::new_for_test(base_url, Duration::from_secs(3), credentials()).unwrap();

        let error = client
            .post(
                &StoreId::from("ofk"),
                "/v1/rating/summary",
                serde_json::json!({}),
            )
            .await
            .unwrap_err();

        assert_eq!(error.kind(), expected_kind);
        assert_request_count(&requests, 1);
    }
}

#[tokio::test]
async fn invalid_or_overflowing_retry_after_never_retries() {
    for value in ["not-a-date", "18446744073709551616"] {
        let (base_url, requests) = mock_server(vec![
            MockResponse::new(429, r#"{"error":"slow down"}"#).header("Retry-After", value),
        ]);
        let client =
            OzonClient::new_for_test(base_url, Duration::from_secs(3), credentials()).unwrap();

        let error = client
            .post(
                &StoreId::from("ofk"),
                "/v1/rating/summary",
                serde_json::json!({}),
            )
            .await
            .unwrap_err();

        assert_eq!(error.kind(), OzonErrorKind::RateLimited);
        assert!(matches!(
            &error,
            OzonError::RateLimited {
                retry_after: None,
                ..
            }
        ));
        assert_request_count(&requests, 1);
    }
}

#[tokio::test]
async fn long_retry_after_fails_without_retrying_too_early() {
    let (base_url, requests) = mock_server(vec![
        MockResponse::new(429, r#"{"error":"slow down"}"#)
            .header("Retry-After", "60")
            .header("X-O3-Trace-Id", "o3-rate-60"),
    ]);
    let client = OzonClient::new_for_test(base_url, Duration::from_secs(3), credentials()).unwrap();

    let error = client
        .post(
            &StoreId::from("ofk"),
            "/v1/rating/summary",
            serde_json::json!({}),
        )
        .await
        .unwrap_err();
    assert_eq!(error.kind(), OzonErrorKind::RateLimited);
    assert_eq!(error.request_id(), Some("o3-rate-60"));
    assert!(matches!(
        &error,
        OzonError::RateLimited {
            retry_after: Some(delay),
            ..
        } if *delay == Duration::from_secs(60)
    ));
    assert_request_count(&requests, 1);
}
