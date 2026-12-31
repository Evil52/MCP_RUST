use super::*;

#[tokio::test]
async fn rate_limit_retries_are_bounded() {
    let responses = (0..MAX_ATTEMPTS)
        .map(|_| {
            MockResponse::new(429, r#"{"error":"slow down"}"#)
                .header("Retry-After", "0")
                .header("X-Request-Id", "rate-42")
        })
        .collect();
    let (base_url, requests) = mock_server(responses);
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
    assert_eq!(error.request_id(), Some("rate-42"));
    assert!(matches!(
        &error,
        OzonError::RateLimited {
            retry_after: Some(delay),
            ..
        } if *delay == Duration::ZERO
    ));
    assert_request_count(&requests, MAX_ATTEMPTS);
}

#[tokio::test]
async fn retryable_server_error_can_recover() {
    let (base_url, requests) = mock_server(vec![
        MockResponse::new(503, r#"{"error":"temporary"}"#).header("Retry-After", "0"),
        MockResponse::new(200, r#"{"ok":true}"#),
    ]);
    let client = OzonClient::new_for_test(base_url, Duration::from_secs(3), credentials()).unwrap();

    let value = client
        .post(
            &StoreId::from("ofk"),
            "/v1/rating/summary",
            serde_json::json!({}),
        )
        .await
        .unwrap();
    assert_eq!(value, serde_json::json!({"ok": true}));
    assert_request_count(&requests, 2);
}

#[tokio::test]
async fn server_500_is_classified_but_not_retried() {
    let (base_url, requests) =
        mock_server(vec![MockResponse::new(500, r#"{"error":"permanent"}"#)]);
    let client = OzonClient::new_for_test(base_url, Duration::from_secs(3), credentials()).unwrap();

    let error = client
        .post(
            &StoreId::from("ofk"),
            "/v1/rating/summary",
            serde_json::json!({}),
        )
        .await
        .unwrap_err();
    assert_eq!(error.kind(), OzonErrorKind::Server);
    assert!(matches!(
        &error,
        OzonError::Server { status, .. }
            if *status == StatusCode::INTERNAL_SERVER_ERROR
    ));
    assert_request_count(&requests, 1);
}

#[tokio::test]
async fn redirects_are_never_followed() {
    let (base_url, requests) = mock_server(vec![
        MockResponse::new(302, "redirect")
            .header("Location", "http://127.0.0.1:9/must-not-be-called"),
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
    assert_eq!(error.kind(), OzonErrorKind::Http);
    assert!(matches!(
        &error,
        OzonError::Api { status, .. } if *status == StatusCode::FOUND
    ));
    assert_request_count(&requests, 1);
}

#[tokio::test]
async fn missing_store_credentials_fail_without_network_access() {
    let client = OzonClient::new_for_test(
        "http://127.0.0.1:1",
        Duration::from_secs(1),
        BTreeMap::new(),
    )
    .unwrap();
    assert!(!client.is_configured(&StoreId::from("ofk")));

    let error = client
        .post(
            &StoreId::from("ofk"),
            "/v1/rating/summary",
            serde_json::json!({}),
        )
        .await
        .unwrap_err();
    assert_eq!(error.kind(), OzonErrorKind::MissingCredentials);
    assert_eq!(
        error.to_string(),
        "для магазина ofk не настроены Client-Id и Api-Key"
    );
}

#[tokio::test]
async fn one_logical_operation_has_a_deadline_across_attempts_and_backoff() {
    let (base_url, requests) = mock_server(vec![
        MockResponse::new(200, r#"{"ok":true}"#).delay(Duration::from_millis(100)),
    ]);
    let mut client =
        OzonClient::new_for_test(base_url, Duration::from_secs(1), credentials()).unwrap();
    client.request_deadline = Duration::from_millis(10);

    let error = client
        .post(
            &StoreId::from("ofk"),
            "/v1/rating/summary",
            serde_json::json!({}),
        )
        .await
        .unwrap_err();

    assert!(matches!(error, OzonError::DeadlineExceeded));
    assert_eq!(error.kind(), OzonErrorKind::Timeout);
    assert_eq!(error.request_id(), None);
    assert_request_count(&requests, 1);
}

#[tokio::test]
async fn timeout_retries_are_bounded_and_keep_the_error_classification() {
    let responses = (0..MAX_ATTEMPTS)
        .map(|_| MockResponse::new(200, r#"{"ok":true}"#).delay(Duration::from_millis(200)))
        .collect();
    let (base_url, requests) = mock_server(responses);
    // Keep each server delay longer than the client timeout, but shorter
    // than the following retry backoff. The single-threaded mock is then
    // ready to accept every retry before the client starts it.
    //
    // The timeout also bounds connect, so it must stay comfortably above
    // loopback connect latency: a timeout that expires mid-handshake aborts
    // the connection before the listener can accept it, and the attempt
    // would never reach the request count asserted below.
    let client =
        OzonClient::new_for_test(base_url, Duration::from_millis(60), credentials()).unwrap();

    let error = client
        .post(
            &StoreId::from("ofk"),
            "/v1/rating/summary",
            serde_json::json!({}),
        )
        .await
        .unwrap_err();
    assert_eq!(error.kind(), OzonErrorKind::Timeout);
    assert_eq!(error.request_id(), None);
    assert_request_count(&requests, MAX_ATTEMPTS);
}

#[tokio::test]
async fn a_transport_timeout_can_recover_on_a_bounded_retry() {
    let (base_url, requests) = mock_server(vec![
        MockResponse::new(200, r#"{"discarded":true}"#).delay(Duration::from_millis(200)),
        MockResponse::new(200, r#"{"ok":true}"#),
    ]);
    // As above: the timeout bounds connect too, so it stays well clear of
    // loopback connect latency while remaining under the first delay.
    let client =
        OzonClient::new_for_test(base_url, Duration::from_millis(60), credentials()).unwrap();

    let value = client
        .post(
            &StoreId::from("ofk"),
            "/v1/rating/summary",
            serde_json::json!({}),
        )
        .await
        .unwrap();

    assert_eq!(value, serde_json::json!({"ok": true}));
    assert_request_count(&requests, 2);
}

#[tokio::test]
async fn an_interrupted_response_body_is_retried_without_returning_partial_data() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    let (sender, requests) = mpsc::channel();
    thread::spawn(move || {
        let (mut first, _) = listener.accept().unwrap();
        sender.send(read_request(&first)).unwrap();
        first
            .write_all(
                b"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: 64\r\nConnection: close\r\nx-request-id: interrupted\r\n\r\n{\"partial\":true}",
            )
            .unwrap();
        drop(first);

        let (mut second, _) = listener.accept().unwrap();
        sender.send(read_request(&second)).unwrap();
        let body = br#"{"ok":true,"rows":[1,2,3]}"#;
        write!(
            second,
            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
            body.len()
        )
        .unwrap();
        second.write_all(body).unwrap();
    });
    let client = OzonClient::new_for_test(
        format!("http://{address}"),
        Duration::from_secs(1),
        credentials(),
    )
    .unwrap();

    let value = client
        .post(
            &StoreId::from("ofk"),
            "/v1/rating/summary",
            serde_json::json!({}),
        )
        .await
        .unwrap();

    assert_eq!(value, serde_json::json!({"ok": true, "rows": [1, 2, 3]}));
    assert_request_count(&requests, 2);
}

#[tokio::test]
async fn network_retries_are_bounded_and_keep_the_error_classification() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    drop(listener);
    let client = OzonClient::new_for_test(
        format!("http://{address}"),
        Duration::from_secs(1),
        credentials(),
    )
    .unwrap();

    let error = client
        .post(
            &StoreId::from("ofk"),
            "/v1/rating/summary",
            serde_json::json!({}),
        )
        .await
        .unwrap_err();
    assert_eq!(error.kind(), OzonErrorKind::Network);
    assert_eq!(error.request_id(), None);
}

#[tokio::test]
async fn a_compressed_response_cannot_expand_past_the_body_limit() {
    use flate2::{Compression, write::GzEncoder};

    // Transparent gzip/brotli decoding is enabled for throughput, which
    // means a compact upstream body can expand enormously. Highly
    // compressible padding stands in for a decompression bomb: ~2 MiB of
    // zeros ships as a few KiB but must still be refused after the limit.
    let mut encoder = GzEncoder::new(Vec::new(), Compression::best());
    encoder
        .write_all(&vec![b'0'; MAX_RESPONSE_BODY_BYTES + 1])
        .unwrap();
    let compressed = encoder.finish().unwrap();
    assert!(compressed.len() < 64 * 1_024, "{}", compressed.len());

    let (base_url, requests) = mock_server(vec![
        MockResponse::new(200, compressed)
            .header("Content-Encoding", "gzip")
            .header("X-Request-Id", "gzip-bomb-1"),
    ]);
    let client =
        OzonClient::new_for_test(base_url, Duration::from_secs(10), credentials()).unwrap();

    let error = client
        .post(
            &StoreId::from("ofk"),
            "/v1/rating/summary",
            serde_json::json!({}),
        )
        .await
        .unwrap_err();
    assert_eq!(error.kind(), OzonErrorKind::ResponseTooLarge);
    assert_eq!(error.request_id(), Some("gzip-bomb-1"));
    requests.recv().unwrap();
}

#[tokio::test]
async fn declared_oversized_response_is_rejected_before_reading() {
    let oversized = "x".repeat(MAX_RESPONSE_BODY_BYTES + 1);
    let (base_url, requests) = mock_server(vec![
        MockResponse::new(200, oversized).header("X-Request-Id", "oversize-1"),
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
    assert_eq!(error.kind(), OzonErrorKind::ResponseTooLarge);
    assert_eq!(error.request_id(), Some("oversize-1"));
    assert!(matches!(
        &error,
        OzonError::ResponseTooLarge {
            limit_bytes,
            actual_bytes: Some(actual_bytes),
            ..
        } if *limit_bytes == MAX_RESPONSE_BODY_BYTES
            && *actual_bytes == (MAX_RESPONSE_BODY_BYTES + 1) as u64
    ));
    assert_request_count(&requests, 1);
}

#[tokio::test]
async fn streaming_oversized_response_is_bounded_without_content_length() {
    let oversized = "x".repeat(MAX_RESPONSE_BODY_BYTES + 1);
    let (base_url, _) = mock_server(vec![
        MockResponse::new(200, oversized).without_content_length(),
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
    assert_eq!(error.kind(), OzonErrorKind::ResponseTooLarge);
}
