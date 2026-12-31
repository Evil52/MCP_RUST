use super::*;

#[tokio::test]
async fn non_stable_endpoints_are_refused_by_the_client_before_any_network_access() {
    // A store with credentials pointed at a port nothing listens on: if the
    // allowlist did not reject the path first, this would fail as a network
    // error instead, so the assertion proves nothing was ever sent.
    let client =
        OzonClient::new_for_test("http://127.0.0.1:1", Duration::from_secs(1), credentials())
            .unwrap();

    for endpoint in [
        "/v1/product/import",
        "/v1/product/update",
        "/v2/posting/fbs/ship",
        "/v2/posting/fbs/cancel",
        "/v1/rating/summary/",
        "",
    ] {
        let error = client
            .post(&StoreId::from("ofk"), endpoint, serde_json::json!({}))
            .await
            .unwrap_err();
        assert_eq!(
            error.kind(),
            OzonErrorKind::EndpointNotAllowed,
            "{endpoint}"
        );
        assert_eq!(error.request_id(), None);
        assert!(error.to_string().contains(endpoint), "{endpoint}");
        assert!(format!("{error:?}").contains("EndpointNotAllowed"));
    }
    assert!(PREVIEW_READ_ONLY_ENDPOINT_ALLOWLIST.is_empty());

    // The guard runs before credentials are looked up, so an unconfigured
    // store cannot be used to distinguish allowlisted from denied paths.
    assert_eq!(
        client
            .post(
                &StoreId::from("unconfigured"),
                "/v1/product/update",
                serde_json::json!({})
            )
            .await
            .unwrap_err()
            .kind(),
        OzonErrorKind::EndpointNotAllowed
    );
}

#[tokio::test]
async fn stable_finance_accrual_egress_does_not_require_preview_opt_in() {
    let (base_url, requests) = mock_server(vec![MockResponse::new(200, r#"{"ok":true}"#)]);
    let client = OzonClient::new_for_test(base_url, Duration::from_secs(1), credentials()).unwrap();

    assert_eq!(
        client
            .post(
                &StoreId::from("ofk"),
                "/v1/finance/accrual/types",
                serde_json::json!({}),
            )
            .await
            .unwrap(),
        serde_json::json!({"ok": true})
    );
    assert_request_count(&requests, 1);
}

#[test]
fn legacy_finance_preview_builder_is_a_noop() {
    let client = OzonClient::new(
        "https://api-seller.ozon.ru",
        Duration::from_secs(1),
        BTreeMap::new(),
    )
    .unwrap()
    .with_finance_accruals_preview(true);

    assert!(client.is_endpoint_allowed("/v1/finance/accrual/types"));
    assert!(!client.is_endpoint_allowed("/v2/posting/fbo/list"));
    assert!(!client.is_endpoint_allowed("/v3/posting/fbs/list"));
}

#[test]
fn the_read_only_allowlist_is_sorted_unique_and_free_of_mutating_verbs() {
    let mut sorted = READ_ONLY_ENDPOINT_ALLOWLIST.to_vec();
    sorted.sort_unstable();
    sorted.dedup();
    assert_eq!(sorted, READ_ONLY_ENDPOINT_ALLOWLIST);
    assert_eq!(READ_ONLY_ENDPOINT_ALLOWLIST.len(), 50);
    for endpoint in READ_ONLY_ENDPOINT_ALLOWLIST {
        assert!(endpoint.starts_with('/'), "{endpoint}");
        assert!(is_read_only_endpoint_allowed(endpoint));
        for verb in [
            "cancel", "create", "delete", "import", "set", "ship", "update", "add", "remove",
            "send", "activate", "archive",
        ] {
            if matches!(
                (verb, *endpoint),
                (
                    "cancel",
                    "/v1/posting/fbo/cancel-reason/list" | "/v2/posting/fbs/cancel-reason/list"
                ) | ("ship", "/v1/supply-order/shipment-plan-compliance/get")
            ) {
                continue;
            }
            let mutating_path_segment = format!("/{verb}");
            assert!(
                !endpoint.contains(&mutating_path_segment),
                "{endpoint} contains mutating segment {mutating_path_segment}"
            );
        }
    }
    for retired in [
        "/v3/finance/transaction/list",
        "/v3/finance/transaction/totals",
        "/v1/finance/cash-flow-statement/list",
    ] {
        assert!(!is_read_only_endpoint_allowed(retired));
    }
    assert!(!is_read_only_endpoint_allowed("/v1/product/import"));
    assert!(!is_read_only_endpoint_allowed("/v1/review/list"));
    assert!(!is_read_only_endpoint_allowed("/v2/posting/fbo/list"));
    assert!(!is_read_only_endpoint_allowed("/v3/posting/fbs/list"));
}

#[test]
fn planned_seller_analytics_endpoints_are_stable_read_routes() {
    for endpoint in [
        "/v1/finance/accrual/by-day",
        "/v1/finance/accrual/postings",
        "/v1/finance/accrual/types",
        "/v1/finance/balance",
        "/v1/finance/mutual-settlement",
        "/v1/finance/realization/by-day",
        "/v1/posting/fbo/cancel-reason/list",
        "/v1/product/info/stocks-by-warehouse/fbo",
        "/v2/posting/fbo/get",
        "/v2/posting/fbs/cancel-reason/list",
        "/v2/product/info/stocks-by-warehouse/fbs",
        "/v2/product/pictures/info",
        "/v2/review/list",
        "/v2/warehouse/list",
        "/v3/posting/fbs/get",
        "/v3/product/info/list",
        "/v3/product/list",
        "/v4/posting/fbs/unfulfilled/list",
        "/v4/product/info/attributes",
    ] {
        assert!(is_read_only_endpoint_allowed(endpoint), "{endpoint}");
    }
}

#[test]
fn error_kind_codes_are_stable() {
    for (kind, expected) in [
        (OzonErrorKind::EndpointNotAllowed, "endpoint_not_allowed"),
        (OzonErrorKind::MissingCredentials, "missing_credentials"),
        (OzonErrorKind::Unauthorized, "unauthorized"),
        (OzonErrorKind::Forbidden, "forbidden"),
        (OzonErrorKind::NotFound, "not_found"),
        (OzonErrorKind::RateLimited, "rate_limited"),
        (OzonErrorKind::Server, "upstream_server_error"),
        (OzonErrorKind::Http, "upstream_http_error"),
        (OzonErrorKind::Timeout, "timeout"),
        (OzonErrorKind::Network, "network_error"),
        (OzonErrorKind::Overloaded, "local_overloaded"),
        (OzonErrorKind::InvalidJson, "invalid_json"),
        (OzonErrorKind::ResponseTooLarge, "response_too_large"),
    ] {
        assert_eq!(kind.code(), expected);
    }
}

#[test]
fn invalid_http_client_configuration_is_rejected() {
    let error = OzonClient::build(
        Origin::Seller,
        Duration::from_secs(1),
        BTreeMap::new(),
        "invalid\nuser-agent",
        None,
    )
    .unwrap_err();
    assert!(error.is_builder());
}

#[tokio::test]
async fn post_sends_credentials_and_decodes_json() {
    let (base_url, request) =
        mock_server(vec![MockResponse::new(200, r#"{"result":{"items":[1]}}"#)]);
    let client = OzonClient::new_for_test(base_url, Duration::from_secs(3), credentials()).unwrap();

    let response = client
        .post(
            &StoreId::from("ofk"),
            "/v1/rating/summary",
            serde_json::json!({"limit": 5}),
        )
        .await
        .unwrap();

    assert_eq!(response["result"]["items"][0], 1);
    let request = request.recv_timeout(Duration::from_secs(3)).unwrap();
    let request_lowercase = request.to_ascii_lowercase();
    assert!(request.starts_with("POST /v1/rating/summary HTTP/1.1"));
    assert!(request_lowercase.contains("client-id: test-client"));
    assert!(request_lowercase.contains("api-key: test-key"));
    assert!(request.contains(r#"{"limit":5}"#));
}

#[tokio::test]
async fn successful_json_larger_than_the_legacy_one_mib_cap_is_accepted() {
    let payload_size = 1_048_576 + 1;
    let response = serde_json::to_vec(&serde_json::json!({
        "payload": "x".repeat(payload_size)
    }))
    .unwrap();
    assert!(response.len() < MAX_RESPONSE_BODY_BYTES);
    let (base_url, requests) = mock_server(vec![MockResponse::new(200, response)]);
    let client = OzonClient::new_for_test(base_url, Duration::from_secs(3), credentials()).unwrap();

    let value = client
        .post(
            &StoreId::from("ofk"),
            "/v1/rating/summary",
            serde_json::json!({}),
        )
        .await
        .unwrap();

    assert_eq!(value["payload"].as_str().unwrap().len(), payload_size);
    assert_request_count(&requests, 1);
}

#[tokio::test]
async fn invalid_json_is_classified_and_keeps_safe_request_id() {
    let (base_url, _) = mock_server(vec![
        MockResponse::new(200, "not-json").header("X-Request-Id", "req-safe_123"),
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
    assert_eq!(error.kind(), OzonErrorKind::InvalidJson);
    assert_eq!(error.request_id(), Some("req-safe_123"));
}

#[tokio::test]
async fn api_errors_keep_status_and_bound_bodies_without_displaying_them() {
    let (base_url, requests) = mock_server(vec![MockResponse::new(409, "x".repeat(5_000))]);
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
    assert_eq!(error.request_id(), None);
    assert!(matches!(
        &error,
        OzonError::Api { status, body, .. }
            if *status == StatusCode::CONFLICT
                && body.chars().count() == MAX_ERROR_BODY_BYTES + 1
                && body.ends_with('…')
    ));
    assert!(!error.to_string().contains(&"x".repeat(100)));
    assert_request_count(&requests, 1);
}

#[tokio::test]
async fn truncated_error_stream_keeps_classification_and_bounded_diagnostic() {
    let response = MockResponse::new(409, "short")
        .without_content_length()
        .header("Content-Length", "100");
    let (base_url, requests) = mock_server(vec![response]);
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
        OzonError::Api { body, .. } if body == "short…"
    ));
    assert_request_count(&requests, 1);
}

#[tokio::test]
async fn truncated_success_stream_keeps_request_id_and_reports_network_error() {
    let response = MockResponse::new(200, "short")
        .without_content_length()
        .header("Content-Length", "100")
        .header("X-Request-Id", "truncated-success");
    let (base_url, requests) = mock_server(vec![response]);
    let client = OzonClient::new_for_test(base_url, Duration::from_secs(3), credentials()).unwrap();

    let error = client
        .post(
            &StoreId::from("ofk"),
            "/v1/rating/summary",
            serde_json::json!({}),
        )
        .await
        .unwrap_err();

    assert_eq!(error.kind(), OzonErrorKind::Network);
    assert_eq!(error.request_id(), Some("truncated-success"));
    assert_request_count(&requests, 1);
}

#[tokio::test]
async fn debug_output_never_contains_upstream_body_or_api_key() {
    const PRIVATE_MARKER: &str = "customer-email-private@example.test";
    let (base_url, requests) = mock_server(vec![
        MockResponse::new(
            409,
            format!(r#"{{"error":"{PRIVATE_MARKER}","echo":"test-key"}}"#),
        )
        .header("X-Request-Id", "safe-debug-id"),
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
    let debug = format!("{error:?}");

    assert_eq!(error.kind(), OzonErrorKind::Http);
    assert!(debug.contains("Http"));
    assert!(debug.contains("safe-debug-id"));
    assert!(!debug.contains(PRIVATE_MARKER));
    assert!(!debug.contains("test-key"));
    assert_request_count(&requests, 1);
}

#[tokio::test]
async fn authentication_and_not_found_statuses_have_distinct_kinds() {
    for (status, expected_kind) in [
        (401, OzonErrorKind::Unauthorized),
        (403, OzonErrorKind::Forbidden),
        (404, OzonErrorKind::NotFound),
    ] {
        let (base_url, requests) = mock_server(vec![
            MockResponse::new(status, r#"{"error":"test"}"#)
                .header("X-Ozon-Request-Id", "ozon:req/42"),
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

        assert_eq!(error.kind(), expected_kind);
        assert_eq!(error.request_id(), Some("ozon:req/42"));
        assert_request_count(&requests, 1);
    }
}

#[tokio::test]
async fn checkpoint_attempt_returns_vendor_pause_without_retrying_or_bypassing_guards() {
    for status in [200, 429] {
        let response = MockResponse::new(status, r#"{"ok":true}"#).header("Retry-After", "60");
        let (base_url, requests) = mock_server(vec![response]);
        let client =
            OzonClient::new_for_test(base_url, Duration::from_secs(3), credentials()).unwrap();
        let store = StoreId::from("ofk");
        assert!(matches!(
            client
                .post_checkpoint_page(&store, "/v1/product/import", &serde_json::json!({}))
                .await,
            Err(OzonError::EndpointNotAllowed(_))
        ));
        assert!(matches!(
            client
                .post_checkpoint_page(
                    &StoreId::from("unknown"),
                    "/v1/rating/summary",
                    &serde_json::json!({})
                )
                .await,
            Err(OzonError::MissingCredentials(_))
        ));
        let result = tokio::time::timeout(
            Duration::from_secs(2),
            client.post_checkpoint_page(&store, "/v1/rating/summary", &serde_json::json!({})),
        )
        .await
        .expect("durable owner must receive the vendor pause immediately");
        if status == 200 {
            assert_eq!(result.unwrap(), serde_json::json!({"ok":true}));
        } else {
            assert!(
                matches!(result, Err(OzonError::RateLimited { retry_after: Some(delay), .. }) if delay == Duration::from_secs(60))
            );
        }
        assert_request_count(&requests, 1);
    }
}

#[tokio::test]
async fn oversized_error_bodies_preserve_http_classification() {
    for (status, expected_kind) in [
        (401, OzonErrorKind::Unauthorized),
        (403, OzonErrorKind::Forbidden),
        (404, OzonErrorKind::NotFound),
        (429, OzonErrorKind::RateLimited),
        (503, OzonErrorKind::Server),
    ] {
        let mut response = MockResponse::new(status, "x".repeat(MAX_ERROR_BODY_BYTES + 512))
            .header("X-O3-Trace-Id", "oversized-error");
        if matches!(status, 429 | 503) {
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

        assert_eq!(error.kind(), expected_kind, "HTTP {status}: {error:?}");
        assert_eq!(error.request_id(), Some("oversized-error"));
        match error {
            OzonError::RateLimited {
                retry_after,
                local_cooldown,
                ..
            } => {
                assert_eq!(retry_after, Some(Duration::from_secs(60)));
                assert_eq!(local_cooldown, None);
            }
            OzonError::Server { status, body, .. } => {
                assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
                assert_eq!(body.chars().count(), MAX_ERROR_BODY_BYTES + 1);
                assert!(body.ends_with('…'));
            }
            _ => {}
        }
        assert_request_count(&requests, 1);
    }
}
