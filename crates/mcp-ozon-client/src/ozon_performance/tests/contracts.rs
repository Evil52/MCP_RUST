use super::*;

#[tokio::test]
async fn exact_read_only_contracts_reuse_one_cached_token() {
    let (base_url, requests) = mock_http(vec![
        (200, token(1_800)),
        (200, json!({"list": []}).to_string()),
        (200, json!({"limits": []}).to_string()),
        (200, json!({"list": []}).to_string()),
        (200, json!({"products": []}).to_string()),
        (200, json!({"rows": []}).to_string()),
        (200, json!({"rows": []}).to_string()),
        (200, json!({"rows": []}).to_string()),
    ]);
    let client = PerformanceClient::new_for_test(base_url, Duration::from_secs(3), credentials());
    let store = StoreId::from("shop");

    assert_eq!(
        client.campaigns(&store, campaigns_query()).await.unwrap(),
        json!({"list": []})
    );
    assert_eq!(client.limits(&store).await.unwrap(), json!({"limits": []}));
    assert_eq!(
        client.campaign_objects(&store, 42).await.unwrap(),
        json!({"list": []})
    );
    assert_eq!(
        client
            .campaign_products(
                &store,
                42,
                CampaignProductsQuery {
                    page: 3,
                    page_size: 50,
                },
            )
            .await
            .unwrap(),
        json!({"products": []})
    );
    assert_eq!(
        client
            .daily_statistics(&store, statistics_query())
            .await
            .unwrap(),
        json!({"rows": []})
    );
    assert_eq!(
        client.expenses(&store, statistics_query()).await.unwrap(),
        json!({"rows": []})
    );
    assert_eq!(
        client
            .sku_statistics(&store, sku_statistics_query())
            .await
            .unwrap(),
        json!({"rows": []})
    );
    let debug = format!("{client:?}");
    assert!(!debug.contains("performance-secret"));
    assert!(!debug.contains("test-access-token"));

    let auth = requests.recv_timeout(Duration::from_secs(1)).unwrap();
    assert!(auth.starts_with("POST /api/client/token HTTP/1.1\r\n"));
    assert!(auth.contains("\"grant_type\":\"client_credentials\""));
    assert!(auth.contains("\"client_id\":\"performance-client\""));
    assert!(auth.contains("\"client_secret\":\"performance-secret\""));

    let campaigns = requests.recv_timeout(Duration::from_secs(1)).unwrap();
    assert!(campaigns.starts_with(
        "GET /api/client/campaign?campaignIds=11&campaignIds=22&advObjectType=SKU&state=CAMPAIGN_STATE_RUNNING&page=2&pageSize=10 HTTP/1.1\r\n"
    ));
    assert!(
        campaigns
            .to_ascii_lowercase()
            .contains("authorization: bearer test-access-token")
    );

    let limits = requests.recv_timeout(Duration::from_secs(1)).unwrap();
    assert!(limits.starts_with("GET /api/client/limits/list HTTP/1.1\r\n"));
    let objects = requests.recv_timeout(Duration::from_secs(1)).unwrap();
    assert!(objects.starts_with("GET /api/client/campaign/42/objects HTTP/1.1\r\n"));
    let products = requests.recv_timeout(Duration::from_secs(1)).unwrap();
    assert!(
        products
            .starts_with("GET /api/client/campaign/42/v2/products?page=3&pageSize=50 HTTP/1.1\r\n")
    );

    let daily = requests.recv_timeout(Duration::from_secs(1)).unwrap();
    assert!(daily.starts_with(
        "GET /api/client/statistics/daily/json?campaignIds=11&campaignIds=22&dateFrom=2026-08-01&dateTo=2026-08-09 HTTP/1.1\r\n"
    ));
    let expenses = requests.recv_timeout(Duration::from_secs(1)).unwrap();
    assert!(expenses.starts_with(
        "GET /api/client/statistics/expense/json?campaignIds=11&campaignIds=22&dateFrom=2026-08-01&dateTo=2026-08-09 HTTP/1.1\r\n"
    ));
    let sku = requests.recv_timeout(Duration::from_secs(1)).unwrap();
    assert!(sku.starts_with("POST /api/client/statistics/products/sku HTTP/1.1\r\n"));
    assert!(
        sku.to_ascii_lowercase()
            .contains("authorization: bearer test-access-token")
    );
    assert!(
        sku.to_ascii_lowercase()
            .contains("content-type: application/json")
    );
    assert!(
        sku.ends_with(r#"{"campaignIds":[11,22],"dateFrom":"2026-08-01","dateTo":"2026-08-09"}"#)
    );
    assert!(requests.try_recv().is_err());
}

#[tokio::test]
async fn data_unauthorized_refreshes_token_once_and_replays_get() {
    let (base_url, requests) = mock_http(vec![
        (200, token(1_800)),
        (401, "{}".to_owned()),
        (200, token(1_800)),
        (200, json!({"list": [1]}).to_string()),
    ]);
    let client = PerformanceClient::new_for_test(base_url, Duration::from_secs(3), credentials());
    let result = client
        .campaigns(&StoreId::from("shop"), campaigns_query())
        .await
        .unwrap();
    assert_eq!(result, json!({"list": [1]}));
    let captured: Vec<_> = (0..4)
        .map(|_| requests.recv_timeout(Duration::from_secs(1)).unwrap())
        .collect();
    assert!(captured[0].starts_with("POST /api/client/token"));
    assert!(captured[1].starts_with("GET /api/client/campaign?"));
    assert!(captured[2].starts_with("POST /api/client/token"));
    assert!(captured[3].starts_with("GET /api/client/campaign?"));
}

#[tokio::test]
async fn data_unauthorized_refreshes_token_once_and_replays_post_body() {
    let (base_url, requests) = mock_http(vec![
        (200, token(1_800)),
        (401, "{}".to_owned()),
        (200, token(1_800)),
        (200, json!({"rows": [1]}).to_string()),
    ]);
    let client = PerformanceClient::new_for_test(base_url, Duration::from_secs(3), credentials());
    let result = client
        .sku_statistics(&StoreId::from("shop"), sku_statistics_query())
        .await
        .unwrap();
    assert_eq!(result, json!({"rows": [1]}));

    let captured: Vec<_> = (0..4)
        .map(|_| requests.recv_timeout(Duration::from_secs(1)).unwrap())
        .collect();
    assert!(captured[0].starts_with("POST /api/client/token "));
    assert!(captured[1].starts_with("POST /api/client/statistics/products/sku "));
    assert!(captured[2].starts_with("POST /api/client/token "));
    assert!(captured[3].starts_with("POST /api/client/statistics/products/sku "));
    let expected_body = r#"{"campaignIds":[11,22],"dateFrom":"2026-08-01","dateTo":"2026-08-09"}"#;
    assert!(captured[1].ends_with(expected_body));
    assert!(captured[3].ends_with(expected_body));
    assert!(requests.try_recv().is_err());
}

#[tokio::test]
async fn expired_short_lived_token_is_not_reused() {
    let (base_url, requests) = mock_http(vec![
        (200, token(1)),
        (200, "{}".to_owned()),
        (200, token(1)),
        (200, "{}".to_owned()),
    ]);
    let client = PerformanceClient::new_for_test(base_url, Duration::from_secs(3), credentials());
    let store = StoreId::from("shop");
    client.campaigns(&store, campaigns_query()).await.unwrap();
    client.campaigns(&store, campaigns_query()).await.unwrap();
    let captured: Vec<_> = (0..4)
        .map(|_| requests.recv_timeout(Duration::from_secs(1)).unwrap())
        .collect();
    assert_eq!(
        captured
            .iter()
            .filter(|request| request.starts_with("POST /api/client/token"))
            .count(),
        2
    );
}

#[tokio::test]
async fn missing_and_mutating_endpoints_fail_before_network() {
    let client = PerformanceClient::new_for_test(
        "http://127.0.0.1:1".to_owned(),
        Duration::from_millis(50),
        BTreeMap::new(),
    );
    let denied = [
        TOKEN_PATH,
        "/api/client/campaign/all_sku_promo/activate",
        "/api/client/campaign/all_sku_promo/deactivate",
        "/api/client/campaign/all_sku_promo/set_bid",
        "/api/client/campaign/1/activate",
        "/api/client/campaign/1/v2/activate",
        "/api/client/campaign/1/deactivate",
        "/api/client/campaign/1/v2/deactivate",
        "/api/client/statistics",
        PRODUCT_SKU_STATS_PATH,
        "/api/client/campaign/",
        "/api/client/campaign/1",
        "/api/client/campaign/0/objects",
        "/api/client/campaign/01/objects",
        "/api/client/campaign/+1/objects",
        "/api/client/campaign/18446744073709551616/objects",
        "/api/client/campaign/%31/objects",
        "/api/client/campaign/1/objects/",
        "/api/client/campaign/1/objects/activate",
        "/api/client/campaign/1/v2/products/",
        "/api/client/campaign/1/v2/products/activate",
        CAMPAIGN_OBJECTS_PATH_TEMPLATE,
        CAMPAIGN_PRODUCTS_PATH_TEMPLATE,
        "/api/client//campaign",
        "/api/client/../campaign",
        "/api/client/%63ampaign",
        "/API/client/campaign",
    ];
    for path in denied {
        let error = client
            .get(&StoreId::from("missing"), path, Vec::new())
            .await
            .expect_err("endpoint must be denied");
        assert_eq!(error.kind(), PerformanceErrorKind::EndpointNotAllowed);
    }
    for path in [
        CAMPAIGNS_PATH,
        LIMITS_PATH,
        "/api/client/campaign/1/objects",
        "/api/client/campaign/1/v2/products",
        TOKEN_PATH,
    ] {
        let error = client
            .post(&StoreId::from("missing"), path, json!({}))
            .await
            .expect_err("unlisted POST endpoint must be denied");
        assert_eq!(error.kind(), PerformanceErrorKind::EndpointNotAllowed);
    }
    let missing = client
        .campaigns(&StoreId::from("missing"), campaigns_query())
        .await
        .expect_err("credentials must be required");
    assert_eq!(missing.kind(), PerformanceErrorKind::MissingCredentials);
    assert_eq!(
        client
            .campaign_objects(&StoreId::from("missing"), 0)
            .await
            .expect_err("zero is not a canonical campaign ID")
            .kind(),
        PerformanceErrorKind::EndpointNotAllowed
    );
    assert_eq!(
        client
            .campaign_objects(&StoreId::from("missing"), 1)
            .await
            .expect_err("a valid dynamic route must reach the credential boundary")
            .kind(),
        PerformanceErrorKind::MissingCredentials
    );
    assert_eq!(
        client
            .sku_statistics(&StoreId::from("missing"), sku_statistics_query())
            .await
            .expect_err("the allowed POST must reach the credential boundary")
            .kind(),
        PerformanceErrorKind::MissingCredentials
    );
    assert!(!is_read_only_request_allowed(&Method::POST, CAMPAIGNS_PATH));
}

/// The OAuth endpoint is exempt from pacing and both in-flight semaphores.
/// Without a cooldown that exemption turns a failing token endpoint into
/// one token request per API call, for as long as the failure lasts.
#[tokio::test]
async fn a_failed_token_request_is_not_repeated_by_the_next_caller() {
    let (base_url, requests) = mock_http(vec![
        (500, "token-endpoint-down".to_owned()),
        (200, token(1_800)),
        (200, json!({"list": []}).to_string()),
    ]);
    let client = PerformanceClient::new_for_test(base_url, Duration::from_secs(3), credentials());
    let store = StoreId::from("shop");

    let first = client
        .campaigns(&store, campaigns_query())
        .await
        .expect_err("the token endpoint is failing");
    assert_eq!(first.kind(), PerformanceErrorKind::Http);

    let second = client
        .campaigns(&store, campaigns_query())
        .await
        .expect_err("the cooldown refuses the next caller");
    assert_eq!(second.kind(), PerformanceErrorKind::TokenUnavailable);
    assert_eq!(second.kind().code(), "token_endpoint_cooldown");
    // The refusal names the failure that opened the cooldown rather than
    // inventing a fresh cause.
    assert!(second.to_string().contains("upstream_http_error"));
    assert!(second.request_id().is_none());
    assert!(!format!("{second:?}").contains("performance-secret"));

    assert!(
        requests.recv().is_ok(),
        "the first caller reaches the token endpoint"
    );
    assert!(
        requests.try_recv().is_err(),
        "the cooled-down caller must not reach the token endpoint"
    );

    // Expiry reopens the single-flight token path. Mutating the private
    // clock boundary keeps this unit test deterministic and instant.
    let state = client.accounts.get(&store).unwrap();
    state.token.lock().await.cooldown.as_mut().unwrap().until = Instant::now();
    assert_eq!(
        client.campaigns(&store, campaigns_query()).await.unwrap(),
        json!({"list": []})
    );
    assert!(
        requests
            .recv()
            .unwrap()
            .starts_with("POST /api/client/token")
    );
    assert!(
        requests
            .recv()
            .unwrap()
            .starts_with("GET /api/client/campaign?")
    );
}

#[tokio::test]
async fn oauth_and_data_errors_are_structured_and_redacted() {
    for (status, expected) in [
        (401, PerformanceErrorKind::Unauthorized),
        (403, PerformanceErrorKind::Forbidden),
        (429, PerformanceErrorKind::RateLimited),
        (500, PerformanceErrorKind::Http),
    ] {
        let (base_url, _requests) = mock_http(vec![(status, "secret-body".to_owned())]);
        let client =
            PerformanceClient::new_for_test(base_url, Duration::from_secs(3), credentials());
        let error = client
            .campaigns(&StoreId::from("shop"), campaigns_query())
            .await
            .expect_err("status must fail");
        assert_eq!(error.kind(), expected);
        assert!(!format!("{error:?}").contains("secret-body"));
        assert!(!error.to_string().contains("performance-secret"));
    }
}

#[tokio::test]
async fn invalid_token_and_data_bodies_are_rejected() {
    for body in [
        "not-json".to_owned(),
        json!({"access_token":"", "token_type":"Bearer", "expires_in":1800}).to_string(),
        json!({"access_token":"token", "token_type":"Basic", "expires_in":1800}).to_string(),
        json!({"access_token":"token", "token_type":"Bearer", "expires_in":0}).to_string(),
        json!({"access_token":"token", "token_type":"Bearer", "expires_in":MAX_TOKEN_LIFETIME.as_secs() + 1}).to_string(),
        json!({"access_token":"bad\ntoken", "token_type":"Bearer", "expires_in":1800}).to_string(),
        json!({"access_token":"x".repeat(MAX_ACCESS_TOKEN_BYTES + 1), "token_type":"Bearer", "expires_in":1800}).to_string(),
    ] {
        let (base_url, _requests) = mock_http(vec![(200, body)]);
        let client = PerformanceClient::new_for_test(
            base_url,
            Duration::from_secs(3),
            credentials(),
        );
        assert!(
            client
                .campaigns(&StoreId::from("shop"), campaigns_query())
                .await
                .is_err()
        );
    }

    let (base_url, _requests) = mock_http(vec![(200, token(1_800)), (200, "not-json".to_owned())]);
    let client = PerformanceClient::new_for_test(base_url, Duration::from_secs(3), credentials());
    let error = client
        .campaigns(&StoreId::from("shop"), campaigns_query())
        .await
        .expect_err("invalid data JSON must fail");
    assert_eq!(error.kind(), PerformanceErrorKind::InvalidJson);
}

#[tokio::test]
async fn response_size_timeout_network_and_overload_are_bounded() {
    let oversized = "x".repeat(MAX_TOKEN_BODY_BYTES + 1);
    let (base_url, _requests) = mock_http(vec![(200, oversized)]);
    let client = PerformanceClient::new_for_test(base_url, Duration::from_secs(3), credentials());
    assert_eq!(
        client
            .campaigns(&StoreId::from("shop"), campaigns_query())
            .await
            .expect_err("oversized response must fail")
            .kind(),
        PerformanceErrorKind::ResponseTooLarge
    );

    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    thread::spawn(move || {
        let (mut stream, _) = listener.accept().unwrap();
        let mut buffer = [0_u8; 4096];
        let _ = stream.read(&mut buffer);
        let body = "x".repeat(MAX_TOKEN_BODY_BYTES + 1);
        let response = format!(
            "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n{:x}\r\n{}\r\n0\r\n\r\n",
            body.len(),
            body
        );
        stream.write_all(response.as_bytes()).unwrap();
    });
    let client = PerformanceClient::new_for_test(
        format!("http://{address}"),
        Duration::from_secs(3),
        credentials(),
    );
    assert_eq!(
        client
            .campaigns(&StoreId::from("shop"), campaigns_query())
            .await
            .expect_err("chunked oversized token response must fail")
            .kind(),
        PerformanceErrorKind::ResponseTooLarge
    );

    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    thread::spawn(move || {
        let (mut stream, _) = listener.accept().unwrap();
        let mut buffer = [0_u8; 4096];
        let _ = stream.read(&mut buffer);
        thread::sleep(Duration::from_millis(100));
        let _ = stream.write_all(b"");
    });
    let client = PerformanceClient::new_for_test(
        format!("http://{address}"),
        Duration::from_millis(20),
        credentials(),
    );
    assert_eq!(
        client
            .campaigns(&StoreId::from("shop"), campaigns_query())
            .await
            .expect_err("timed out response must fail")
            .kind(),
        PerformanceErrorKind::Timeout
    );

    let client = PerformanceClient::new_for_test(
        "http://127.0.0.1:1".to_owned(),
        Duration::from_millis(30),
        credentials(),
    );
    assert_eq!(
        client
            .campaigns(&StoreId::from("shop"), campaigns_query())
            .await
            .expect_err("network failure must be classified")
            .kind(),
        PerformanceErrorKind::Network
    );

    let client = PerformanceClient::new_for_test(
        "http://127.0.0.1:1".to_owned(),
        Duration::from_millis(30),
        credentials(),
    );
    let state = client.accounts.get(&StoreId::from("shop")).unwrap();
    let first_permit = state.in_flight.acquire().await.unwrap();
    let second_permit = state.in_flight.acquire().await.unwrap();
    assert_eq!(
        client
            .campaigns(&StoreId::from("shop"), campaigns_query())
            .await
            .expect_err("local overload must fail fast")
            .kind(),
        PerformanceErrorKind::Overloaded
    );

    drop(first_permit);
    drop(second_permit);
    let _statistics = state.statistics_in_flight.acquire().await.unwrap();
    assert_eq!(
        client
            .daily_statistics(&StoreId::from("shop"), statistics_query())
            .await
            .expect_err("a second statistics export must fail fast")
            .kind(),
        PerformanceErrorKind::Overloaded
    );
    assert_eq!(
        client
            .sku_statistics(&StoreId::from("shop"), sku_statistics_query())
            .await
            .expect_err("SKU statistics must share the statistics gate")
            .kind(),
        PerformanceErrorKind::Overloaded
    );
}

#[tokio::test]
async fn reqwest_timeout_is_classified_before_the_outer_deadline() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    let server = thread::spawn(move || {
        let (mut stream, _) = listener.accept().unwrap();
        let mut buffer = [0_u8; 4096];
        let _ = stream.read(&mut buffer);
        thread::sleep(Duration::from_millis(100));
    });
    let client = reqwest::Client::builder()
        .no_proxy()
        .timeout(Duration::from_millis(20))
        .build()
        .unwrap();
    let error = client
        .get(format!("http://{address}"))
        .send()
        .await
        .expect_err("the mock deliberately withholds its response");

    assert!(error.is_timeout());
    assert_eq!(
        classify_transport(&error).kind(),
        PerformanceErrorKind::Timeout
    );
    server.join().unwrap();
}

#[tokio::test]
async fn redirects_are_not_followed_and_compressed_bodies_stay_bounded() {
    use flate2::{Compression, write::GzEncoder};

    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    thread::spawn(move || {
        let token_body = token(1_800);
        for response in [
            format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                token_body.len(),
                token_body
            )
            .into_bytes(),
            b"HTTP/1.1 302 Found\r\nLocation: http://127.0.0.1:1/token-leak\r\nContent-Length: 0\r\nConnection: close\r\n\r\n".to_vec(),
        ] {
            let (mut stream, _) = listener.accept().unwrap();
            let mut buffer = [0_u8; 4096];
            let _ = stream.read(&mut buffer);
            stream.write_all(&response).unwrap();
        }
    });
    let client = PerformanceClient::new_for_test(
        format!("http://{address}"),
        Duration::from_secs(3),
        credentials(),
    );
    assert_eq!(
        client
            .campaigns(&StoreId::from("shop"), campaigns_query())
            .await
            .expect_err("redirect must be returned, not followed")
            .kind(),
        PerformanceErrorKind::Http
    );

    let mut encoder = GzEncoder::new(Vec::new(), Compression::best());
    encoder
        .write_all(&vec![b'0'; MAX_RESPONSE_BODY_BYTES + 1])
        .unwrap();
    let compressed = encoder.finish().unwrap();
    assert!(compressed.len() < MAX_TOKEN_BODY_BYTES);

    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    thread::spawn(move || {
        let token_body = token(1_800);
        let (mut stream, _) = listener.accept().unwrap();
        let mut buffer = [0_u8; 4096];
        let _ = stream.read(&mut buffer);
        write!(
            stream,
            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
            token_body.len(),
            token_body
        )
        .unwrap();

        let (mut stream, _) = listener.accept().unwrap();
        let _ = stream.read(&mut buffer);
        write!(
            stream,
            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Encoding: gzip\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
            compressed.len()
        )
        .unwrap();
        stream.write_all(&compressed).unwrap();
    });
    let client = PerformanceClient::new_for_test(
        format!("http://{address}"),
        Duration::from_secs(5),
        credentials(),
    );
    assert_eq!(
        client
            .campaigns(&StoreId::from("shop"), campaigns_query())
            .await
            .expect_err("decompressed body must remain bounded")
            .kind(),
        PerformanceErrorKind::ResponseTooLarge
    );
}
