use super::*;

#[tokio::test]
async fn search_reports_are_single_attempt_and_quota_fails_fast() {
    let (base_url, requests, task) = raw_http(vec![raw_response(
        503,
        "X-Request-Id: search-unavailable\r\n",
        b"{}",
    )]);
    let client = WbClient::new_for_test_with_policy(
        Duration::from_millis(200),
        credentials(),
        &base_url,
        retrying_policy(Duration::from_secs(1)),
    );
    let error = client
        .search_product_queries(
            "account",
            "2026-08-10".to_owned(),
            "2026-08-10".to_owned(),
            None,
            vec![1],
            "orders".to_owned(),
            1,
        )
        .await
        .unwrap_err();
    assert!(matches!(
        error,
        WbError::Api {
            status: StatusCode::SERVICE_UNAVAILABLE,
            ..
        }
    ));
    let request = requests.recv_timeout(Duration::from_secs(1)).unwrap();
    let expected = format!("POST {SEARCH_PRODUCT_QUERIES_PATH} HTTP/1.1\r\n");
    assert!(request.starts_with(expected.as_bytes()));
    assert!(requests.try_recv().is_err(), "search report must not retry");
    task.join().unwrap();

    let mut policy = ClientPolicy::immediate_single_attempt(Duration::from_millis(20));
    policy.search_report_interval = SEARCH_REPORT_MIN_REQUEST_INTERVAL;
    let client = WbClient::new_for_test_with_policy(
        Duration::from_millis(100),
        credentials(),
        "http://127.0.0.1:1",
        policy,
    );
    let limiter = client.limiters.get("account").unwrap();
    *limiter.search_reports.next_allowed.lock().await =
        Instant::now() + SEARCH_REPORT_MIN_REQUEST_INTERVAL;
    let started = Instant::now();
    let error = client
        .search_orders_positions(
            "account",
            "2026-08-10".to_owned(),
            "2026-08-10".to_owned(),
            1,
            vec!["ручка".to_owned()],
        )
        .await
        .unwrap_err();
    assert!(started.elapsed() < Duration::from_millis(100));
    assert!(matches!(
        error,
        WbError::LocalRateLimited { retry_after }
            if retry_after > Duration::from_secs(19)
                && retry_after <= SEARCH_REPORT_MIN_REQUEST_INTERVAL
    ));
}

#[tokio::test]
async fn search_report_http_402_is_a_non_retryable_subscription_error() {
    let (base_url, requests, task) = raw_http(vec![raw_response(
        402,
        "X-Request-Id: jam-required\r\n",
        b"{}",
    )]);
    let client = WbClient::new_for_test_with_policy(
        Duration::from_millis(200),
        credentials(),
        &base_url,
        retrying_policy(Duration::from_secs(1)),
    );
    let error = client
        .search_orders_positions(
            "account",
            "2026-08-10".to_owned(),
            "2026-08-10".to_owned(),
            1,
            vec!["ручка".to_owned()],
        )
        .await
        .unwrap_err();
    assert_eq!(error.kind(), WbErrorKind::SubscriptionRequired);
    assert_eq!(error.request_id(), Some("jam-required"));
    assert!(error.to_string().contains("подписка WB"));
    let request = requests.recv_timeout(Duration::from_secs(1)).unwrap();
    let expected = format!("POST {SEARCH_ORDERS_POSITIONS_PATH} HTTP/1.1\r\n");
    assert!(request.starts_with(expected.as_bytes()));
    assert!(requests.try_recv().is_err(), "HTTP 402 must not retry");
    task.join().unwrap();
}

#[tokio::test]
async fn promotion_stats_quota_fails_fast_and_campaign_routes_share_one_gate() {
    let mut policy = ClientPolicy::immediate_single_attempt(Duration::from_secs(2));
    policy.promotion_stats_interval = PROMOTION_STATS_MIN_REQUEST_INTERVAL;
    policy.promotion_campaign_interval = PROMOTION_CAMPAIGN_MIN_REQUEST_INTERVAL;
    policy.logical_timeout = Duration::from_millis(20);
    let client = WbClient::new_for_test_with_policy(
        Duration::from_millis(100),
        credentials(),
        "http://127.0.0.1:1",
        policy,
    );
    let limiter = client.limiters.get("account").unwrap();

    *limiter
        .gate(RequestClass::PromotionStats)
        .next_allowed
        .lock()
        .await = Instant::now() + PROMOTION_STATS_MIN_REQUEST_INTERVAL;
    let started = Instant::now();
    let error = client
        .promotion_stats(
            "account",
            vec![1],
            "2026-08-01".to_owned(),
            "2026-08-31".to_owned(),
        )
        .await
        .unwrap_err();
    assert!(started.elapsed() < Duration::from_millis(100));
    assert!(matches!(
        error,
        WbError::LocalRateLimited { retry_after }
            if retry_after > Duration::from_secs(19)
                && retry_after <= PROMOTION_STATS_MIN_REQUEST_INTERVAL
    ));

    // Both campaign list and details use this exact gate. A pending slot
    // therefore blocks details before any connection can be attempted.
    // The 200ms slot cannot fit the 20ms deadline, so it is refused with
    // the retry instant rather than waited out into a timeout.
    *limiter
        .gate(RequestClass::PromotionCampaign)
        .next_allowed
        .lock()
        .await = Instant::now() + Duration::from_millis(200);
    let started = Instant::now();
    let error = client
        .promotion_campaign_details("account", vec![1], Vec::new(), Some("cpc".to_owned()))
        .await
        .unwrap_err();
    assert!(started.elapsed() < Duration::from_millis(100));
    assert!(matches!(
        error,
        WbError::LocalRateLimited { retry_after }
            if retry_after > Duration::from_millis(100)
                && retry_after <= Duration::from_millis(200)
    ));
}

/// `SECURITY.md` invariant 1 disables redirects on every marketplace client,
/// and the WB client had no test for it while Ozon and Ozon Performance did.
///
/// Following a redirect would defeat the read-only allowlist outright: the
/// allowlist is checked against the URL this process constructs, so a `307`
/// pointing at a mutating path would carry the original method and body to a
/// destination that was never allowlisted, and the `Authorization` token
/// along with it. The 3xx must therefore surface as a plain HTTP error.
#[tokio::test]
async fn wb_redirects_are_never_followed_so_the_allowlist_cannot_be_escaped() {
    for status in [301_u16, 302, 303, 307, 308] {
        let (base_url, requests, _task) = raw_http(vec![raw_response(
            status,
            // Port 9 (discard) is never served: reaching it would hang or
            // fail as a network error rather than the HTTP error asserted.
            "Location: http://127.0.0.1:9/api/v2/cards/update\r\n",
            b"{}",
        )]);
        let client = client(&base_url);

        let error = client
            .ping("account")
            .await
            .expect_err("a 3xx must not be followed");

        assert_eq!(
            error.kind(),
            WbErrorKind::Http,
            "HTTP {status} must surface as an upstream HTTP error, got {error:?}"
        );
        assert!(
            matches!(&error, WbError::Api { status: got, .. } if got.as_u16() == status),
            "HTTP {status} must be reported verbatim, got {error:?}"
        );

        // Exactly one request left the process: the redirect target was
        // never contacted.
        let sent = requests
            .recv_timeout(Duration::from_secs(2))
            .expect("the initial request must have been sent");
        assert!(
            String::from_utf8_lossy(&sent).starts_with("GET /ping "),
            "only the allowlisted request may be sent"
        );
        assert!(
            requests.try_recv().is_err(),
            "a redirect must not produce a second request"
        );
    }
}

#[tokio::test]
async fn only_allowlisted_read_only_wb_requests_can_reach_the_network() {
    // Pointed at a port nothing listens on: a denied request must fail as
    // EndpointNotAllowed, never as a network error, proving nothing was sent.
    let client = WbClient::new_for_test(
        Duration::from_secs(1),
        credentials(),
        "http://127.0.0.1:1",
        "http://127.0.0.1:1",
    );

    for (method, path) in [
        // Writes, including the write counterparts of allowlisted reads.
        (Method::POST, PING_PATH),
        (Method::DELETE, PING_PATH),
        (Method::PUT, SALES_FUNNEL_PATH),
        (Method::PATCH, SALES_FUNNEL_PATH),
        // Real WB mutating endpoints.
        (Method::POST, "/api/v3/orders"),
        (Method::POST, "/content/v2/cards/update"),
        (Method::POST, "/public/api/v1/prices"),
        (Method::DELETE, PRODUCT_CARDS_PATH),
        (Method::POST, PRODUCT_PRICES_PATH),
        (Method::POST, TARIFF_COMMISSIONS_PATH),
        (Method::POST, ACCEPTANCE_COEFFICIENTS_PATH),
        // WB Promotion has mutating GET routes, so allowing every GET is
        // unsafe. These exact operations must remain unreachable.
        (Method::GET, "/adv/v0/delete"),
        (Method::GET, "/adv/v0/start"),
        (Method::GET, "/adv/v0/pause"),
        (Method::GET, "/adv/v0/stop"),
        (Method::POST, "/adv/v0/rename"),
        (Method::POST, "/adv/v2/seacat/save-ad"),
        (Method::POST, "/adv/v1/budget/deposit"),
        (Method::POST, "/adv/v0/normquery/set-minus"),
        (Method::POST, "/adv/v0/normquery/bids"),
        (Method::DELETE, "/adv/v0/normquery/bids"),
        (Method::PATCH, "/api/advert/v1/bids"),
        (Method::PATCH, "/adv/v0/auction/nms"),
        (Method::PUT, "/adv/v0/auction/placements"),
        (Method::POST, "/adv/v0/all_sku_promo/activate"),
        (Method::POST, "/adv/v0/all_sku_promo/deactivate"),
        (Method::POST, "/adv/v0/all_sku_promo/set_bid"),
        // Wrong methods for the three newly allowlisted read endpoints.
        (Method::POST, PROMOTION_CAMPAIGNS_PATH),
        (Method::POST, PROMOTION_DETAILS_PATH),
        (Method::GET, PROMOTION_BUDGET_PATH),
        (Method::POST, PROMOTION_STATS_PATH),
        (Method::GET, SEARCH_PRODUCT_QUERIES_PATH),
        (Method::GET, SEARCH_ORDERS_POSITIONS_PATH),
        (Method::GET, PROMOTION_MINIMUM_BIDS_PATH),
        (Method::POST, PROMOTION_RECOMMENDATIONS_PATH),
        (Method::GET, PROMOTION_CLUSTER_BIDS_PATH),
        // Near-misses of allowlisted paths.
        (Method::GET, "/ping/"),
        (Method::GET, "/api/v1/tariffs/commission/"),
        (Method::GET, "/adv/v1/promotion/count/"),
        (Method::GET, "/api/advert/v3/adverts/"),
        (Method::GET, "/adv/v1/budget/"),
        (Method::GET, "/api/advert/v4/fullstats/"),
        (Method::POST, "/api/v2/search-report/product/search-texts/"),
        (Method::POST, "/api/v2/search-report/product/orders/"),
        (Method::POST, "/api/advert/v1/bids/min/"),
        (Method::GET, "/api/advert/v0/bids/recommendations/"),
        (Method::POST, "/adv/v0/normquery/get-bids/"),
        // Deprecated and neighboring read paths are not implicitly trusted.
        (Method::GET, "/api/advert/v2/adverts"),
        (Method::GET, "/adv/v3/fullstats"),
        (Method::POST, "/adv/v0/bids/min"),
        (Method::GET, ""),
    ] {
        let error = client
            .request_for_test("account", method.clone(), path)
            .await
            .unwrap_err();
        assert_eq!(
            error.kind(),
            WbErrorKind::EndpointNotAllowed,
            "{method} {path}"
        );
        assert_eq!(error.request_id(), None);
        let message = error.to_string();
        assert!(message.contains(method.as_str()) && message.contains(path));
    }

    // The guard runs before credentials are looked up.
    assert_eq!(
        client
            .request_for_test("unconfigured", Method::POST, "/api/v3/orders")
            .await
            .unwrap_err()
            .kind(),
        WbErrorKind::EndpointNotAllowed
    );

    // Every allowlisted read maps to an explicit quota class. The ping
    // call below passes the guard and only then fails on the
    // network, which is what keeps this test honest.
    assert_eq!(
        RequestClass::for_request(&Method::GET, PING_PATH),
        Some(RequestClass::AnalyticsPing)
    );
    assert_eq!(
        RequestClass::for_request(&Method::POST, SALES_FUNNEL_PATH),
        Some(RequestClass::AnalyticsReport)
    );
    for path in [
        SALES_FUNNEL_HISTORY_PATH,
        SALES_FUNNEL_GROUPED_HISTORY_PATH,
        WAREHOUSE_STOCKS_PATH,
    ] {
        assert_eq!(
            RequestClass::for_request(&Method::POST, path),
            Some(RequestClass::AnalyticsReport)
        );
    }
    for path in [ORDERS_PATH, SALES_PATH] {
        assert_eq!(
            RequestClass::for_request(&Method::GET, path),
            Some(RequestClass::StatisticsReport)
        );
    }
    assert_eq!(
        RequestClass::for_request(&Method::POST, PRODUCT_CARDS_PATH),
        Some(RequestClass::ContentReport)
    );
    assert_eq!(
        RequestClass::for_request(&Method::GET, PRODUCT_PRICES_PATH),
        Some(RequestClass::PricesReport)
    );
    assert_eq!(
        RequestClass::for_request(&Method::GET, TARIFF_COMMISSIONS_PATH),
        Some(RequestClass::CommissionTariff)
    );
    for path in [TARIFF_BOXES_PATH, TARIFF_PALLETS_PATH, TARIFF_RETURNS_PATH] {
        assert_eq!(
            RequestClass::for_request(&Method::GET, path),
            Some(RequestClass::LogisticsTariff)
        );
    }
    assert_eq!(
        RequestClass::for_request(&Method::GET, ACCEPTANCE_COEFFICIENTS_PATH),
        Some(RequestClass::AcceptanceTariff)
    );
    for path in [PROMOTION_CAMPAIGNS_PATH, PROMOTION_DETAILS_PATH] {
        assert_eq!(
            RequestClass::for_request(&Method::GET, path),
            Some(RequestClass::PromotionCampaign)
        );
    }
    assert_eq!(
        RequestClass::for_request(&Method::GET, PROMOTION_STATS_PATH),
        Some(RequestClass::PromotionStats)
    );
    for path in [SEARCH_PRODUCT_QUERIES_PATH, SEARCH_ORDERS_POSITIONS_PATH] {
        assert_eq!(
            RequestClass::for_request(&Method::POST, path),
            Some(RequestClass::SearchReport)
        );
    }
    assert_eq!(
        RequestClass::for_request(&Method::POST, PROMOTION_MINIMUM_BIDS_PATH),
        Some(RequestClass::PromotionMinimumBids)
    );
    assert_eq!(
        RequestClass::for_request(&Method::GET, PROMOTION_RECOMMENDATIONS_PATH),
        Some(RequestClass::PromotionRecommendedBids)
    );
    assert_eq!(
        RequestClass::for_request(&Method::POST, PROMOTION_CLUSTER_BIDS_PATH),
        Some(RequestClass::PromotionClusterBids)
    );
    assert_eq!(
        client.ping("account").await.unwrap_err().kind(),
        WbErrorKind::Network
    );
}

#[test]
fn error_kind_codes_are_stable() {
    let pairs = [
        (WbErrorKind::EndpointNotAllowed, "endpoint_not_allowed"),
        (WbErrorKind::InvalidArguments, "invalid_arguments"),
        (WbErrorKind::MissingCredentials, "missing_credentials"),
        (WbErrorKind::Unauthorized, "unauthorized"),
        (WbErrorKind::Forbidden, "forbidden"),
        (WbErrorKind::SubscriptionRequired, "subscription_required"),
        (WbErrorKind::RateLimited, "rate_limited"),
        (WbErrorKind::Http, "upstream_http_error"),
        (WbErrorKind::Timeout, "timeout"),
        (WbErrorKind::Network, "network_error"),
        (WbErrorKind::Overloaded, "local_overloaded"),
        (WbErrorKind::InvalidJson, "invalid_json"),
        (WbErrorKind::ResponseTooLarge, "response_too_large"),
    ];
    for (kind, code) in pairs {
        assert_eq!(kind.code(), code);
    }
    for error in [
        WbError::EndpointNotAllowed {
            method: Method::POST,
            path: "/api/v3/orders".to_owned(),
        },
        WbError::InvalidArguments { field: "ids" },
        WbError::Unauthorized { request_id: None },
        WbError::Forbidden { request_id: None },
        WbError::SubscriptionRequired { request_id: None },
        WbError::RateLimited {
            request_id: None,
            retry_after: None,
        },
        WbError::LocalRateLimited {
            retry_after: Duration::from_secs(1),
        },
        WbError::ResponseTooLarge {
            limit_bytes: 1,
            actual_bytes: None,
            request_id: None,
        },
    ] {
        assert_eq!(error.request_id(), None);
    }
}
