use super::*;

#[test]
fn production_policy_is_endpoint_specific_and_has_a_total_deadline() {
    let policy = ClientPolicy::production(Duration::from_secs(5));
    assert_eq!(
        policy.interval(RequestClass::AnalyticsPing),
        Duration::from_secs(10)
    );
    assert_eq!(
        policy.interval(RequestClass::AnalyticsReport),
        Duration::from_secs(20)
    );
    assert_eq!(
        policy.interval(RequestClass::StatisticsReport),
        Duration::from_secs(60)
    );
    assert_eq!(
        policy.interval(RequestClass::ContentReport),
        Duration::from_millis(600)
    );
    assert_eq!(
        policy.interval(RequestClass::PricesReport),
        Duration::from_millis(600)
    );
    assert_eq!(
        policy.interval(RequestClass::CommissionTariff),
        Duration::from_secs(60)
    );
    assert_eq!(
        policy.interval(RequestClass::LogisticsTariff),
        Duration::from_secs(1)
    );
    assert_eq!(
        policy.interval(RequestClass::AcceptanceTariff),
        Duration::from_secs(10)
    );
    assert_eq!(
        policy.interval(RequestClass::PromotionCampaign),
        Duration::from_millis(250)
    );
    assert_eq!(
        policy.interval(RequestClass::PromotionStats),
        Duration::from_secs(20)
    );
    assert_eq!(
        policy.interval(RequestClass::SearchReport),
        Duration::from_secs(20)
    );
    assert_eq!(
        policy.interval(RequestClass::PromotionMinimumBids),
        Duration::from_secs(3)
    );
    assert_eq!(
        policy.interval(RequestClass::PromotionRecommendedBids),
        Duration::from_secs(12)
    );
    assert_eq!(
        policy.interval(RequestClass::PromotionClusterBids),
        Duration::from_millis(200)
    );
    assert_eq!(policy.max_attempts, 3);
    assert_eq!(policy.logical_timeout, Duration::from_secs(10));
    for request_class in [
        RequestClass::AnalyticsPing,
        RequestClass::AnalyticsReport,
        RequestClass::ContentReport,
        RequestClass::PricesReport,
        RequestClass::LogisticsTariff,
        RequestClass::AcceptanceTariff,
        RequestClass::PromotionCampaign,
        RequestClass::PromotionStats,
        RequestClass::PromotionMinimumBids,
        RequestClass::PromotionRecommendedBids,
        RequestClass::PromotionClusterBids,
    ] {
        assert!(request_class.allows_automatic_retry());
    }
    for request_class in [
        RequestClass::StatisticsReport,
        RequestClass::CommissionTariff,
        RequestClass::SearchReport,
    ] {
        assert!(!request_class.allows_automatic_retry());
    }
    assert_eq!(
        ClientPolicy::production(Duration::from_secs(300)).logical_timeout,
        MAX_LOGICAL_REQUEST_DURATION
    );
    assert_eq!(
        RequestClass::for_request(&Method::GET, PING_PATH),
        Some(RequestClass::AnalyticsPing)
    );
    assert_eq!(
        RequestClass::for_request(&Method::POST, SALES_FUNNEL_PATH),
        Some(RequestClass::AnalyticsReport)
    );
    assert_eq!(
        RequestClass::for_request(&Method::GET, ORDERS_PATH),
        Some(RequestClass::StatisticsReport)
    );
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
    assert_eq!(
        RequestClass::for_request(&Method::GET, TARIFF_BOXES_PATH),
        Some(RequestClass::LogisticsTariff)
    );
    assert_eq!(
        RequestClass::for_request(&Method::GET, ACCEPTANCE_COEFFICIENTS_PATH),
        Some(RequestClass::AcceptanceTariff)
    );
    assert_eq!(
        RequestClass::for_request(&Method::GET, PROMOTION_CAMPAIGNS_PATH),
        Some(RequestClass::PromotionCampaign)
    );
    assert_eq!(
        RequestClass::for_request(&Method::POST, PROMOTION_BUDGET_PATH),
        Some(RequestClass::PromotionBudgets)
    );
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
        RequestClass::for_request(&Method::GET, "/not-allowed"),
        None
    );

    let urls = BaseUrls::production();
    assert_eq!(urls.base_url(ApiHost::Analytics), ANALYTICS_API_BASE_URL);
    assert_eq!(urls.base_url(ApiHost::Statistics), STATISTICS_API_BASE_URL);
    assert_eq!(urls.base_url(ApiHost::Content), CONTENT_API_BASE_URL);
    assert_eq!(urls.base_url(ApiHost::Prices), PRICES_API_BASE_URL);
    assert_eq!(urls.base_url(ApiHost::Common), COMMON_API_BASE_URL);
    assert_eq!(urls.base_url(ApiHost::Promotion), PROMOTION_API_BASE_URL);
    assert_eq!(
        urls.base_url(ApiHost::Marketplace),
        MARKETPLACE_API_BASE_URL
    );
}

#[test]
fn production_promotion_stats_retry_wait_fits_the_sixty_second_deadline() {
    let policy = ClientPolicy::production(Duration::from_secs(30));
    assert_eq!(policy.logical_timeout, Duration::from_secs(60));
    assert_eq!(
        policy.interval(RequestClass::PromotionStats),
        Duration::from_secs(20)
    );
    assert!(retry_wait_fits_deadline(
        policy.logical_timeout,
        policy.base_retry_delay,
        policy.interval(RequestClass::PromotionStats),
    ));

    // Equality is deliberately rejected: a retry needs non-zero time for
    // permit acquisition, transport and response decoding after the gate.
    assert!(!retry_wait_fits_deadline(
        Duration::from_secs(20),
        policy.base_retry_delay,
        Duration::from_secs(20),
    ));
    assert!(!retry_wait_fits_deadline(
        Duration::from_secs(19),
        policy.base_retry_delay,
        Duration::from_secs(20),
    ));
}

#[test]
fn endpoint_policy_table_matches_the_immutable_security_snapshot() {
    let expected = [
        (
            Method::POST,
            "/api/analytics/v1/stocks-report/seller-warehouses",
            "analytics:/api/analytics/v1/stocks-report/seller-warehouses",
            ApiHost::Analytics,
            RequestClass::AnalyticsReport,
        ),
        (
            Method::POST,
            finance::FINANCE_LIST_PATH,
            "finance:/api/finance/v1/sales-reports/list",
            ApiHost::Finance,
            RequestClass::FinanceReport,
        ),
        (
            Method::POST,
            finance::FINANCE_REPORT_ID_PATH,
            "finance:/api/finance/v1/sales-reports/detailed/{reportId}",
            ApiHost::Finance,
            RequestClass::FinanceReport,
        ),
        (
            Method::POST,
            FINANCE_DETAILS_PATH,
            "finance:/api/finance/v1/sales-reports/detailed",
            ApiHost::Finance,
            RequestClass::FinanceReport,
        ),
        (
            Method::GET,
            SELLER_WAREHOUSES_PATH,
            "marketplace:/api/v3/warehouses",
            ApiHost::Marketplace,
            RequestClass::SellerInventory,
        ),
        (
            Method::POST,
            SELLER_STOCKS_PATH,
            "marketplace:/api/v3/stocks/{warehouseId}",
            ApiHost::Marketplace,
            RequestClass::SellerInventory,
        ),
        (
            Method::GET,
            PING_PATH,
            "analytics:/ping",
            ApiHost::Analytics,
            RequestClass::AnalyticsPing,
        ),
        (
            Method::POST,
            SALES_FUNNEL_PATH,
            "analytics:/api/analytics/v3/sales-funnel/products",
            ApiHost::Analytics,
            RequestClass::AnalyticsReport,
        ),
        (
            Method::POST,
            SALES_FUNNEL_HISTORY_PATH,
            "analytics:/api/analytics/v3/sales-funnel/products/history",
            ApiHost::Analytics,
            RequestClass::AnalyticsReport,
        ),
        (
            Method::POST,
            SALES_FUNNEL_GROUPED_HISTORY_PATH,
            "analytics:/api/analytics/v3/sales-funnel/grouped/history",
            ApiHost::Analytics,
            RequestClass::AnalyticsReport,
        ),
        (
            Method::POST,
            WAREHOUSE_STOCKS_PATH,
            "analytics:/api/analytics/v1/stocks-report/wb-warehouses",
            ApiHost::Analytics,
            RequestClass::AnalyticsReport,
        ),
        (
            Method::GET,
            ORDERS_PATH,
            "statistics:/api/v1/supplier/orders",
            ApiHost::Statistics,
            RequestClass::StatisticsReport,
        ),
        (
            Method::GET,
            SALES_PATH,
            "statistics:/api/v1/supplier/sales",
            ApiHost::Statistics,
            RequestClass::StatisticsReport,
        ),
        (
            Method::POST,
            PRODUCT_CARDS_PATH,
            "content:/content/v2/get/cards/list",
            ApiHost::Content,
            RequestClass::ContentReport,
        ),
        (
            Method::GET,
            PRODUCT_PRICES_PATH,
            "prices:/api/v2/list/goods/filter",
            ApiHost::Prices,
            RequestClass::PricesReport,
        ),
        (
            Method::GET,
            TARIFF_COMMISSIONS_PATH,
            "common:/api/v1/tariffs/commission",
            ApiHost::Common,
            RequestClass::CommissionTariff,
        ),
        (
            Method::GET,
            TARIFF_BOXES_PATH,
            "common:/api/v1/tariffs/box",
            ApiHost::Common,
            RequestClass::LogisticsTariff,
        ),
        (
            Method::GET,
            TARIFF_PALLETS_PATH,
            "common:/api/v1/tariffs/pallet",
            ApiHost::Common,
            RequestClass::LogisticsTariff,
        ),
        (
            Method::GET,
            TARIFF_RETURNS_PATH,
            "common:/api/v1/tariffs/return",
            ApiHost::Common,
            RequestClass::LogisticsTariff,
        ),
        (
            Method::GET,
            ACCEPTANCE_COEFFICIENTS_PATH,
            "common:/api/tariffs/v1/acceptance/coefficients",
            ApiHost::Common,
            RequestClass::AcceptanceTariff,
        ),
        (
            Method::GET,
            PROMOTION_CAMPAIGNS_PATH,
            "promotion:/adv/v1/promotion/count",
            ApiHost::Promotion,
            RequestClass::PromotionCampaign,
        ),
        (
            Method::GET,
            PROMOTION_DETAILS_PATH,
            "promotion:/api/advert/v3/adverts",
            ApiHost::Promotion,
            RequestClass::PromotionCampaign,
        ),
        (
            Method::POST,
            PROMOTION_BUDGET_PATH,
            "promotion:/api/advert/v2/budget",
            ApiHost::Promotion,
            RequestClass::PromotionBudgets,
        ),
        (
            Method::GET,
            PROMOTION_BALANCE_PATH,
            "promotion:/adv/v1/balance",
            ApiHost::Promotion,
            RequestClass::PromotionBalance,
        ),
        (
            Method::GET,
            PROMOTION_STATS_PATH,
            "promotion:/api/advert/v4/fullstats",
            ApiHost::Promotion,
            RequestClass::PromotionStats,
        ),
        (
            Method::POST,
            SEARCH_PRODUCT_QUERIES_PATH,
            "analytics:/api/v2/search-report/product/search-texts",
            ApiHost::Analytics,
            RequestClass::SearchReport,
        ),
        (
            Method::POST,
            SEARCH_ORDERS_POSITIONS_PATH,
            "analytics:/api/v2/search-report/product/orders",
            ApiHost::Analytics,
            RequestClass::SearchReport,
        ),
        (
            Method::POST,
            PROMOTION_MINIMUM_BIDS_PATH,
            "promotion:/api/advert/v1/bids/min",
            ApiHost::Promotion,
            RequestClass::PromotionMinimumBids,
        ),
        (
            Method::GET,
            PROMOTION_RECOMMENDATIONS_PATH,
            "promotion:/api/advert/v0/bids/recommendations",
            ApiHost::Promotion,
            RequestClass::PromotionRecommendedBids,
        ),
        (
            Method::POST,
            PROMOTION_CLUSTER_BIDS_PATH,
            "promotion:/adv/v0/normquery/get-bids",
            ApiHost::Promotion,
            RequestClass::PromotionClusterBids,
        ),
    ];
    assert_eq!(READ_ONLY_ENDPOINT_ALLOWLIST.len(), expected.len());
    for (policy, (method, path, label, host, request_class)) in
        READ_ONLY_ENDPOINT_ALLOWLIST.iter().zip(expected)
    {
        assert_eq!(policy.method, method, "method drift for {path}");
        assert_eq!(policy.path, path, "path drift for {path}");
        assert_eq!(policy.label, label, "observability label drift for {path}");
        assert_eq!(policy.host, host, "host drift for {path}");
        assert_eq!(
            policy.request_class, request_class,
            "quota class drift for {path}"
        );
    }

    let mut pairs = READ_ONLY_ENDPOINT_ALLOWLIST
        .iter()
        .map(|policy| (policy.method.as_str(), policy.path))
        .collect::<Vec<_>>();
    let original_len = pairs.len();
    pairs.sort_unstable();
    pairs.dedup();
    assert_eq!(pairs.len(), original_len);

    for policy in READ_ONLY_ENDPOINT_ALLOWLIST {
        assert!(policy.path.starts_with('/'));
        assert!(!policy.path.contains("//"));
        let path = if policy.path == SELLER_STOCKS_PATH {
            "/api/v3/stocks/123"
        } else if policy.path == finance::FINANCE_REPORT_ID_PATH {
            "/api/finance/v1/sales-reports/detailed/123"
        } else {
            policy.path
        };
        assert_eq!(
            EndpointPolicy::for_request(&policy.method, path)
                .map(|found| (found.host, found.request_class)),
            Some((policy.host, policy.request_class))
        );
    }
}
