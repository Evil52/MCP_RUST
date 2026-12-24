use super::*;

#[tokio::test]
async fn exact_read_only_requests_and_success_responses() {
    let (base_url, requests) = mock_http(vec![
        (200, r#"{"Status":"OK"}"#.to_owned()),
        (200, r#"{"data":{"products":[]}}"#.to_owned()),
        (200, "[]".to_owned()),
        (200, r#"{"data":[]}"#.to_owned()),
        (200, r#"{"items":[]}"#.to_owned()),
        (200, "[]".to_owned()),
        (200, "[]".to_owned()),
    ]);
    let client = client(&format!("{base_url}/"));
    assert!(client.is_configured("account"));
    assert!(!client.is_configured("missing"));
    assert_eq!(client.ping("account").await.unwrap()["Status"], "OK");
    let payload = json!({"limit": 10, "offset": 0});
    assert_eq!(
        client
            .sales_funnel("account", payload.clone())
            .await
            .unwrap()["data"]["products"],
        json!([])
    );
    assert_eq!(
        client
            .sales_funnel_history("account", payload.clone())
            .await
            .unwrap(),
        json!([])
    );
    assert_eq!(
        client
            .sales_funnel_grouped_history("account", payload.clone())
            .await
            .unwrap()["data"],
        json!([])
    );
    assert_eq!(
        client
            .warehouse_stocks("account", payload.clone())
            .await
            .unwrap()["items"],
        json!([])
    );
    assert_eq!(
        client
            .orders("account", "2026-08-01T00:00:00Z".to_owned(), 0)
            .await
            .unwrap(),
        json!([])
    );
    assert_eq!(
        client
            .sales("account", "2026-08-01T00:00:00Z".to_owned(), 1)
            .await
            .unwrap(),
        json!([])
    );

    let ping = requests.recv().unwrap();
    assert!(ping.starts_with("GET /ping HTTP/1.1\r\n"));
    assert!(
        ping.to_ascii_lowercase()
            .contains("authorization: bearer test-token")
    );
    let funnel = requests.recv().unwrap();
    assert!(funnel.starts_with("POST /api/analytics/v3/sales-funnel/products HTTP/1.1\r\n"));
    assert_eq!(
        serde_json::from_str::<Value>(funnel.split_once("\r\n\r\n").unwrap().1).unwrap(),
        payload.clone()
    );
    for expected_path in [
        SALES_FUNNEL_HISTORY_PATH,
        SALES_FUNNEL_GROUPED_HISTORY_PATH,
        WAREHOUSE_STOCKS_PATH,
    ] {
        let request = requests.recv().unwrap();
        assert!(
            request.starts_with(&format!("POST {expected_path} HTTP/1.1\r\n")),
            "{request}"
        );
        assert_eq!(
            serde_json::from_str::<Value>(request.split_once("\r\n\r\n").unwrap().1).unwrap(),
            payload
        );
    }
    let orders = requests.recv().unwrap();
    assert!(orders.starts_with(
        "GET /api/v1/supplier/orders?dateFrom=2026-08-01T00%3A00%3A00Z&flag=0 HTTP/1.1\r\n"
    ));
    let sales = requests.recv().unwrap();
    assert!(sales.starts_with(
        "GET /api/v1/supplier/sales?dateFrom=2026-08-01T00%3A00%3A00Z&flag=1 HTTP/1.1\r\n"
    ));
}

#[tokio::test]
async fn search_and_bid_reads_have_exact_wire_contracts() {
    let (base_url, requests) = mock_http(vec![
        (200, r#"{"data":{"items":[]}}"#.to_owned()),
        (200, r#"{"data":{"items":[]}}"#.to_owned()),
        (200, r#"{"data":[]}"#.to_owned()),
        (200, r#"{"bids":[]}"#.to_owned()),
        (200, r#"{"normQueries":[]}"#.to_owned()),
        (200, r#"{"bids":[]}"#.to_owned()),
    ]);
    let client = client(&base_url);
    assert!(
        client
            .search_product_queries(
                "account",
                "2026-08-10".to_owned(),
                "2026-08-12".to_owned(),
                Some(("2026-08-01".to_owned(), "2026-08-03".to_owned())),
                vec![162_579_635, 166_699_779],
                "openToCart".to_owned(),
                30,
            )
            .await
            .is_ok()
    );
    assert!(
        client
            .search_orders_positions(
                "account",
                "2026-08-06".to_owned(),
                "2026-08-12".to_owned(),
                162_579_635,
                vec!["костюм".to_owned(), "костюм мужской".to_owned()],
            )
            .await
            .is_ok()
    );
    assert!(
        client
            .search_product_queries(
                "account",
                "2026-08-01".to_owned(),
                "2026-08-31".to_owned(),
                None,
                vec![162_579_635],
                "orders".to_owned(),
                1,
            )
            .await
            .is_ok()
    );
    assert!(
        client
            .promotion_minimum_bids(
                "account",
                98_765_432,
                vec![12_345_678, 87_654_321],
                "cpm".to_owned(),
                vec![
                    "combined".to_owned(),
                    "search".to_owned(),
                    "recommendation".to_owned(),
                ],
            )
            .await
            .is_ok()
    );
    assert!(
        client
            .promotion_recommended_bids("account", 987_654_321, 123_456_789)
            .await
            .is_ok()
    );
    assert!(
        client
            .promotion_search_cluster_bids(
                "account",
                vec![(1_825_035, 983_512_347), (1_825_036, 983_512_348)],
            )
            .await
            .is_ok()
    );

    let expected = [
        (
            format!("POST {SEARCH_PRODUCT_QUERIES_PATH} HTTP/1.1\r\n"),
            Some(json!({
                "currentPeriod": {"start": "2026-08-10", "end": "2026-08-12"},
                "pastPeriod": {"start": "2026-08-01", "end": "2026-08-03"},
                "nmIds": [162_579_635, 166_699_779],
                "topOrderBy": "openToCart",
                "includeSubstitutedSKUs": true,
                "includeSearchTexts": true,
                "orderBy": {"field": "avgPosition", "mode": "asc"},
                "limit": 30,
            })),
        ),
        (
            format!("POST {SEARCH_ORDERS_POSITIONS_PATH} HTTP/1.1\r\n"),
            Some(json!({
                "period": {"start": "2026-08-06", "end": "2026-08-12"},
                "nmId": 162_579_635,
                "searchTexts": ["костюм", "костюм мужской"],
            })),
        ),
        (
            format!("POST {SEARCH_PRODUCT_QUERIES_PATH} HTTP/1.1\r\n"),
            Some(json!({
                "currentPeriod": {"start": "2026-08-01", "end": "2026-08-31"},
                "nmIds": [162_579_635],
                "topOrderBy": "orders",
                "includeSubstitutedSKUs": true,
                "includeSearchTexts": true,
                "orderBy": {"field": "avgPosition", "mode": "asc"},
                "limit": 1,
            })),
        ),
        (
            format!("POST {PROMOTION_MINIMUM_BIDS_PATH} HTTP/1.1\r\n"),
            Some(json!({
                "advert_id": 98_765_432,
                "nm_ids": [12_345_678, 87_654_321],
                "payment_type": "cpm",
                "placement_types": ["combined", "search", "recommendation"],
            })),
        ),
        (
            format!(
                "GET {PROMOTION_RECOMMENDATIONS_PATH}?nmId=123456789&advertId=987654321 HTTP/1.1\r\n"
            ),
            None,
        ),
        (
            format!("POST {PROMOTION_CLUSTER_BIDS_PATH} HTTP/1.1\r\n"),
            Some(json!({
                "items": [
                    {"advert_id": 1_825_035, "nm_id": 983_512_347},
                    {"advert_id": 1_825_036, "nm_id": 983_512_348},
                ],
            })),
        ),
    ];

    for (request_line, body) in expected {
        let request = requests.recv_timeout(Duration::from_secs(1)).unwrap();
        assert!(request.starts_with(&request_line), "{request}");
        assert!(
            request
                .to_ascii_lowercase()
                .contains("authorization: bearer test-token")
        );
        if let Some(expected) = body {
            assert_eq!(
                serde_json::from_str::<Value>(request.split_once("\r\n\r\n").unwrap().1).unwrap(),
                expected
            );
        } else {
            assert!(request.ends_with("\r\n\r\n"));
            assert!(!request.to_ascii_lowercase().contains("content-type:"));
        }
    }
    assert!(requests.try_recv().is_err());
}

#[tokio::test]
async fn catalog_price_and_tariff_requests_have_exact_contracts() {
    let (base_url, requests) = mock_http(vec![
        (200, r#"{"cards":[]}"#.to_owned()),
        (200, r#"{"data":{"listGoods":[]}}"#.to_owned()),
        (200, r#"{"report":[]}"#.to_owned()),
        (200, r#"{"response":{"data":{}}}"#.to_owned()),
        (200, r#"{"response":{"data":{}}}"#.to_owned()),
        (200, r#"{"response":{"data":{}}}"#.to_owned()),
        (200, "[]".to_owned()),
        (200, "[]".to_owned()),
    ]);
    let client = client(&base_url);
    let cards_payload = json!({
        "settings": {
            "cursor": {"limit": 100},
            "filter": {"withPhoto": -1}
        }
    });
    assert_eq!(
        client
            .product_cards("account", Some("ru".to_owned()), cards_payload.clone())
            .await
            .unwrap()["cards"],
        json!([])
    );
    assert_eq!(
        client
            .product_prices("account", Some(123_456), 100, 25)
            .await
            .unwrap()["data"]["listGoods"],
        json!([])
    );
    assert_eq!(
        client
            .tariff_commissions("account", Some("en".to_owned()))
            .await
            .unwrap()["report"],
        json!([])
    );
    assert!(
        client
            .tariff_boxes("account", "2026-08-11".to_owned())
            .await
            .is_ok()
    );
    assert!(
        client
            .tariff_pallets("account", "2026-08-12".to_owned())
            .await
            .is_ok()
    );
    assert!(
        client
            .tariff_returns("account", "2026-08-13".to_owned())
            .await
            .is_ok()
    );
    assert_eq!(
        client
            .acceptance_coefficients("account", vec![507, 117_501])
            .await
            .unwrap(),
        json!([])
    );
    assert_eq!(
        client
            .acceptance_coefficients("account", Vec::new())
            .await
            .unwrap(),
        json!([])
    );

    let cards = requests.recv().unwrap();
    assert!(cards.starts_with("POST /content/v2/get/cards/list?locale=ru HTTP/1.1\r\n"));
    assert_eq!(
        serde_json::from_str::<Value>(cards.split_once("\r\n\r\n").unwrap().1).unwrap(),
        cards_payload
    );
    for expected in [
        "GET /api/v2/list/goods/filter?limit=100&offset=25&filterNmID=123456 HTTP/1.1\r\n",
        "GET /api/v1/tariffs/commission?locale=en HTTP/1.1\r\n",
        "GET /api/v1/tariffs/box?date=2026-08-11 HTTP/1.1\r\n",
        "GET /api/v1/tariffs/pallet?date=2026-08-12 HTTP/1.1\r\n",
        "GET /api/v1/tariffs/return?date=2026-08-13 HTTP/1.1\r\n",
        "GET /api/tariffs/v1/acceptance/coefficients?warehouseIDs=507%2C117501 HTTP/1.1\r\n",
        "GET /api/tariffs/v1/acceptance/coefficients HTTP/1.1\r\n",
    ] {
        let request = requests.recv().unwrap();
        assert!(request.starts_with(expected), "{request}");
        assert!(
            request
                .to_ascii_lowercase()
                .contains("authorization: bearer test-token")
        );
    }
}

#[tokio::test]
async fn ping_targets_the_analytics_host() {
    let (analytics_base_url, requests) = mock_http(vec![(200, r#"{"Status":"OK"}"#.to_owned())]);
    let client = WbClient::new_for_test(
        Duration::from_secs(2),
        credentials(),
        "http://127.0.0.1:1",
        &analytics_base_url,
    );
    assert_eq!(client.ping("account").await.unwrap()["Status"], "OK");
    assert!(
        requests
            .recv()
            .unwrap()
            .starts_with("GET /ping HTTP/1.1\r\n")
    );
}

#[tokio::test]
async fn every_request_class_targets_its_dedicated_fixed_host() {
    let (analytics, analytics_requests) = mock_http(vec![
        (200, r#"{"Status":"OK"}"#.to_owned()),
        (200, r#"{"data":{"products":[]}}"#.to_owned()),
    ]);
    let (statistics, statistics_requests) = mock_http(vec![(200, "[]".to_owned())]);
    let (content, content_requests) = mock_http(vec![(200, r#"{"cards":[]}"#.to_owned())]);
    let (prices, prices_requests) =
        mock_http(vec![(200, r#"{"data":{"listGoods":[]}}"#.to_owned())]);
    let (common, common_requests) = mock_http(vec![
        (200, r#"{"report":[]}"#.to_owned()),
        (200, r#"{"response":{"data":{}}}"#.to_owned()),
        (200, "[]".to_owned()),
    ]);
    let (promotion, promotion_requests) = mock_http(vec![
        (200, r#"{"adverts":[],"all":0}"#.to_owned()),
        (200, r#"{"adverts":[]}"#.to_owned()),
        (200, r#"{"adverts":[]}"#.to_owned()),
        (
            200,
            r#"{"adverts":[{"advertId":56,"currency":"RUB","total":100}]}"#.to_owned(),
        ),
        (200, "[]".to_owned()),
    ]);
    let client = WbClient::build(
        Duration::from_secs(2),
        credentials(),
        BaseUrls {
            finance: "http://127.0.0.1:1".to_owned(),
            feedbacks: "http://127.0.0.1:1".to_owned(),
            returns: "http://127.0.0.1:1".to_owned(),
            supplies: "http://127.0.0.1:1".to_owned(),
            analytics,
            statistics,
            content,
            prices,
            common,
            promotion,
            marketplace: "http://127.0.0.1:1".to_owned(),
        },
        ClientPolicy::immediate_single_attempt(Duration::from_secs(2)),
    );

    client.ping("account").await.unwrap();
    client
        .sales_funnel("account", json!({"limit": 1}))
        .await
        .unwrap();
    client
        .orders("account", "2026-08-01T00:00:00Z".to_owned(), 0)
        .await
        .unwrap();
    client
        .product_cards("account", None, json!({"settings":{"cursor":{"limit":1}}}))
        .await
        .unwrap();
    client.product_prices("account", None, 1, 0).await.unwrap();
    client.tariff_commissions("account", None).await.unwrap();
    client
        .tariff_boxes("account", "2026-08-10".to_owned())
        .await
        .unwrap();
    client
        .acceptance_coefficients("account", Vec::new())
        .await
        .unwrap();
    client.promotion_campaigns("account").await.unwrap();
    client
        .promotion_campaign_details("account", vec![12, 34], vec![9, 11], Some("cpm".to_owned()))
        .await
        .unwrap();
    client
        .promotion_campaign_details("account", vec![56], Vec::new(), None)
        .await
        .unwrap();
    client
        .promotion_campaign_budget("account", 56)
        .await
        .unwrap();
    client
        .promotion_stats(
            "account",
            vec![12, 34],
            "2026-08-01".to_owned(),
            "2026-08-11".to_owned(),
        )
        .await
        .unwrap();

    assert!(
        analytics_requests
            .recv_timeout(Duration::from_secs(1))
            .unwrap()
            .starts_with("GET /ping HTTP/1.1\r\n")
    );
    assert!(
        analytics_requests
            .recv_timeout(Duration::from_secs(1))
            .unwrap()
            .starts_with("POST /api/analytics/v3/sales-funnel/products HTTP/1.1\r\n")
    );
    assert!(analytics_requests.try_recv().is_err());
    assert!(
        statistics_requests
            .recv_timeout(Duration::from_secs(1))
            .unwrap()
            .starts_with("GET /api/v1/supplier/orders?dateFrom=")
    );
    assert!(statistics_requests.try_recv().is_err());
    assert!(
        content_requests
            .recv_timeout(Duration::from_secs(1))
            .unwrap()
            .starts_with("POST /content/v2/get/cards/list HTTP/1.1\r\n")
    );
    assert!(content_requests.try_recv().is_err());
    assert!(
        prices_requests
            .recv_timeout(Duration::from_secs(1))
            .unwrap()
            .starts_with("GET /api/v2/list/goods/filter?limit=1&offset=0 HTTP/1.1\r\n")
    );
    assert!(prices_requests.try_recv().is_err());
    for expected in [
        "GET /api/v1/tariffs/commission HTTP/1.1\r\n",
        "GET /api/v1/tariffs/box?date=2026-08-10 HTTP/1.1\r\n",
        "GET /api/tariffs/v1/acceptance/coefficients HTTP/1.1\r\n",
    ] {
        assert!(
            common_requests
                .recv_timeout(Duration::from_secs(1))
                .unwrap()
                .starts_with(expected)
        );
    }
    assert!(common_requests.try_recv().is_err());
    for expected in [
        "GET /adv/v1/promotion/count HTTP/1.1\r\n",
        "GET /api/advert/v2/adverts?ids=12%2C34&statuses=9%2C11&payment_type=cpm HTTP/1.1\r\n",
        "GET /api/advert/v2/adverts?ids=56 HTTP/1.1\r\n",
        "POST /api/advert/v2/budget HTTP/1.1\r\n",
        "GET /adv/v3/fullstats?ids=12%2C34&beginDate=2026-08-01&endDate=2026-08-11 HTTP/1.1\r\n",
    ] {
        let request = promotion_requests
            .recv_timeout(Duration::from_secs(1))
            .unwrap();
        assert!(request.starts_with(expected), "{request}");
        let post = expected.starts_with("POST ");
        assert_eq!(request.ends_with("\r\n\r\n"), !post);
        assert_eq!(request.to_ascii_lowercase().contains("content-type:"), post);
        assert!(
            request
                .to_ascii_lowercase()
                .contains("authorization: bearer test-token")
        );
    }
    assert!(promotion_requests.try_recv().is_err());
}

#[tokio::test]
async fn search_reports_and_bid_reads_use_only_their_fixed_hosts() {
    let (analytics, analytics_requests) = mock_http(vec![
        (200, r#"{"data":{"items":[]}}"#.to_owned()),
        (200, r#"{"data":[]}"#.to_owned()),
    ]);
    let (promotion, promotion_requests) = mock_http(vec![
        (200, r#"{"bids":[]}"#.to_owned()),
        (200, r#"{"normQueries":[]}"#.to_owned()),
        (200, r#"{"bids":[]}"#.to_owned()),
    ]);
    let unreachable = "http://127.0.0.1:1".to_owned();
    let client = WbClient::build(
        Duration::from_secs(2),
        credentials(),
        BaseUrls {
            finance: "http://127.0.0.1:1".to_owned(),
            feedbacks: "http://127.0.0.1:1".to_owned(),
            returns: "http://127.0.0.1:1".to_owned(),
            supplies: "http://127.0.0.1:1".to_owned(),
            analytics,
            statistics: unreachable.clone(),
            content: unreachable.clone(),
            prices: unreachable.clone(),
            marketplace: unreachable.clone(),
            common: unreachable,
            promotion,
        },
        ClientPolicy::immediate_single_attempt(Duration::from_secs(2)),
    );

    client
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
        .unwrap();
    client
        .search_orders_positions(
            "account",
            "2026-08-10".to_owned(),
            "2026-08-10".to_owned(),
            1,
            vec!["ручка".to_owned()],
        )
        .await
        .unwrap();
    client
        .promotion_minimum_bids(
            "account",
            1,
            vec![2],
            "cpc".to_owned(),
            vec!["search".to_owned()],
        )
        .await
        .unwrap();
    client
        .promotion_recommended_bids("account", 1, 2)
        .await
        .unwrap();
    client
        .promotion_search_cluster_bids("account", vec![(1, 2)])
        .await
        .unwrap();

    for expected in [
        format!("POST {SEARCH_PRODUCT_QUERIES_PATH} HTTP/1.1\r\n"),
        format!("POST {SEARCH_ORDERS_POSITIONS_PATH} HTTP/1.1\r\n"),
    ] {
        let request = analytics_requests
            .recv_timeout(Duration::from_secs(1))
            .unwrap();
        assert!(request.starts_with(&expected), "{request}");
    }
    assert!(analytics_requests.try_recv().is_err());
    for expected in [
        format!("POST {PROMOTION_MINIMUM_BIDS_PATH} HTTP/1.1\r\n"),
        format!("GET {PROMOTION_RECOMMENDATIONS_PATH}?nmId=2&advertId=1 HTTP/1.1\r\n"),
        format!("POST {PROMOTION_CLUSTER_BIDS_PATH} HTTP/1.1\r\n"),
    ] {
        let request = promotion_requests
            .recv_timeout(Duration::from_secs(1))
            .unwrap();
        assert!(request.starts_with(&expected), "{request}");
    }
    assert!(promotion_requests.try_recv().is_err());
}
