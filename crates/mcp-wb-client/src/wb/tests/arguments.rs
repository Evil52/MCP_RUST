use super::*;

#[tokio::test]
async fn search_report_arguments_fail_closed_before_network() {
    let client = WbClient::new_for_test(
        Duration::from_millis(50),
        credentials(),
        "http://127.0.0.1:1",
        "http://127.0.0.1:1",
    );

    macro_rules! assert_invalid {
        ($future:expr, $field:literal) => {{
            let error = $future.await.unwrap_err();
            assert!(
                matches!(error, WbError::InvalidArguments { field } if field == $field),
                "expected invalid {}, got {error:?}",
                $field
            );
        }};
    }

    assert_invalid!(
        client.search_product_queries(
            "account",
            "2026-8-10".to_owned(),
            "2026-08-10".to_owned(),
            None,
            vec![1],
            "orders".to_owned(),
            1,
        ),
        "current_start"
    );
    assert_invalid!(
        client.search_product_queries(
            "account",
            "2026-08-10".to_owned(),
            "bad".to_owned(),
            None,
            vec![1],
            "orders".to_owned(),
            1,
        ),
        "current_end"
    );
    assert_invalid!(
        client.search_product_queries(
            "account",
            "2026-08-01".to_owned(),
            "2026-09-01".to_owned(),
            None,
            vec![1],
            "orders".to_owned(),
            1,
        ),
        "date_range"
    );
    assert_invalid!(
        client.search_product_queries(
            "account",
            "2026-08-10".to_owned(),
            "2026-08-10".to_owned(),
            Some(("bad".to_owned(), "2026-08-01".to_owned())),
            vec![1],
            "orders".to_owned(),
            1,
        ),
        "past_start"
    );
    assert_invalid!(
        client.search_product_queries(
            "account",
            "2026-08-10".to_owned(),
            "2026-08-10".to_owned(),
            Some(("2026-08-01".to_owned(), "2026-08-02".to_owned())),
            vec![1],
            "orders".to_owned(),
            1,
        ),
        "past_period"
    );
    for nm_ids in [Vec::new(), vec![0], vec![1, 1], (1..=51).collect()] {
        assert_invalid!(
            client.search_product_queries(
                "account",
                "2026-08-10".to_owned(),
                "2026-08-10".to_owned(),
                None,
                nm_ids,
                "orders".to_owned(),
                1,
            ),
            "nm_ids"
        );
    }
    assert_invalid!(
        client.search_product_queries(
            "account",
            "2026-08-10".to_owned(),
            "2026-08-10".to_owned(),
            None,
            vec![1],
            "Orders".to_owned(),
            1,
        ),
        "top_order_by"
    );
    for limit in [0, MAX_SEARCH_REPORT_LIMIT + 1] {
        assert_invalid!(
            client.search_product_queries(
                "account",
                "2026-08-10".to_owned(),
                "2026-08-10".to_owned(),
                None,
                vec![1],
                "orders".to_owned(),
                limit,
            ),
            "limit"
        );
    }

    assert_invalid!(
        client.search_orders_positions(
            "account",
            "2026-08-10".to_owned(),
            "2026-08-09".to_owned(),
            1,
            vec!["ручка".to_owned()],
        ),
        "date_range"
    );
    assert_invalid!(
        client.search_orders_positions(
            "account",
            "2026-08-01".to_owned(),
            "2026-08-08".to_owned(),
            1,
            vec!["ручка".to_owned()],
        ),
        "date_range"
    );
    assert_invalid!(
        client.search_orders_positions(
            "account",
            "2026-08-10".to_owned(),
            "2026-08-10".to_owned(),
            0,
            vec!["ручка".to_owned()],
        ),
        "nm_id"
    );
    for search_texts in [
        Vec::new(),
        vec!["ручка".to_owned(), "ручка".to_owned()],
        vec![" ручка".to_owned()],
        vec!["ручка\nкнопка".to_owned()],
        vec!["я".repeat(129)],
        (1..=31).map(|index| format!("ручка {index}")).collect(),
    ] {
        assert_invalid!(
            client.search_orders_positions(
                "account",
                "2026-08-10".to_owned(),
                "2026-08-10".to_owned(),
                1,
                search_texts,
            ),
            "search_texts"
        );
    }

    assert_eq!(
        validate_search_period(
            "2026-08-01",
            "2026-08-31",
            "start",
            "end",
            MAX_SEARCH_PRODUCT_PERIOD_DAYS,
        )
        .unwrap(),
        31
    );
    assert!(matches!(
        validate_search_period(
            "2026-08-01",
            "2026-09-01",
            "start",
            "end",
            MAX_SEARCH_PRODUCT_PERIOD_DAYS,
        ),
        Err(WbError::InvalidArguments {
            field: "date_range"
        })
    ));
    assert_eq!(
        validate_search_period(
            "2026-08-01",
            "2026-08-07",
            "start",
            "end",
            MAX_SEARCH_ORDERS_PERIOD_DAYS,
        )
        .unwrap(),
        7
    );
    assert!(matches!(
        validate_search_period(
            "2026-08-01",
            "2026-08-08",
            "start",
            "end",
            MAX_SEARCH_ORDERS_PERIOD_DAYS,
        ),
        Err(WbError::InvalidArguments {
            field: "date_range"
        })
    ));
    assert!(
        validate_positive_unique_ids(&(1..=50).collect::<Vec<_>>(), 50, "nm_ids", None).is_ok()
    );
    for value in [
        "openCard",
        "addToCart",
        "openToCart",
        "orders",
        "cartToOrder",
    ] {
        assert!(validate_top_order_by(value).is_ok(), "{value}");
    }
    assert!(validate_search_texts(&vec!["я".repeat(128); 1]).is_ok());
    assert!(
        validate_search_texts(
            &(1..=MAX_SEARCH_REPORT_TEXTS)
                .map(|index| format!("phrase-{index}"))
                .collect::<Vec<_>>()
        )
        .is_ok()
    );
}

#[tokio::test]
async fn bid_read_arguments_fail_closed_before_network() {
    let client = WbClient::new_for_test(
        Duration::from_millis(50),
        credentials(),
        "http://127.0.0.1:1",
        "http://127.0.0.1:1",
    );

    macro_rules! assert_invalid {
        ($future:expr, $field:literal) => {{
            let error = $future.await.unwrap_err();
            assert!(
                matches!(error, WbError::InvalidArguments { field } if field == $field),
                "expected invalid {}, got {error:?}",
                $field
            );
        }};
    }

    for advert_id in [0, MAX_WB_SIGNED_ID + 1] {
        assert_invalid!(
            client.promotion_minimum_bids(
                "account",
                advert_id,
                vec![1],
                "cpm".to_owned(),
                vec!["search".to_owned()],
            ),
            "advert_id"
        );
    }
    for nm_ids in [
        Vec::new(),
        vec![0],
        vec![MAX_WB_SIGNED_ID + 1],
        vec![1, 1],
        (1..=101).collect(),
    ] {
        assert_invalid!(
            client.promotion_minimum_bids(
                "account",
                1,
                nm_ids,
                "cpm".to_owned(),
                vec!["search".to_owned()],
            ),
            "nm_ids"
        );
    }
    assert_invalid!(
        client.promotion_minimum_bids(
            "account",
            1,
            vec![1],
            "CPM".to_owned(),
            vec!["search".to_owned()],
        ),
        "payment_type"
    );
    for placements in [
        Vec::new(),
        vec!["search".to_owned(), "search".to_owned()],
        vec!["recommendations".to_owned()],
        vec![
            "combined".to_owned(),
            "search".to_owned(),
            "recommendation".to_owned(),
            "extra".to_owned(),
        ],
    ] {
        assert_invalid!(
            client.promotion_minimum_bids("account", 1, vec![1], "cpm".to_owned(), placements,),
            "placement_types"
        );
    }

    for (advert_id, nm_id, field) in [
        (0, 1, "advert_id"),
        (MAX_WB_SIGNED_ID + 1, 1, "advert_id"),
        (1, 0, "nm_id"),
        (1, MAX_WB_SIGNED_ID + 1, "nm_id"),
    ] {
        let error = client
            .promotion_recommended_bids("account", advert_id, nm_id)
            .await
            .unwrap_err();
        assert!(matches!(
            error,
            WbError::InvalidArguments { field: actual } if actual == field
        ));
    }

    for items in [
        Vec::new(),
        vec![(0, 1)],
        vec![(1, 0)],
        vec![(MAX_WB_SIGNED_ID + 1, 1)],
        vec![(1, MAX_WB_SIGNED_ID + 1)],
        vec![(1, 2), (1, 2)],
        (1..=101).map(|value| (value, value)).collect(),
    ] {
        assert_invalid!(
            client.promotion_search_cluster_bids("account", items),
            "items"
        );
    }

    assert!(
        validate_positive_unique_ids(
            &(1..=100).collect::<Vec<_>>(),
            100,
            "nm_ids",
            Some(MAX_WB_SIGNED_ID),
        )
        .is_ok()
    );
    assert!(
        validate_placement_types(&[
            "combined".to_owned(),
            "search".to_owned(),
            "recommendation".to_owned(),
        ])
        .is_ok()
    );
    assert!(
        validate_bid_items(
            &(1..=MAX_PROMOTION_CLUSTER_BID_ITEMS as u64)
                .map(|value| (value, value))
                .collect::<Vec<_>>()
        )
        .is_ok()
    );
}

#[tokio::test]
async fn promotion_arguments_fail_closed_before_any_network_attempt() {
    let client = WbClient::new_for_test(
        Duration::from_millis(100),
        credentials(),
        "http://127.0.0.1:1",
        "http://127.0.0.1:1",
    );

    for ids in [Vec::new(), vec![0], vec![1, 1], (1..=51).collect()] {
        let error = client
            .promotion_campaign_details("account", ids, Vec::new(), None)
            .await
            .unwrap_err();
        assert!(matches!(error, WbError::InvalidArguments { field: "ids" }));
    }
    for statuses in [vec![0], vec![4, 4], vec![-1, 4, 7, 8, 9, 11, 11]] {
        let error = client
            .promotion_campaign_details("account", vec![1], statuses, None)
            .await
            .unwrap_err();
        assert!(matches!(
            error,
            WbError::InvalidArguments { field: "statuses" }
        ));
    }
    let error = client
        .promotion_campaign_details("account", vec![1], Vec::new(), Some("CPM".to_owned()))
        .await
        .unwrap_err();
    assert!(matches!(
        error,
        WbError::InvalidArguments {
            field: "payment_type"
        }
    ));
    for advert_id in [0, i64::MAX as u64 + 1] {
        assert!(matches!(
            client
                .promotion_campaign_budget("account", advert_id)
                .await
                .unwrap_err(),
            WbError::InvalidArguments { field: "advert_id" }
        ));
    }

    for ids in [Vec::new(), vec![0], vec![1, 1], (1..=51).collect()] {
        let error = client
            .promotion_stats(
                "account",
                ids,
                "2026-08-01".to_owned(),
                "2026-08-02".to_owned(),
            )
            .await
            .unwrap_err();
        assert!(matches!(error, WbError::InvalidArguments { field: "ids" }));
    }
    for (begin_date, end_date, field) in [
        ("not-a-date", "2026-08-02", "begin_date"),
        ("2026-8-01", "2026-08-02", "begin_date"),
        ("2026-08-01", "not-a-date", "end_date"),
        ("2026-08-02", "2026-08-01", "date_range"),
        ("2026-08-01", "2026-09-01", "date_range"),
    ] {
        let error = client
            .promotion_stats(
                "account",
                vec![1],
                begin_date.to_owned(),
                end_date.to_owned(),
            )
            .await
            .unwrap_err();
        assert!(matches!(
            error,
            WbError::InvalidArguments { field: actual } if actual == field
        ));
    }

    assert_eq!(
        WbError::InvalidArguments { field: "ids" }.kind(),
        WbErrorKind::InvalidArguments
    );
}
