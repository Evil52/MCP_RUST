use super::*;
use crate::server::inputs_actions::{
    OzonActionProductsInput, OzonDiscountRequestStatus, OzonDiscountRequestsInput,
    OzonFinanceBalanceInput, OzonProductDescriptionInput, OzonProductRatingBySkuInput,
};
use crate::server::inputs_replenishment::{
    SupplyOrderActProductsInput, SupplyOrderActSummaryInput,
};

#[tokio::test]
async fn ozon_actions_and_fbo_act_tools_send_verified_requests() {
    let (server, requests) = mock_server(7);

    server
        .actions(
            RequestIdentity::dev(),
            Parameters(StoreOnlyInput {
                store: Some(StoreId::from("store_a")),
            }),
        )
        .await
        .unwrap();
    server
        .action_candidates(
            RequestIdentity::dev(),
            Parameters(OzonActionProductsInput {
                store: Some(StoreId::from("store_a")),
                action_id: 424_242,
                limit: 50,
                last_id: "cursor-1".to_owned(),
            }),
        )
        .await
        .unwrap();
    server
        .action_products(
            RequestIdentity::dev(),
            Parameters(OzonActionProductsInput {
                store: Some(StoreId::from("store_a")),
                action_id: 424_242,
                limit: 100,
                last_id: String::new(),
            }),
        )
        .await
        .unwrap();
    server
        .supply_order_act_summary(
            RequestIdentity::dev(),
            Parameters(SupplyOrderActSummaryInput {
                store: Some(StoreId::from("store_a")),
                order_id: 9_876_543,
            }),
        )
        .await
        .unwrap();
    server
        .supply_order_act_products(
            RequestIdentity::dev(),
            Parameters(SupplyOrderActProductsInput {
                store: Some(StoreId::from("store_a")),
                supply_id: 11_223,
                act_id: 44_556,
                limit: 200,
                last_id: 10,
            }),
        )
        .await
        .unwrap();
    server
        .shipment_plan_compliance(
            RequestIdentity::dev(),
            Parameters(StoreOnlyInput {
                store: Some(StoreId::from("store_a")),
            }),
        )
        .await
        .unwrap();
    server
        .finance_realization_report_list(
            RequestIdentity::dev(),
            Parameters(StoreOnlyInput {
                store: Some(StoreId::from("store_a")),
            }),
        )
        .await
        .unwrap();

    let first = requests.recv_timeout(Duration::from_secs(3)).unwrap();
    assert!(
        first.starts_with("GET /v1/actions "),
        "expected GET /v1/actions, got: {first}"
    );

    for (path, payload) in [
        (
            "/v2/actions/candidates",
            json!({"action_id": 424_242, "limit": 50, "last_id": "cursor-1"}),
        ),
        (
            "/v2/actions/products",
            json!({"action_id": 424_242, "limit": 100, "last_id": ""}),
        ),
        (
            "/v1/supply-order/act/summary/get",
            json!({"order_id": 9_876_543}),
        ),
        (
            "/v1/supply-order/act/product/get",
            json!({"supply_id": 11_223, "act_id": 44_556, "last_id": 10, "limit": 200}),
        ),
        ("/v1/supply-order/shipment-plan-compliance/get", json!({})),
        ("/v1/report/finance/realization/list", json!({})),
    ] {
        let request = requests.recv_timeout(Duration::from_secs(3)).unwrap();
        assert!(
            request.starts_with(&format!("POST {path} ")),
            "expected POST {path}, got: {request}"
        );
        assert_eq!(
            serde_json::from_str::<Value>(request.split_once("\r\n\r\n").unwrap().1).unwrap(),
            payload
        );
    }
}

#[tokio::test]
async fn new_ozon_tools_validate_bounds_and_enforce_finance_rbac() {
    let (server, requests) = mock_server(0);

    assert!(
        server
            .action_candidates(
                RequestIdentity::dev(),
                Parameters(OzonActionProductsInput {
                    store: Some(StoreId::from("store_a")),
                    action_id: 0,
                    limit: 50,
                    last_id: String::new(),
                }),
            )
            .await
            .is_err()
    );
    assert!(
        server
            .action_products(
                RequestIdentity::dev(),
                Parameters(OzonActionProductsInput {
                    store: Some(StoreId::from("store_a")),
                    action_id: 10,
                    limit: 101,
                    last_id: String::new(),
                }),
            )
            .await
            .is_err()
    );
    assert!(
        server
            .supply_order_act_summary(
                RequestIdentity::dev(),
                Parameters(SupplyOrderActSummaryInput {
                    store: Some(StoreId::from("store_a")),
                    order_id: 0,
                }),
            )
            .await
            .is_err()
    );
    assert!(
        server
            .supply_order_act_products(
                RequestIdentity::dev(),
                Parameters(SupplyOrderActProductsInput {
                    store: Some(StoreId::from("store_a")),
                    supply_id: 1,
                    act_id: 0,
                    limit: 100,
                    last_id: 0,
                }),
            )
            .await
            .is_err()
    );
    assert!(
        server
            .supply_order_act_products(
                RequestIdentity::dev(),
                Parameters(SupplyOrderActProductsInput {
                    store: Some(StoreId::from("store_a")),
                    supply_id: 1,
                    act_id: 2,
                    limit: 100,
                    last_id: u64::MAX,
                }),
            )
            .await
            .is_err()
    );

    let denied = manager_server("manager")
        .finance_realization_report_list(
            RequestIdentity::dev(),
            Parameters(StoreOnlyInput {
                store: Some(StoreId::from("store_a")),
            }),
        )
        .await
        .err()
        .expect("manager must not reach realization report list");
    assert!(
        denied.contains(ROLE_ACCESS_DENIED),
        "manager must not reach realization report list: {denied}"
    );
    assert!(requests.try_recv().is_err());
}

#[tokio::test]
async fn top6_ozon_read_only_tools_send_verified_payloads() {
    let (server, requests) = mock_server(6);

    server
        .discount_requests(
            RequestIdentity::dev(),
            Parameters(OzonDiscountRequestsInput {
                store: Some(StoreId::from("store_a")),
                status: OzonDiscountRequestStatus::New,
                limit: 30,
                last_id: 7,
            }),
        )
        .await
        .unwrap();
    server
        .product_rating_by_sku(
            RequestIdentity::dev(),
            Parameters(OzonProductRatingBySkuInput {
                store: Some(StoreId::from("store_a")),
                skus: vec!["179737222".to_owned()],
            }),
        )
        .await
        .unwrap();
    server
        .product_description(
            RequestIdentity::dev(),
            Parameters(OzonProductDescriptionInput {
                store: Some(StoreId::from("store_a")),
                offer_id: "SKU-1".to_owned(),
                product_id: Some(73_453_843),
            }),
        )
        .await
        .unwrap();
    server
        .finance_balance(
            RequestIdentity::dev(),
            Parameters(OzonFinanceBalanceInput {
                store: Some(StoreId::from("store_a")),
                date_from: "2026-11-01".to_owned(),
                date_to: "2026-11-30".to_owned(),
            }),
        )
        .await
        .unwrap();
    server
        .review_count(
            RequestIdentity::dev(),
            Parameters(StoreOnlyInput {
                store: Some(StoreId::from("store_a")),
            }),
        )
        .await
        .unwrap();
    server
        .question_count(
            RequestIdentity::dev(),
            Parameters(StoreOnlyInput {
                store: Some(StoreId::from("store_a")),
            }),
        )
        .await
        .unwrap();

    for (path, payload) in [
        (
            "/v2/actions/discounts-task/list",
            json!({"last_id": 7, "limit": 30, "status": "NEW"}),
        ),
        ("/v1/product/rating-by-sku", json!({"skus": ["179737222"]})),
        (
            "/v1/product/info/description",
            json!({"offer_id": "SKU-1", "product_id": 73_453_843}),
        ),
        (
            "/v1/finance/balance",
            json!({"date_from": "2026-11-01", "date_to": "2026-11-30"}),
        ),
        ("/v1/review/count", json!({})),
        ("/v1/question/count", json!({})),
    ] {
        let request = requests.recv_timeout(Duration::from_secs(3)).unwrap();
        assert!(
            request.starts_with(&format!("POST {path} ")),
            "expected POST {path}, got: {request}"
        );
        assert_eq!(
            serde_json::from_str::<Value>(request.split_once("\r\n\r\n").unwrap().1).unwrap(),
            payload
        );
    }
}

#[tokio::test]
async fn top6_ozon_tools_validate_inputs_and_enforce_balance_rbac() {
    let (server, requests) = mock_server(0);

    assert_eq!(OzonDiscountRequestStatus::All.as_str(), "ALL");
    assert_eq!(OzonDiscountRequestStatus::Approved.as_str(), "APPROVED");
    assert_eq!(OzonDiscountRequestStatus::Declined.as_str(), "DECLINED");

    assert!(
        server
            .discount_requests(
                RequestIdentity::dev(),
                Parameters(OzonDiscountRequestsInput {
                    store: Some(StoreId::from("store_a")),
                    status: OzonDiscountRequestStatus::All,
                    limit: 51,
                    last_id: 0,
                }),
            )
            .await
            .is_err()
    );
    assert!(
        server
            .discount_requests(
                RequestIdentity::dev(),
                Parameters(OzonDiscountRequestsInput {
                    store: Some(StoreId::from("store_a")),
                    status: OzonDiscountRequestStatus::All,
                    limit: 50,
                    last_id: u64::MAX,
                }),
            )
            .await
            .is_err()
    );
    for bad_skus in [
        vec![],
        vec!["01".to_owned()],
        vec!["12".to_owned(), "12".to_owned()],
    ] {
        assert!(
            server
                .product_rating_by_sku(
                    RequestIdentity::dev(),
                    Parameters(OzonProductRatingBySkuInput {
                        store: Some(StoreId::from("store_a")),
                        skus: bad_skus,
                    }),
                )
                .await
                .is_err()
        );
    }
    assert!(
        server
            .product_description(
                RequestIdentity::dev(),
                Parameters(OzonProductDescriptionInput {
                    store: Some(StoreId::from("store_a")),
                    offer_id: String::new(),
                    product_id: None,
                }),
            )
            .await
            .is_err()
    );
    assert!(
        server
            .product_description(
                RequestIdentity::dev(),
                Parameters(OzonProductDescriptionInput {
                    store: Some(StoreId::from("store_a")),
                    offer_id: String::new(),
                    product_id: Some(0),
                }),
            )
            .await
            .is_err()
    );
    assert!(
        server
            .finance_balance(
                RequestIdentity::dev(),
                Parameters(OzonFinanceBalanceInput {
                    store: Some(StoreId::from("store_a")),
                    date_from: "2026-10-01".to_owned(),
                    date_to: "2026-11-30".to_owned(),
                }),
            )
            .await
            .is_err()
    );

    let denied = manager_server("manager")
        .finance_balance(
            RequestIdentity::dev(),
            Parameters(OzonFinanceBalanceInput {
                store: Some(StoreId::from("store_a")),
                date_from: "2026-11-01".to_owned(),
                date_to: "2026-11-15".to_owned(),
            }),
        )
        .await
        .err()
        .expect("manager must not reach finance balance");
    assert!(
        denied.contains(ROLE_ACCESS_DENIED),
        "manager must not reach finance balance: {denied}"
    );
    assert!(requests.try_recv().is_err());
}
