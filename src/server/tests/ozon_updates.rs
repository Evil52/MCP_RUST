use super::*;
use crate::server::inputs_actions::OzonActionProductsInput;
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

    let denied = manager_server("manager_a")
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
