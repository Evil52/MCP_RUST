//! Request budgets belong to clients and cover their retry loops.
#![cfg(feature = "test-support")]

use mcp_transport::meter::{Admission, Budget};
use mcp_wb_client::wb::{
    WbError,
    test_support::{StatsPolicy, raw_http, raw_response, stats_client},
};
use serde_json::json;
use std::sync::{Arc, Mutex};
use std::time::Duration;

#[derive(Default)]
struct OneDeparture(Mutex<Vec<String>>);

impl Admission for OneDeparture {
    fn admit(&self, market: &str, account: &str, endpoint: &str) -> bool {
        let mut calls = self.0.lock().unwrap();
        calls.push(format!("{market}:{account}:{endpoint}"));
        calls.len() == 1
    }
}

#[tokio::test]
async fn each_retry_reserves_units_and_a_denial_never_reaches_the_peer() {
    let meter = Arc::new(OneDeparture::default());
    let (base, requests, task) = raw_http(vec![raw_response(503, "", b"{}")]);
    let client = stats_client(&base, Duration::ZERO, StatsPolicy::Production)
        .with_budget(Budget::new(Arc::clone(&meter) as Arc<dyn Admission>));
    let result = client.product_cards("account", None, json!({})).await;
    assert!(matches!(
        result,
        Err(WbError::InvalidArguments {
            field: "wb_budget_denied"
        })
    ));
    task.join().unwrap();
    assert_eq!(requests.try_iter().count(), 1);
    let result = client
        .seller_warehouse_stocks("account", 123, vec![1])
        .await;
    assert!(matches!(
        result,
        Err(WbError::InvalidArguments {
            field: "wb_budget_denied"
        })
    ));
    assert_eq!(
        *meter.0.lock().unwrap(),
        [
            "wb:account:content:/content/v2/get/cards/list",
            "wb:account:content:/content/v2/get/cards/list",
            "wb:account:marketplace:/api/v3/stocks/{warehouseId}",
        ]
    );
}
