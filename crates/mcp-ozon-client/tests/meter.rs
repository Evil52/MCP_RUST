//! One budget covers Seller and Performance requests for this worker.

use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex},
    time::Duration,
};

use mcp_marketplace_types::{StoreCredentials, StoreId};
use mcp_ozon_client::ozon::{OzonClient, OzonError};
use mcp_transport::{meter, test_support::mock_http};

#[derive(Default)]
struct Log(Mutex<Vec<String>>);

impl meter::Admission for Log {
    fn admit(&self, market: &str, account: &str, endpoint: &str) -> bool {
        let mut log = self.0.lock().unwrap();
        log.push(format!("{market}:{account}:{endpoint}"));
        log.len() == 1
    }
}

#[tokio::test]
async fn each_attempt_including_retry_reserves_before_departure() {
    let log = Arc::new(Log::default());
    let policy = meter::Budget::new(Arc::clone(&log) as Arc<dyn meter::Admission>);
    let store = StoreId("test-shop".into());
    let (url, requests) = mock_http(vec![(502, "{}".into())]);
    let client = OzonClient::new(
        url,
        Duration::from_secs(3),
        BTreeMap::from([(
            store.clone(),
            StoreCredentials {
                client_id: "test-id".into(),
                api_key: "test-secret".into(),
            },
        )]),
    )
    .unwrap()
    .with_budget(policy.clone());
    let err = client
        .post(&store, "/v3/product/list", serde_json::json!({}))
        .await
        .unwrap_err();
    assert!(matches!(err, OzonError::BudgetDenied));
    assert_eq!(requests.try_iter().count(), 1);
    assert_eq!(
        log.0.lock().unwrap().as_slice(),
        ["ozon:test-shop:/v3/product/list"; 2]
    );

    #[cfg(feature = "test-support")]
    {
        use mcp_marketplace_types::PerformanceCredentials;
        use mcp_ozon_client::ozon_performance::{PerformanceClient, PerformanceError};

        let (origin, requests) = mock_http(vec![(
            200,
            serde_json::json!({
                "access_token":"synthetic", "token_type":"Bearer", "expires_in":3600
            })
            .to_string(),
        )]);
        let performance = PerformanceClient::new_for_test(
            origin,
            Duration::from_secs(3),
            BTreeMap::from([(
                store.clone(),
                PerformanceCredentials {
                    client_id: "test-id".into(),
                    client_secret: "test-secret".into(),
                },
            )]),
        );
        let err = performance
            .with_budget(policy)
            .campaign_objects(&store, 123)
            .await
            .unwrap_err();
        assert!(matches!(err, PerformanceError::BudgetDenied));
        assert_eq!(requests.try_iter().count(), 1);
        assert_eq!(
            log.0.lock().unwrap()[2],
            "performance:test-shop:/api/client/campaign/{campaignId}/objects"
        );
    }
}
