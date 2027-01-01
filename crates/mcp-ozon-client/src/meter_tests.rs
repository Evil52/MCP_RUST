//! One budget covers Seller and Performance requests for this worker.

use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex},
    time::Duration,
};

use crate::ozon::{OzonClient, OzonError};
use mcp_marketplace_types::{StoreCredentials, StoreId};
use mcp_transport::{meter, test_support::mock_http};

struct Refuse;
impl meter::Admission for Refuse {
    fn admit(&self, _: &str, _: &str, _: &str) -> bool {
        false
    }
}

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
    let client = OzonClient::new_for_test(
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

    {
        use crate::ozon_performance::{PerformanceClient, PerformanceError};
        use mcp_marketplace_types::PerformanceCredentials;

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

#[tokio::test]
#[ignore = "requires the isolated reporting PostgreSQL fixture"]
async fn slow_ledger_does_not_spend_the_seller_interval_before_dispatch() {
    use mcp_transport::marketplace_quota::{QuotaError, SharedQuota};
    use std::sync::mpsc;
    use tokio::{
        sync::Notify,
        time::{sleep, timeout},
    };
    struct Barrier {
        entered: Notify,
        release: Mutex<mpsc::Receiver<()>>,
    }
    impl meter::Admission for Barrier {
        fn admit(&self, _: &str, _: &str, _: &str) -> bool {
            self.entered.notify_one();
            self.release
                .lock()
                .unwrap()
                .recv_timeout(Duration::from_secs(5))
                .is_ok()
        }
    }

    let db = std::env::var("POSITION_REPOSITORY_TEST_COLLECTOR_URL").unwrap();
    let (url, requests) = mock_http(vec![(200, "{}".into())]);
    let store = StoreId::new("one");
    let build = |quota| {
        OzonClient::new_for_test(
            &url,
            Duration::from_secs(5),
            BTreeMap::from([(
                StoreId::new("one"),
                StoreCredentials {
                    client_id: "seller-meter-delay".into(),
                    api_key: "test".into(),
                },
            )]),
        )
        .unwrap()
        .with_shared_quota(quota)
    };
    let (release, wait) = mpsc::channel();
    let meter = Arc::new(Barrier {
        entered: Notify::new(),
        release: Mutex::new(wait),
    });
    let a = build(SharedQuota::from_database_url(&db))
        .with_budget(meter::Budget::new(
            Arc::clone(&meter) as Arc<dyn meter::Admission>
        ));
    let quota = SharedQuota::from_database_url(&db);
    quota.preflight().await.unwrap();
    let b = build(quota).with_budget(meter::Budget::new(Arc::new(Refuse)));
    let path = "/v3/product/list";
    let (first, second) = tokio::join!(a.post(&store, path, serde_json::json!({})), async {
        timeout(Duration::from_secs(4), meter.entered.notified())
            .await
            .unwrap();
        // The first provisional slot would have expired before B arrives.
        sleep(Duration::from_millis(160)).await;
        let (attempt, ()) = tokio::join!(b.post(&store, path, serde_json::json!({})), async {
            sleep(Duration::from_millis(80)).await;
            release.send(()).unwrap();
        });
        attempt
    });
    first.unwrap();
    assert!(
        matches!(
            second,
            Err(OzonError::SharedQuota(QuotaError::Limited { .. }))
        ),
        "{second:?}"
    );
    assert_eq!(requests.try_iter().count(), 1);
}

#[tokio::test]
async fn local_analytics_denials_do_not_consume_a_departure() {
    let store = StoreId::new("one");
    let client = OzonClient::new_for_test(
        "http://127.0.0.1:1",
        Duration::from_secs(2),
        BTreeMap::from([(
            StoreId::new("one"),
            StoreCredentials {
                client_id: "seller".into(),
                api_key: "test".into(),
            },
        )]),
    )
    .unwrap()
    .with_budget(meter::Budget::new(Arc::new(Refuse)));
    for _ in 0..2 {
        let response = client
            .post(
                &store,
                crate::ozon::ANALYTICS_DATA_PATH,
                serde_json::json!({}),
            )
            .await;
        assert!(
            matches!(response, Err(OzonError::BudgetDenied)),
            "{response:?}"
        );
    }
}
