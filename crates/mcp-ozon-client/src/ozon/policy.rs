/// Every Ozon Seller API path this process is allowed to reach.
///
/// This is the single source of truth for the read-only guarantee: it is
/// enforced by [`super::OzonClient::post`] itself, at the only place where an HTTP
/// request can leave the process, so no caller — present or future — can reach
/// a mutating Ozon endpoint even if a higher layer forgets to check.
pub const ANALYTICS_DATA_PATH: &str = "/v1/analytics/data";

pub const READ_ONLY_ENDPOINT_ALLOWLIST: &[&str] = &[
    ANALYTICS_DATA_PATH,
    "/v1/analytics/product-queries",
    "/v1/analytics/product-queries/details",
    "/v1/analytics/stocks",
    "/v1/analytics/turnover/stocks",
    "/v1/cluster/list",
    "/v1/finance/accrual/by-day",
    "/v1/finance/accrual/postings",
    "/v1/finance/accrual/types",
    "/v1/finance/balance",
    "/v1/finance/cash-flow-statement/list",
    "/v1/finance/mutual-settlement",
    "/v1/finance/realization/by-day",
    "/v1/posting/fbo/cancel-reason/list",
    "/v1/product/info/description",
    "/v1/product/info/stocks-by-warehouse/fbo",
    "/v1/product/info/warehouse/stocks",
    "/v1/product/rating-by-sku",
    "/v1/question/count",
    "/v1/question/list",
    "/v1/rating/history",
    "/v1/rating/summary",
    "/v1/report/finance/realization/list",
    "/v1/returns/list",
    "/v1/review/count",
    "/v1/roles",
    "/v1/supply-order/act/product/get",
    "/v1/supply-order/act/summary/get",
    "/v1/supply-order/bundle",
    "/v1/supply-order/shipment-plan-compliance/get",
    "/v2/actions/candidates",
    "/v2/actions/discounts-task/list",
    "/v2/actions/products",
    "/v2/posting/fbo/get",
    "/v2/posting/fbs/cancel-reason/list",
    "/v2/product/info/stocks-by-warehouse/fbs",
    "/v2/product/pictures/info",
    "/v2/returns/rfbs/list",
    "/v2/review/list",
    "/v2/warehouse/list",
    "/v3/finance/transaction/list",
    "/v3/finance/transaction/totals",
    "/v3/posting/fbo/list",
    "/v3/posting/fbs/get",
    "/v3/product/info/list",
    "/v3/product/list",
    "/v3/supply-order/get",
    "/v3/supply-order/list",
    "/v4/posting/fbs/list",
    "/v4/posting/fbs/unfulfilled/list",
    "/v4/product/info/attributes",
    "/v4/product/info/stocks",
    "/v5/product/info/prices",
];

/// Every Ozon Seller API GET path this process is allowed to reach.
///
/// Enforced by [`super::OzonClient::get`] before reading credentials or leaving
/// the process. Keeping GET paths separate from POST paths guarantees that no
/// route can be called with the wrong HTTP verb.
pub const READ_ONLY_GET_ENDPOINT_ALLOWLIST: &[&str] = &["/v1/actions"];

/// Reserved for future canary-only read endpoints.
///
/// The finance accrual
/// contracts have completed their canary period and now live in the stable
/// allowlist above. The empty constant keeps the feature-flag API compatible
/// while callers migrate away from the old preview switch.
pub const PREVIEW_READ_ONLY_ENDPOINT_ALLOWLIST: &[&str] = &[];

#[must_use]
pub fn is_read_only_endpoint_allowed(endpoint: &str) -> bool {
    READ_ONLY_ENDPOINT_ALLOWLIST.contains(&endpoint)
}

#[must_use]
pub fn is_read_only_get_endpoint_allowed(endpoint: &str) -> bool {
    READ_ONLY_GET_ENDPOINT_ALLOWLIST.contains(&endpoint)
}

pub(super) fn is_search_path(path: &str) -> bool {
    matches!(
        path,
        "/v1/analytics/product-queries" | "/v1/analytics/product-queries/details"
    )
}

#[cfg(test)]
mod tests {
    use super::super::{
        Duration, MIN_REQUEST_INTERVAL, OzonClient, OzonError, RateLimiter, StoreCredentials,
        StoreId,
    };
    use super::*;
    use serde_json::json;
    use std::collections::BTreeMap;

    #[tokio::test]
    async fn search_analytics_has_its_own_gate_and_shares_it_between_both_methods() {
        let limiter = RateLimiter::new();
        limiter
            .try_claim_for("/v1/analytics/product-queries")
            .await
            .unwrap();
        assert!(
            limiter
                .ready_in_for("/v1/analytics/product-queries/details")
                .await
                > Duration::from_secs(60)
        );
        assert!(limiter.ready_in_for(ANALYTICS_DATA_PATH).await <= MIN_REQUEST_INTERVAL);
        tokio::time::sleep(MIN_REQUEST_INTERVAL).await;
        limiter.try_claim_for(ANALYTICS_DATA_PATH).await.unwrap();
    }

    #[tokio::test]
    async fn search_errors_are_terminal_and_do_not_replay() {
        for status in [401, 402, 403, 429, 500] {
            let (url, requests) = crate::test_support::mock_http(vec![(status, "{}".into())]);
            let store = StoreId::from("synthetic");
            let client = OzonClient::new(
                url,
                Duration::from_secs(2),
                BTreeMap::from([(
                    store.clone(),
                    StoreCredentials {
                        client_id: "synthetic-client".into(),
                        api_key: "synthetic-key".into(),
                    },
                )]),
            )
            .unwrap();
            let error = client
                .post(&store, "/v1/analytics/product-queries", json!({}))
                .await
                .unwrap_err();
            assert!(!matches!(error, OzonError::DeadlineExceeded), "{error}");
            assert!(
                requests
                    .recv()
                    .unwrap()
                    .starts_with("POST /v1/analytics/product-queries ")
            );
            assert!(requests.try_recv().is_err());
        }
    }

    #[test]
    fn only_exact_search_read_paths_are_admitted() {
        for path in [
            "/v1/analytics/product-queries",
            "/v1/analytics/product-queries/details",
        ] {
            assert!(is_search_path(path));
            assert!(is_read_only_endpoint_allowed(path));
            for suffix in ["/", "?url=http://127.0.0.1", "/../import", "#fragment"] {
                assert!(!is_read_only_endpoint_allowed(&format!("{path}{suffix}")));
            }
        }
    }

    #[test]
    fn get_and_post_allowlists_are_strictly_separated() {
        assert!(is_read_only_get_endpoint_allowed("/v1/actions"));
        assert!(!is_read_only_endpoint_allowed("/v1/actions"));
        for suffix in ["/", "?x=1", "/products/activate", "/products/update"] {
            assert!(!is_read_only_get_endpoint_allowed(&format!(
                "/v1/actions{suffix}"
            )));
            assert!(!is_read_only_endpoint_allowed(&format!(
                "/v1/actions{suffix}"
            )));
        }
        for post_path in [
            "/v2/actions/candidates",
            "/v2/actions/products",
            "/v1/supply-order/act/summary/get",
            "/v1/supply-order/act/product/get",
            "/v1/supply-order/shipment-plan-compliance/get",
            "/v1/report/finance/realization/list",
        ] {
            assert!(is_read_only_endpoint_allowed(post_path));
            assert!(!is_read_only_get_endpoint_allowed(post_path));
        }
        for mutating in [
            "/v1/actions/products/activate",
            "/v1/actions/products/update",
            "/v2/actions/products/deactivate",
            "/v1/supply-order/act/accept",
        ] {
            assert!(!is_read_only_endpoint_allowed(mutating));
            assert!(!is_read_only_get_endpoint_allowed(mutating));
        }
    }

    #[tokio::test]
    async fn ozon_client_get_enforces_get_allowlist_and_sends_get_request() {
        let (url, requests) = crate::test_support::mock_http(vec![(
            200,
            r#"{"result":[{"id":1,"title":"Autumn sale"}]}"#.into(),
        )]);
        let store = StoreId::from("synthetic");
        let client = OzonClient::new(
            url,
            Duration::from_secs(2),
            BTreeMap::from([(
                store.clone(),
                StoreCredentials {
                    client_id: "synthetic-client".into(),
                    api_key: "synthetic-key".into(),
                },
            )]),
        )
        .unwrap();

        let response = client.get(&store, "/v1/actions").await.unwrap();
        assert_eq!(response["result"][0]["id"], 1);
        let raw_request = requests.recv().unwrap();
        assert!(
            raw_request.starts_with("GET /v1/actions "),
            "expected GET request, got: {raw_request}"
        );

        let err = client
            .get(&store, "/v2/actions/products")
            .await
            .unwrap_err();
        assert!(matches!(err, OzonError::EndpointNotAllowed(_)));
        let err = client
            .post(&store, "/v1/actions", json!({}))
            .await
            .unwrap_err();
        assert!(matches!(err, OzonError::EndpointNotAllowed(_)));
        assert!(requests.try_recv().is_err());
    }
}
