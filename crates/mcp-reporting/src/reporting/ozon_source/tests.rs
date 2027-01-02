mod sales;
mod snapshots;
use std::{
    collections::{BTreeMap, VecDeque},
    sync::Mutex,
};

use chrono::{NaiveDate, TimeZone, Utc};
use serde_json::json;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

use super::*;
use crate::reporting::postgres_collector::FinanceCategory;
use mcp_marketplace_types::StoreCredentials;

/// A local admission refusal never reached Ozon, so re-offering the page
/// cannot duplicate a marketplace request. Before this, one transient
/// burst of contention aborted the whole account run and discarded every
/// page already collected, because snapshots publish atomically.
#[tokio::test(start_paused = true)]
async fn a_transient_local_overload_does_not_discard_the_run() {
    let subscriber = tracing_subscriber::fmt()
        .with_max_level(tracing::Level::WARN)
        .with_writer(std::io::sink)
        .finish();
    let _subscriber_guard = tracing::subscriber::set_default(subscriber);
    let calls = std::cell::Cell::new(0_usize);
    let forced_failure = std::cell::Cell::new(None);
    let mut attempt_once = || async {
        calls.set(calls.get() + 1);
        forced_failure.get().map_or_else(
            || {
                if calls.get() < 3 {
                    Err(OzonErrorKind::Overloaded)
                } else {
                    Ok(serde_json::json!({"result": "ok"}))
                }
            },
            Err,
        )
    };
    let value = retry_local_overload("/v3/posting/fbo/list", &mut attempt_once)
        .await
        .expect("a transient local refusal must not fail the page");
    assert_eq!(value["result"], "ok");
    assert_eq!(calls.get(), 3);

    forced_failure.set(Some(OzonErrorKind::Overloaded));
    let error = retry_local_overload("/v3/posting/fbo/list", &mut attempt_once)
        .await
        .expect_err("the same request closure must honor the bounded retry budget");
    assert_eq!(
        error,
        OzonReportSourceError::Upstream(OzonErrorKind::Overloaded)
    );
    assert_eq!(calls.get(), 3 + OVERLOAD_RETRY_ATTEMPTS);

    // Only the local refusal is retried. An upstream failure has already
    // reached Ozon, so repeating it would be a second marketplace request.
    let calls_before_upstream_failure = calls.get();
    forced_failure.set(Some(OzonErrorKind::RateLimited));
    let error = retry_local_overload("/v3/posting/fbo/list", &mut attempt_once)
        .await
        .expect_err("an upstream failure is surfaced");
    assert_eq!(
        error,
        OzonReportSourceError::Upstream(OzonErrorKind::RateLimited)
    );
    assert_eq!(calls.get(), calls_before_upstream_failure + 1);
}

struct FixtureTransport(Mutex<VecDeque<Result<Value, OzonReportSourceError>>>);

impl OzonReportTransport for FixtureTransport {
    fn post<'a>(
        &'a self,
        _request: OzonReportRequest,
    ) -> Pin<Box<dyn Future<Output = Result<Value, OzonReportSourceError>> + Send + 'a>> {
        Box::pin(async move { self.0.lock().unwrap().pop_front().unwrap() })
    }
}

struct RecordingTransport {
    responses: Mutex<VecDeque<Result<Value, OzonReportSourceError>>>,
    paths: Mutex<Vec<&'static str>>,
}

impl OzonReportTransport for RecordingTransport {
    fn post<'a>(
        &'a self,
        request: OzonReportRequest,
    ) -> Pin<Box<dyn Future<Output = Result<Value, OzonReportSourceError>> + Send + 'a>> {
        Box::pin(async move {
            self.paths.lock().unwrap().push(request.path);
            self.responses.lock().unwrap().pop_front().unwrap()
        })
    }
}

#[tokio::test]
async fn stock_collection_reads_both_warehouse_schemes_in_order() {
    let transport = RecordingTransport {
        responses: Mutex::new(VecDeque::from([
            Ok(json!({"products":[],"cursor":"","has_next":false})),
            Ok(json!({"products":[],"cursor":"","has_next":false})),
        ])),
        paths: Mutex::new(Vec::new()),
    };
    let source = OzonReportSource::new(&transport);

    assert!(source.collect_stock_pages().await.unwrap().is_empty());
    assert_eq!(
        transport.paths.lock().unwrap().as_slice(),
        [
            "/v1/product/info/stocks-by-warehouse/fbo",
            "/v2/product/info/stocks-by-warehouse/fbs",
        ]
    );
}

#[tokio::test]
async fn stock_collection_propagates_a_non_fallback_fbo_failure() {
    let transport = RecordingTransport {
        responses: Mutex::new(VecDeque::from([Err(OzonReportSourceError::Upstream(
            OzonErrorKind::RateLimited,
        ))])),
        paths: Mutex::new(Vec::new()),
    };
    let source = OzonReportSource::new(&transport);

    assert_eq!(
        source.collect_stock_pages().await,
        Err(OzonReportSourceError::Upstream(OzonErrorKind::RateLimited))
    );
    assert_eq!(
        transport.paths.lock().unwrap().as_slice(),
        ["/v1/product/info/stocks-by-warehouse/fbo"]
    );
}

#[tokio::test]
async fn retired_fbo_route_uses_the_bounded_fulfillment_fallback() {
    let transport = RecordingTransport {
        responses: Mutex::new(VecDeque::from([
            Err(OzonReportSourceError::Upstream(OzonErrorKind::Http)),
            Ok(json!({
                "items":[{
                    "product_id":1,
                    "stocks":[
                        {"type":"fbo","sku":99,"present":4,"reserved":1},
                        {"type":"fbs","sku":99,"present":2,"reserved":0}
                    ]
                }],
                "cursor":""
            })),
        ])),
        paths: Mutex::new(Vec::new()),
    };
    let source = OzonReportSource::new(&transport);

    let facts = source.collect_stock_pages().await.unwrap();

    assert_eq!(facts.len(), 2);
    assert_eq!(facts[0].warehouse_id, "sku-fulfillment-v2:fbo");
    assert_eq!(facts[0].sku, 99);
    assert_eq!(facts[0].sellable_units, 3);
    assert_eq!(facts[1].warehouse_id, "sku-fulfillment-v2:fbs");
    assert_eq!(
        transport.paths.lock().unwrap().as_slice(),
        [
            "/v1/product/info/stocks-by-warehouse/fbo",
            "/v4/product/info/stocks",
        ]
    );
}

#[tokio::test]
async fn retired_fbo_route_rejects_an_invalid_fulfillment_fallback_page() {
    let transport = RecordingTransport {
        responses: Mutex::new(VecDeque::from([
            Err(OzonReportSourceError::Upstream(OzonErrorKind::Http)),
            Ok(json!({"items": "invalid", "cursor": ""})),
        ])),
        paths: Mutex::new(Vec::new()),
    };
    let source = OzonReportSource::new(&transport);

    assert_eq!(
        source.collect_stock_pages().await,
        Err(OzonReportSourceError::InvalidStocksResponse)
    );
    assert_eq!(
        transport.paths.lock().unwrap().as_slice(),
        [
            "/v1/product/info/stocks-by-warehouse/fbo",
            "/v4/product/info/stocks",
        ]
    );
}

#[tokio::test]
async fn stock_collection_propagates_an_fbs_failure_after_fbo_completed() {
    let source = OzonReportSource::new(FixtureTransport(Mutex::new(VecDeque::from([
        Ok(json!({"products": [], "cursor": "", "has_next": false})),
        Err(OzonReportSourceError::Transport),
    ]))));

    assert_eq!(
        source.collect_stock_pages().await,
        Err(OzonReportSourceError::Transport)
    );
}

#[tokio::test]
async fn source_normalizes_only_valid_read_only_pages() {
    let source = OzonReportSource::new(FixtureTransport(Mutex::new(VecDeque::from([
        Ok(json!({"result":{"data":[{
            "dimensions":[{"id":"1"},{"id":"2026-08-16"}],
            "metrics":["1.00", 2]
        }]}})),
        Ok(json!({
            "products":[{"sku":1,"warehouse_id":11,"present":4,"reserved":1}],
            "cursor":"",
            "has_next":false
        })),
        Ok(json!({
            "products":[{
                "sku":1,"warehouse_id":22,"present":5,"reserved":1,"free_stock":2
            }],
            "cursor":"",
            "has_next":false
        })),
        Ok(
            json!({"items":[{"product_id":1,"price":{"currency_code":"RUB","price":"2","old_price":"0"}}],"cursor":""}),
        ),
    ]))));
    let day = NaiveDate::from_ymd_opt(2026, 8, 16).unwrap();
    let sales = source.sales_page(day, day, 0).await.unwrap();
    assert_eq!(sales[0].ordered_units, 2);
    assert_eq!(sales[0].returned_units, None);
    assert_eq!(sales[0].cancelled_units, None);
    let stocks = source.collect_stock_pages().await.unwrap();
    assert_eq!(stocks.len(), 2);
    assert_eq!(stocks[0].warehouse_id, "fbo:11");
    assert_eq!(stocks[0].sellable_units, 3);
    assert_eq!(stocks[1].warehouse_id, "fbs:22");
    assert_eq!(stocks[1].sellable_units, 2);
    assert_eq!(
        source.collect_price_pages().await.unwrap()[0].price_minor,
        200
    );
}

#[tokio::test]
async fn source_hides_transport_and_parse_details() {
    let source = OzonReportSource::new(FixtureTransport(Mutex::new(VecDeque::from([
        Err(OzonReportSourceError::Transport),
        Ok(json!({"items":"invalid"})),
        Ok(json!({"result":{"data":[{"dimensions":[],"metrics":[]}]}})),
    ]))));
    let day = NaiveDate::from_ymd_opt(2026, 8, 16).unwrap();
    assert_eq!(
        source.sales_page(day, day, 0).await,
        Err(OzonReportSourceError::Transport)
    );
    assert_eq!(
        source.collect_stock_pages().await,
        Err(OzonReportSourceError::InvalidStocksResponse)
    );
    assert_eq!(
        source.sales_page(day, day, 0).await.unwrap_err().code(),
        "invalid_sales_response"
    );
}

#[tokio::test]
async fn concrete_transport_classifies_an_invalid_price_response() {
    let source = OzonReportSource::new(FixtureTransport(Mutex::new(VecDeque::from([Ok(
        json!({"items": "invalid", "cursor": ""}),
    )]))));

    assert_eq!(
        source.collect_price_pages().await,
        Err(OzonReportSourceError::InvalidPricesResponse)
    );
}

#[tokio::test]
async fn dynamic_transport_classifies_invalid_price_and_sales_responses() {
    let invalid_price = FixtureTransport(Mutex::new(VecDeque::from([Ok(json!({
        "items": "invalid",
        "cursor": ""
    }))])));
    let transport: &dyn OzonReportTransport = &invalid_price;
    let source = OzonReportSource::new(transport);
    assert_eq!(
        source.collect_price_pages().await,
        Err(OzonReportSourceError::InvalidPricesResponse)
    );

    let invalid_sales = FixtureTransport(Mutex::new(VecDeque::from([Ok(json!({
        "result": {"data": [{"dimensions": [], "metrics": []}]}
    }))])));
    let transport: &dyn OzonReportTransport = &invalid_sales;
    let source = OzonReportSource::new(transport);
    let day = NaiveDate::from_ymd_opt(2026, 8, 16).unwrap();
    assert_eq!(
        source.sales_page(day, day, 0).await.unwrap_err().code(),
        "invalid_sales_response"
    );
}

#[test]
fn stock_shape_fingerprint_never_includes_upstream_values_or_keys() {
    let shape = stock_response_shape(&json!({
        "products": [{
            "sku": "private-sku", "warehouse_id": 987_654_321,
            "present": -12345, "reserved": null,
            "private-field": "private-value"
        }],
        "has_next": false, "cursor": "private-cursor",
        "private-root": "private-root-value"
    }));
    assert_eq!(
        shape,
        "root=object,products=array,rows=1,first=object,has_next=bool,cursor=string,sku=string,warehouse_id=number,present=number,reserved=null,free_stock=missing"
    );
    assert!(!shape.contains("private"));
    assert!(!shape.contains("987654321"));
    assert!(!shape.contains("12345"));
    assert_eq!(
        stock_response_shape(&json!(null)),
        "root=null,products=missing,rows=0,first=missing,has_next=missing,cursor=missing,sku=missing,warehouse_id=missing,present=missing,reserved=missing,free_stock=missing"
    );
}

#[test]
fn sales_shape_fingerprint_never_includes_response_values() {
    let shape = sales_response_shape(&json!({
        "result": {"data": [{
            "dimensions": [{"id": "secret-sku"}, {"id": "2026-08-16"}],
            "metrics": [123.45, null, 7]
        }]}
    }));
    assert_eq!(
        shape,
        "root=object,result=true,data=array:1,dimensions=2:[object,object],metrics=3:[number,null,number]"
    );
    assert!(!shape.contains("secret"));
    assert!(!shape.contains("123.45"));
    assert_eq!(
        sales_response_shape(&json!(true)),
        "root=bool,result=false,data=not_array"
    );
    assert_eq!(
        sales_response_shape(&json!({"result":{"data":[{"dimensions":true}]}})),
        "root=object,result=true,data=array:1,dimensions=0:[not_array],metrics=0:[not_array]"
    );
    assert_eq!(
        sales_response_shape(&json!({"result":{"data":[]}})),
        "root=object,result=true,data=array:0"
    );
    assert_eq!(json_kind(&json!("value")), "string");
    assert_eq!(json_kind(&json!([])), "array");
}

#[tokio::test]
async fn warehouse_collection_follows_cursor_and_requires_a_valid_terminal_cursor() {
    let source = OzonReportSource::new(FixtureTransport(Mutex::new(VecDeque::from([
        Ok(json!({"products":[],"cursor":"next","has_next":true})),
        Ok(json!({"products":[],"cursor":"","has_next":false})),
        Ok(json!({"products":[],"cursor":"","has_next":false})),
    ]))));
    assert_eq!(source.collect_stock_pages().await.unwrap().len(), 0);

    let invalid = OzonReportSource::new(FixtureTransport(Mutex::new(VecDeque::from([Ok(
        json!({"products":[],"cursor":42,"has_next":true}),
    )]))));
    assert_eq!(
        invalid.collect_stock_pages().await,
        Err(OzonReportSourceError::InvalidStocksResponse)
    );

    let repeated = OzonReportSource::new(FixtureTransport(Mutex::new(VecDeque::from([
        Ok(json!({"products":[],"cursor":"same","has_next":true})),
        Ok(json!({"products":[],"cursor":"same","has_next":true})),
    ]))));
    assert_eq!(
        repeated.collect_stock_pages().await,
        Err(OzonReportSourceError::InvalidStocksResponse)
    );
}

#[tokio::test]
async fn price_collection_follows_valid_cursors_and_fails_closed_at_the_page_bound() {
    let source = OzonReportSource::new(FixtureTransport(Mutex::new(VecDeque::from([
        Ok(json!({"items": [], "cursor": "next"})),
        Ok(json!({"items": [], "cursor": ""})),
    ]))));
    assert!(source.collect_price_pages().await.unwrap().is_empty());

    assert_eq!(
        next_cursor(
            &json!({"cursor": "next"}),
            OzonReportSourceError::InvalidPricesResponse
        ),
        Ok(Some("next".to_owned()))
    );
    assert_eq!(
        next_cursor(
            &json!({"cursor": "unsafe\n"}),
            OzonReportSourceError::InvalidPricesResponse
        ),
        Err(OzonReportSourceError::InvalidResponse)
    );
    assert_eq!(
        next_cursor(&json!({}), OzonReportSourceError::InvalidPricesResponse),
        Err(OzonReportSourceError::InvalidPricesResponse)
    );

    let missing_cursor = OzonReportSource::new(FixtureTransport(Mutex::new(VecDeque::from([Ok(
        json!({"items": []}),
    )]))));
    assert_eq!(
        missing_cursor.collect_price_pages().await,
        Err(OzonReportSourceError::InvalidPricesResponse)
    );

    let repeated = OzonReportSource::new(FixtureTransport(Mutex::new(VecDeque::from([
        Ok(json!({"items": [], "cursor": "same"})),
        Ok(json!({"items": [], "cursor": "same"})),
    ]))));
    assert_eq!(
        repeated.collect_price_pages().await,
        Err(OzonReportSourceError::InvalidPricesResponse)
    );

    let bounded = OzonReportSource::new(FixtureTransport(Mutex::new(
        (0..MAX_PRODUCT_PAGES)
            .map(|page| Ok(json!({"items": [], "cursor": format!("next-{page}")})))
            .collect(),
    )));
    assert_eq!(
        bounded.collect_price_pages().await,
        Err(OzonReportSourceError::PaginationLimit)
    );
}

#[tokio::test]
async fn pagination_limits_fail_closed_for_sales_and_cursor_sources() {
    let full_sales_page = |page: usize| {
        json!({"result":{"data":(0..1_000).map(|index| json!({
            "dimensions":[{"id":(page * 1_000 + index + 1).to_string()},{"id":"2026-08-16"}],
            "metrics":["1", 1]
        })).collect::<Vec<_>>()}})
    };
    let sales = OzonReportSource::new(FixtureTransport(Mutex::new(
        (0..MAX_SALES_PAGES)
            .map(|page| Ok(full_sales_page(page)))
            .collect(),
    )));
    let day = NaiveDate::from_ymd_opt(2026, 8, 16).unwrap();
    assert_eq!(
        sales.collect_sales_pages(day, day).await,
        Err(OzonReportSourceError::PaginationLimit)
    );

    let cursor = OzonReportSource::new(FixtureTransport(Mutex::new(
        (0..MAX_PRODUCT_PAGES)
            .map(|page| {
                Ok(json!({
                    "products":[],
                    "cursor":format!("next-{page}"),
                    "has_next":true
                }))
            })
            .collect(),
    )));
    assert_eq!(
        cursor.collect_stock_pages().await,
        Err(OzonReportSourceError::PaginationLimit)
    );
}

#[tokio::test]
async fn sales_collection_stops_at_a_short_page() {
    let source = OzonReportSource::new(FixtureTransport(Mutex::new(VecDeque::from([Ok(
        json!({"result":{"data":[]}}),
    )]))));
    let day = NaiveDate::from_ymd_opt(2026, 8, 16).unwrap();
    assert!(
        source
            .collect_sales_pages(day, day)
            .await
            .unwrap()
            .is_empty()
    );
}

#[tokio::test]
async fn durable_retry_returns_vendor_pause_before_page_lease_timeout() {
    let (url, requests) = crate::test_support::mock_http(vec![(429, "{}".to_owned())]);
    let client = OzonClient::new_for_test(
        url,
        std::time::Duration::from_secs(2),
        BTreeMap::from([(
            StoreId::from("test"),
            StoreCredentials {
                client_id: "id".to_owned(),
                api_key: "key".to_owned(),
            },
        )]),
    )
    .unwrap();
    let transport =
        OzonClientReportTransport::new(client, StoreId::from("test")).with_durable_retry();
    let date = NaiveDate::from_ymd_opt(2026, 8, 17).unwrap();
    let error = tokio::time::timeout(
        std::time::Duration::from_secs(1),
        transport.post(sales_request(date, date, 0).unwrap()),
    )
    .await
    .unwrap()
    .unwrap_err();
    assert_eq!(error.code(), "rate_limited");
    assert!(error.failure().retry_after.unwrap() >= 65);
    assert_eq!(requests.try_iter().count(), 1);
}

#[tokio::test]
async fn client_transport_uses_the_hardened_client_and_exposes_only_safe_error_kind() {
    let client = OzonClient::new_for_test(
        "http://127.0.0.1:1",
        std::time::Duration::from_millis(1),
        BTreeMap::default(),
    )
    .unwrap();
    let transport = OzonClientReportTransport::new(client, StoreId::from("missing"));
    let error = transport
        .post(
            warehouse_stock_page_request("/v1/product/info/stocks-by-warehouse/fbo", None).unwrap(),
        )
        .await
        .expect_err("an unknown store must fail before network access");
    assert_eq!(error.code(), "missing_credentials");

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base_url = format!("http://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.unwrap();
        let mut request = vec![0_u8; 4_096];
        let _ = stream.read(&mut request).await.unwrap();
        let body = br#"{"result":"ok"}"#;
        let response = format!(
            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
            body.len()
        );
        stream.write_all(response.as_bytes()).await.unwrap();
        stream.write_all(body).await.unwrap();
    });
    let store = StoreId::from("configured");
    let client = OzonClient::new_for_test(
        base_url,
        std::time::Duration::from_secs(1),
        BTreeMap::from([(
            store.clone(),
            StoreCredentials {
                client_id: "test-client".to_owned(),
                api_key: "test-key".to_owned(),
            },
        )]),
    )
    .unwrap();
    let transport = OzonClientReportTransport::new(client, store);
    let value = transport
        .post(
            warehouse_stock_page_request("/v1/product/info/stocks-by-warehouse/fbo", None).unwrap(),
        )
        .await
        .expect("the hardened transport must pass through a bounded success response");
    assert_eq!(value["result"], "ok");
    server.await.unwrap();

    assert_eq!(
        OzonReportSourceError::Upstream(OzonErrorKind::Forbidden).code(),
        "forbidden"
    );
    for (error, code) in [
        (OzonReportSourceError::Transport, "transport_error"),
        (OzonReportSourceError::InvalidResponse, "invalid_response"),
        (
            OzonReportSourceError::InvalidSalesResponse {
                shape: Box::new("bounded".to_owned()),
            },
            "invalid_sales_response",
        ),
        (
            OzonReportSourceError::InvalidStocksResponse,
            "invalid_stocks_response",
        ),
        (
            OzonReportSourceError::InvalidPricesResponse,
            "invalid_prices_response",
        ),
        (
            OzonReportSourceError::InvalidSnapshotInput,
            "invalid_snapshot_input",
        ),
        (OzonReportSourceError::PaginationLimit, "pagination_limit"),
    ] {
        assert_eq!(error.code(), code);
        assert_eq!(
            error.diagnostic(),
            (code == "invalid_sales_response").then_some("bounded")
        );
    }
}
