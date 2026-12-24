use serde_json::json;

use super::*;

/// Ozon envelopes feed the sales, stock and price columns of the daily
/// report, so a malformed page must be refused rather than normalized into
/// a zero that reads like a real measurement. Each case mutates one part of
/// a payload the baseline assertion proves valid.
#[test]
fn malformed_ozon_envelopes_are_rejected_field_by_field() {
    let sales_row = |row: Value| json!({"result": {"data": [row]}});
    assert!(
        parse_sales_page(&sales_row(json!({
            "dimensions": [{"id": "123"}, {"id": "2026-08-16"}],
            "metrics": ["12.34", 5]
        })))
        .is_ok(),
        "sales baseline must parse"
    );
    let sales_cases: Vec<(&str, Value, OzonReportParseError)> = vec![
        ("result is missing", json!({}), OzonReportParseError::Shape),
        (
            "data is missing",
            json!({"result": {}}),
            OzonReportParseError::Shape,
        ),
        (
            "row is not an object",
            sales_row(json!(7)),
            OzonReportParseError::Shape,
        ),
        (
            "dimensions is missing",
            sales_row(json!({"metrics": ["1", 1]})),
            OzonReportParseError::Shape,
        ),
        (
            "dimensions does not carry exactly SKU and date",
            sales_row(json!({"dimensions": [{"id": "1"}], "metrics": ["1", 1]})),
            OzonReportParseError::Shape,
        ),
        (
            "the SKU dimension is not an object",
            sales_row(json!({"dimensions": [7, {"id": "2026-08-16"}], "metrics": ["1", 1]})),
            OzonReportParseError::Shape,
        ),
        (
            "the SKU is not an unsigned integer",
            sales_row(json!({
                "dimensions": [{"id": "-1"}, {"id": "2026-08-16"}],
                "metrics": ["1", 1]
            })),
            OzonReportParseError::Value,
        ),
        (
            "the date dimension is not a calendar date",
            sales_row(json!({
                "dimensions": [{"id": "1"}, {"id": "2026-13-40"}],
                "metrics": ["1", 1]
            })),
            OzonReportParseError::Value,
        ),
        (
            "metrics does not carry exactly revenue and units",
            sales_row(json!({
                "dimensions": [{"id": "1"}, {"id": "2026-08-16"}],
                "metrics": ["1"]
            })),
            OzonReportParseError::Shape,
        ),
        (
            "the revenue metric is not a number",
            sales_row(json!({
                "dimensions": [{"id": "1"}, {"id": "2026-08-16"}],
                "metrics": ["abc", 1]
            })),
            OzonReportParseError::Value,
        ),
    ];
    for (description, payload, expected) in sales_cases {
        assert_eq!(
            parse_sales_page(&payload),
            Err(expected),
            "{description} must be rejected"
        );
    }

    let warehouse = |product: Value| json!({"products": [product]});
    assert!(
        parse_warehouse_stock_page(
            &warehouse(json!({"sku": 1, "present": 5, "reserved": 2, "warehouse_id": 9})),
            "fbo",
        )
        .is_ok(),
        "warehouse stock baseline must parse"
    );
    let warehouse_cases: Vec<(&str, Value, &'static str, OzonReportParseError)> = vec![
        (
            "the fulfillment scheme is not one of the two supported values",
            warehouse(json!({"sku": 1, "present": 5, "reserved": 2, "warehouse_id": 9})),
            "crossborder",
            OzonReportParseError::Value,
        ),
        (
            "products is missing",
            json!({}),
            "fbo",
            OzonReportParseError::Shape,
        ),
        (
            "present is missing",
            warehouse(json!({"sku": 1, "reserved": 2, "warehouse_id": 9})),
            "fbo",
            OzonReportParseError::Shape,
        ),
        (
            "reserved exceeds present, which would underflow",
            warehouse(json!({"sku": 1, "present": 2, "reserved": 5, "warehouse_id": 9})),
            "fbo",
            OzonReportParseError::Value,
        ),
        (
            "an FBS page has no free_stock",
            warehouse(json!({"sku": 1, "present": 5, "warehouse_id": 9})),
            "fbs",
            OzonReportParseError::Shape,
        ),
        (
            "warehouse_id is zero",
            warehouse(json!({"sku": 1, "present": 5, "reserved": 2, "warehouse_id": 0})),
            "fbo",
            OzonReportParseError::Value,
        ),
    ];
    for (description, payload, scheme, expected) in warehouse_cases {
        assert_eq!(
            parse_warehouse_stock_page(&payload, scheme),
            Err(expected),
            "{description} must be rejected"
        );
    }

    let priced = |item: Value| json!({"items": [item]});
    assert!(
        parse_price_page(&priced(json!({
            "product_id": 1,
            "price": {"currency_code": "RUB", "price": "10.00", "old_price": "0"}
        })))
        .is_ok(),
        "price baseline must parse"
    );
    let price_cases: Vec<(&str, Value, OzonReportParseError)> = vec![
        ("items is missing", json!({}), OzonReportParseError::Shape),
        (
            "item is not an object",
            priced(json!(7)),
            OzonReportParseError::Shape,
        ),
        (
            "price is missing",
            priced(json!({"product_id": 1})),
            OzonReportParseError::Shape,
        ),
        (
            "the currency is not RUB",
            priced(json!({
                "product_id": 1,
                "price": {"currency_code": "USD", "price": "10.00", "old_price": "0"}
            })),
            OzonReportParseError::Currency,
        ),
        (
            "old_price is not a number",
            priced(json!({
                "product_id": 1,
                "price": {"currency_code": "RUB", "price": "10.00", "old_price": "abc"}
            })),
            OzonReportParseError::Value,
        ),
    ];
    for (description, payload, expected) in price_cases {
        assert_eq!(
            parse_price_page(&payload),
            Err(expected),
            "{description} must be rejected"
        );
    }

    // The cursor drives pagination: a bad cursor must stop the walk rather
    // than silently truncate a page set into a short, plausible report.
    assert_eq!(
        next_warehouse_stock_cursor(&json!({"has_next": false, "cursor": ""})).unwrap(),
        None
    );
    assert_eq!(
        next_warehouse_stock_cursor(&json!({"has_next": true, "cursor": "next"})).unwrap(),
        Some("next".to_owned())
    );
    assert_eq!(
        next_warehouse_stock_cursor(&json!([])),
        Err(OzonReportParseError::Shape),
        "a non-object response must be rejected"
    );
    assert_eq!(
        next_warehouse_stock_cursor(&json!({"cursor": "next"})),
        Err(OzonReportParseError::Shape),
        "a missing has_next flag must be rejected"
    );
    assert_eq!(
        next_warehouse_stock_cursor(&json!({"has_next": "yes", "cursor": "next"})),
        Err(OzonReportParseError::Shape),
        "a non-boolean has_next must be rejected"
    );
    assert_eq!(
        next_warehouse_stock_cursor(&json!({"has_next": true, "cursor": 7})),
        Err(OzonReportParseError::Shape),
        "a non-string cursor must be rejected"
    );
    assert_eq!(
        next_warehouse_stock_cursor(&json!({"has_next": true, "cursor": ""})),
        Err(OzonReportParseError::Value),
        "an empty cursor cannot advance pagination"
    );
    assert_eq!(
        next_warehouse_stock_cursor(&json!({"has_next": false, "cursor": "a\u{7f}b"})),
        Err(OzonReportParseError::Value),
        "a control character in a terminal cursor must be rejected"
    );
}

#[test]
fn verified_ozon_envelopes_normalize_without_guessing() {
    let sales = parse_sales_page(&json!({
        "result": {"data": [{
            "dimensions": [{"id": "123"}, {"id": "2026-08-16"}],
            "metrics": ["12.34", 5]
        }]}
    }))
    .unwrap();
    assert_eq!(sales[0].operational_gmv_minor, 1_234);
    assert_eq!(sales[0].ordered_units, 5);
    assert_eq!(sales[0].returned_units, None);
    assert_eq!(sales[0].cancelled_units, None);

    let stocks = parse_stock_page(&json!({"items": [{
        "product_id": 123,
        "stocks": [
            {"type": "FBO", "sku": 456, "present": 5, "reserved": 0},
            {"type": "FBS", "sku": 456, "present": 7, "reserved": 2}
        ]
    }]}))
    .unwrap();
    assert_eq!(stocks.len(), 2);
    assert_eq!(stocks[0].warehouse_id, "sku-fulfillment-v2:fbo");
    assert_eq!(stocks[0].sku, 456);
    assert_eq!(stocks[0].sellable_units, 5);

    let prices = parse_price_page(&json!({"items": [{
        "product_id": 123,
        "price": {"currency_code": "RUB", "price": "99.95", "old_price": 0}
    }]}))
    .unwrap();
    assert_eq!(prices[0].price_minor, 9_995);
    assert_eq!(prices[0].old_price_minor, None);

    let performance = parse_performance_daily_campaigns(&json!({"rows": [{
        "id": "35751912",
        "title": "Реклама с Тёмой",
        "date": "2026-08-16",
        "views": "3764",
        "clicks": "126",
        "moneySpent": "701,78",
        "orders": "0",
        "ordersMoney": "0,00"
    }]}))
    .unwrap();
    assert_eq!(performance[0].campaign_id, 35_751_912);
    assert_eq!(performance[0].spend_minor, 70_178);
    assert_eq!(performance[0].attributed_revenue_minor, 0);
    let persisted = parse_performance_daily_advertising(&json!({"rows": [{
        "id": "35751912",
        "title": "Реклама с Тёмой",
        "date": "2026-08-16",
        "views": "3764",
        "clicks": "126",
        "moneySpent": "701,78",
        "orders": "0",
        "ordersMoney": "0,00"
    }]}))
    .unwrap();
    assert_eq!(persisted[0].campaign_id, 35_751_912);
    assert_eq!(persisted[0].sku, 0);
    assert_eq!(persisted[0].spend_minor, 70_178);

    let sku_performance = parse_performance_sku_advertising(&json!({"rows": [{
        "campaignId": "35751912", "sku": "123", "date": "2026-08-16",
        "views": "3764", "clicks": "126", "expense": "701,78",
        "orders": "4", "sales": "4321.09", "toCart": "21",
        "modelOrders": "6", "modelSales": "5000,00",
        "price": "1234,56", "avgCpc": "5,57"
    }]}))
    .unwrap();
    assert_eq!(sku_performance[0].sku, 123);
    assert_eq!(sku_performance[0].spend_minor, 70_178);
    assert_eq!(sku_performance[0].attributed_revenue_minor, 432_109);
    assert_eq!(sku_performance[0].basket_additions, 21);
    assert_eq!(sku_performance[0].model_attributed_orders, 6);
    assert_eq!(sku_performance[0].model_attributed_revenue_minor, 500_000);
    assert_eq!(sku_performance[0].product_price_minor, 123_456);
    assert_eq!(sku_performance[0].average_cpc_minor, Some(557));
    assert_eq!(sku_performance[0].cpm_minor, Some(18_645));
    assert_eq!(sku_performance[0].cpl_minor, Some(3_342));

    let expenses = parse_performance_expenses(&json!({"rows": [{
        "id": "35751912", "date": "2026-08-16",
        "moneySpent": "701,78", "bonusSpent": "20,10",
        "prepaymentSpent": "650,00", "title": "Реклама с Тёмой"
    }]}))
    .unwrap();
    assert_eq!(expenses[0].money_spent_minor, 70_178);
    assert_eq!(expenses[0].bonus_spent_minor, 2_010);
    assert_eq!(expenses[0].prepayment_spent_minor, 65_000);

    let fbo = parse_warehouse_stock_page(
        &json!({"products": [{
            "sku": 123, "warehouse_id": 77, "present": 11, "reserved": 3
        }]}),
        "fbo",
    )
    .unwrap();
    assert_eq!(fbo[0].warehouse_id, "fbo:77");
    assert_eq!(fbo[0].sellable_units, 8);
    let fbs = parse_warehouse_stock_page(
        &json!({"products": [{
            "sku": "123", "warehouse_id": "88", "present": 11,
            "reserved": 3, "free_stock": 6
        }]}),
        "fbs",
    )
    .unwrap();
    assert_eq!(fbs[0].warehouse_id, "fbs:88");
    assert_eq!(fbs[0].sellable_units, 6);
}

#[test]
fn analytics_count_metrics_accept_only_integral_doubles() {
    let accepted = parse_sales_page(&json!({
        "result": {"data": [{
            "dimensions": [{"id": "123"}, {"id": "2026-08-16"}],
            "metrics": ["1.00", 2.0]
        }]}
    }))
    .unwrap();
    assert_eq!(accepted[0].ordered_units, 2);
    assert_eq!(accepted[0].returned_units, None);

    let fractional = parse_sales_page(&json!({
        "result": {"data": [{
            "dimensions": [{"id": "123"}, {"id": "2026-08-16"}],
            "metrics": ["1.00", 1.5]
        }]}
    }));
    assert_eq!(fractional, Err(OzonReportParseError::Value));

    let invalid_kind = parse_sales_page(&json!({
        "result": {"data": [{
            "dimensions": [{"id": "123"}, {"id": "2026-08-16"}],
            "metrics": ["1.00", true]
        }]}
    }));
    assert_eq!(invalid_kind, Err(OzonReportParseError::Value));
    assert_eq!(
        parse_count(&json!(18_446_744_073_709_551_616.0)),
        Err(OzonReportParseError::Value)
    );

    let string_count = parse_sales_page(&json!({
        "result": {"data": [{
            "dimensions": [{"id": "123"}, {"id": "2026-08-16"}],
            "metrics": ["1.00", "2"]
        }]}
    }))
    .unwrap();
    assert_eq!(string_count[0].ordered_units, 2);
}

#[test]
fn report_requests_are_exact_and_fail_closed() {
    let from = NaiveDate::from_ymd_opt(2026, 8, 15).unwrap();
    let to = NaiveDate::from_ymd_opt(2026, 8, 16).unwrap();
    assert_eq!(
        sales_request(from, to, 7).unwrap(),
        OzonReportRequest {
            path: "/v1/analytics/data",
            payload: json!({
                "date_from": "2026-08-15", "date_to": "2026-08-16",
                "metrics": ["revenue", "ordered_units"],
                "dimension": ["sku", "day"], "filters": [],
                "sort": [{"key": "sku", "order": "ASC"}, {"key": "day", "order": "ASC"}],
                "limit": 1_000, "offset": 7,
            }),
        }
    );
    assert_eq!(sales_request(to, from, 0), Err(OzonReportParseError::Value));

    assert_eq!(
        product_page_request("/v4/product/info/stocks", Some("opaque-cursor"))
            .unwrap()
            .payload,
        json!({
            "cursor": "opaque-cursor",
            "filter": {"offer_id": [], "product_id": [], "visibility": "ALL"},
            "limit": 100,
        })
    );
    let oversized = "x".repeat(MAX_CURSOR_BYTES + 1);
    for cursor in [Some(""), Some("unsafe\n"), Some(oversized.as_str())] {
        assert!(product_page_request("/v5/product/info/prices", cursor).is_err());
    }
    assert!(product_page_request("/v1/product/update", None).is_err());

    assert_eq!(
        warehouse_stock_page_request(
            "/v1/product/info/stocks-by-warehouse/fbo",
            Some("opaque-cursor")
        )
        .unwrap()
        .payload,
        json!({
            "cursor": "opaque-cursor", "limit": 100,
            "offer_ids": [], "skus": [],
        })
    );
    assert_eq!(
        warehouse_stock_page_request("/v2/product/info/stocks-by-warehouse/fbs", None)
            .unwrap()
            .payload,
        json!({"cursor": "", "limit": 100, "offer_id": [], "sku": []})
    );
    assert!(warehouse_stock_page_request("/v1/product/update", None).is_err());
    assert_eq!(
        next_warehouse_stock_cursor(&json!({"has_next": true, "cursor": "next"})),
        Ok(Some("next".to_owned()))
    );
    assert_eq!(
        next_warehouse_stock_cursor(&json!({"has_next": false, "cursor": ""})),
        Ok(None)
    );
    assert_eq!(
        next_warehouse_stock_cursor(&json!({"has_next": true, "cursor": ""})),
        Err(OzonReportParseError::Value)
    );
    assert_eq!(
        next_warehouse_stock_cursor(&json!({"has_next": false, "cursor": "unsafe\n"})),
        Err(OzonReportParseError::Value)
    );
}

#[test]
fn unexpected_shapes_types_currencies_and_precisions_fail_closed() {
    for value in [
        json!({}),
        json!({"result": {"data": [{"dimensions": [], "metrics": []}]}}),
        json!({"result": {"data": [{
            "dimensions": [{"id": "1"}, {"id": "2026-08-16"}],
            "metrics": []
        }]}}),
    ] {
        assert!(parse_sales_page(&value).is_err());
    }
    assert_eq!(
        parse_sales_page(&json!({"result": {"data": []}})),
        Ok(Vec::new())
    );
    assert_eq!(
        parse_price_page(&json!({"items": [{
            "product_id": 1,
            "price": {"currency_code": "USD", "price": "1", "old_price": "0"}
        }]})),
        Err(OzonReportParseError::Currency)
    );
    assert!(
        parse_price_page(&json!({"items": [{
            "product_id": 1,
            "price": {"currency_code": "RUB", "price": "1.001", "old_price": "0"}
        }]}))
        .is_err()
    );
    assert!(
        parse_stock_page(&json!({"items": [{
            "product_id": 1,
            "stocks": [{"type": "mixed", "present": 1}]
        }]}))
        .is_err()
    );
    assert!(
        parse_warehouse_stock_page(
            &json!({"products": [{
                "sku": 1, "warehouse_id": 1, "present": 1, "reserved": 2
            }]}),
            "fbo"
        )
        .is_err()
    );
    assert_eq!(
        parse_warehouse_stock_page(&json!({"products": []}), "rfbs"),
        Err(OzonReportParseError::Value)
    );
    assert_eq!(
        parse_warehouse_stock_page(
            &json!({"products": vec![json!({}); PRODUCT_PAGE_ROWS + 1]}),
            "fbo"
        ),
        Err(OzonReportParseError::TooManyRows)
    );
    assert_eq!(
        parse_warehouse_stock_page(
            &json!({"products": [{
                "sku": 1, "warehouse_id": 0, "present": 1, "reserved": 0
            }]}),
            "fbo"
        ),
        Err(OzonReportParseError::Value)
    );
}

#[test]
fn minor_parser_rejects_negative_nonfinite_and_overflowing_values() {
    for value in [
        json!(-1),
        json!("1e3"),
        json!(""),
        json!("18446744073709551616"),
    ] {
        assert_eq!(parse_minor(&value), Err(OzonReportParseError::Value));
    }
    assert_eq!(parse_minor(&json!("0.1")), Ok(10));
    assert_eq!(parse_minor(&json!("42")), Ok(4_200));
}

#[test]
fn performance_campaign_daily_contract_is_bounded_and_fail_closed() {
    assert_eq!(
        parse_performance_daily_campaigns(&json!({"rows": []})),
        Ok(Vec::new())
    );
    for response in [
        json!({}),
        json!({"rows": [{}]}),
        json!({"rows": [{
            "id":"1", "title":"x", "date":"2026-08-16", "views":"1",
            "clicks":"2", "moneySpent":"0", "orders":"0", "ordersMoney":"0"
        }]}),
        json!({"rows": [{
            "id":"1", "title":"x", "date":"2026-08-16", "views":"1",
            "clicks":"1", "moneySpent":"1,000.00", "orders":"0", "ordersMoney":"0"
        }]}),
        json!({"rows": [{
            "id":"1", "title":"", "date":"2026-08-16", "views":"1",
            "clicks":"1", "moneySpent":"0", "orders":"0", "ordersMoney":"0"
        }]}),
    ] {
        assert!(parse_performance_daily_campaigns(&response).is_err());
    }
    let numeric_money = parse_performance_daily_campaigns(&json!({"rows": [{
        "id":"1", "title":"x", "date":"2026-08-16", "views":"1",
        "clicks":"1", "moneySpent":1, "orders":"0", "ordersMoney":0
    }]}))
    .unwrap();
    assert_eq!(numeric_money[0].spend_minor, 100);
    assert_eq!(
        parse_performance_daily_campaigns(&json!({"rows": vec![json!({}); MAX_PAGE_ROWS + 1]})),
        Err(OzonReportParseError::TooManyRows)
    );
    for response in [
        json!({}),
        json!({"rows": [{}]}),
        json!({"rows": [{
            "campaignId":"1", "sku":"2", "date":"2026-08-16",
            "views":"1", "clicks":"2", "expense":"0", "orders":"0", "sales":"0"
        }]}),
        json!({"rows": [{
            "campaignId":"1", "sku":"0", "date":"2026-08-16",
            "views":"1", "clicks":"1", "expense":"0", "orders":"0", "sales":"0"
        }]}),
    ] {
        assert!(parse_performance_sku_advertising(&response).is_err());
    }

    let valid_sku_row = json!({
        "campaignId":"1", "sku":"2", "date":"2026-08-16",
        "views":"1", "clicks":"1", "expense":"0", "orders":"0", "sales":"0",
        "toCart":"0", "modelOrders":"0", "modelSales":"0",
        "price":"0", "avgCpc":"0"
    });
    let large_valid_response = json!({"rows": vec![valid_sku_row; MAX_PAGE_ROWS + 1]});
    assert_eq!(
        parse_performance_sku_advertising(&large_valid_response)
            .unwrap()
            .len(),
        MAX_PAGE_ROWS + 1
    );
    assert_eq!(
        parse_performance_sku_advertising(
            &json!({"rows": vec![json!({}); MAX_PERFORMANCE_SKU_ROWS + 1]})
        ),
        Err(OzonReportParseError::TooManyRows)
    );

    let sku_row = |campaign_id: Value, sku: Value, views: Value, clicks: Value| {
        json!({
            "campaignId":campaign_id, "sku":sku, "date":"2026-08-16",
            "views":views, "clicks":clicks, "expense":"0", "orders":"0",
            "sales":"0", "toCart":"0", "modelOrders":"0", "modelSales":"0",
            "price":"0", "avgCpc":"0"
        })
    };
    for row in [
        sku_row(json!(0), json!(2), json!(1), json!(1)),
        sku_row(json!(1), json!(0), json!(1), json!(1)),
        sku_row(json!(1), json!(2), json!(1), json!(2)),
    ] {
        assert_eq!(
            parse_performance_sku_advertising(&json!({"rows":[row]})),
            Err(OzonReportParseError::Value)
        );
    }
    let zero_events = parse_performance_sku_advertising(&json!({
        "rows":[sku_row(json!(1), json!(2), json!(0), json!(0))]
    }))
    .unwrap();
    assert_eq!(zero_events[0].cpm_minor, None);
    assert_eq!(zero_events[0].cpl_minor, None);

    let mut unavailable_price = sku_row(json!(1), json!(2), json!(1), json!(1));
    unavailable_price["price"] = json!("");
    let unavailable_price =
        parse_performance_sku_advertising(&json!({"rows":[unavailable_price]})).unwrap();
    assert_eq!(unavailable_price[0].product_price_minor, 0);

    let mut unavailable_spend = sku_row(json!(1), json!(2), json!(1), json!(1));
    unavailable_spend["expense"] = json!("");
    assert_eq!(
        parse_performance_sku_advertising(&json!({"rows":[unavailable_spend]})),
        Err(OzonReportParseError::Value)
    );

    let mut invalid_model_sales = sku_row(json!(1), json!(2), json!(1), json!(1));
    invalid_model_sales["modelSales"] = json!("invalid");
    assert!(parse_performance_sku_advertising(&json!({"rows":[invalid_model_sales]})).is_err());

    assert_eq!(
        parse_performance_expenses(
            &json!({"rows": vec![Value::Null; MAX_PERFORMANCE_SKU_ROWS + 1]})
        ),
        Err(OzonReportParseError::TooManyRows)
    );
    for row in [
        json!({"id":0, "date":"2026-08-16", "moneySpent":"0", "bonusSpent":"0", "prepaymentSpent":"0"}),
        json!({"id":1, "date":"2026-08-16", "moneySpent":"0", "bonusSpent":"0", "prepaymentSpent":"invalid"}),
    ] {
        assert!(parse_performance_expenses(&json!({"rows":[row]})).is_err());
    }
}

#[test]
fn page_limits_and_all_validation_boundaries_fail_closed() {
    let too_many_sales = vec![json!({}); MAX_PAGE_ROWS + 1];
    assert_eq!(
        parse_sales_page(&json!({"result": {"data": too_many_sales}})),
        Err(OzonReportParseError::TooManyRows)
    );

    let too_many_stocks = vec![json!({}); PRODUCT_PAGE_ROWS + 1];
    assert_eq!(
        parse_stock_page(&json!({"items": too_many_stocks})),
        Err(OzonReportParseError::TooManyRows)
    );

    let too_many_prices = vec![json!({}); PRODUCT_PAGE_ROWS + 1];
    assert_eq!(
        parse_price_page(&json!({"items": too_many_prices})),
        Err(OzonReportParseError::TooManyRows)
    );

    assert_eq!(
        parse_sales_page(&json!({
            "result": {"data": [{
                "dimensions": [{"id": "1"}, {"id": "not-a-date"}],
                "metrics": ["0", 0]
            }]}
        })),
        Err(OzonReportParseError::Value)
    );
    assert_eq!(
        parse_stock_page(&json!({"items": [{
            "product_id": 1,
            "stocks": [{"type": "", "present": 1}]
        }]})),
        Err(OzonReportParseError::Value)
    );
    assert_eq!(parse_u64(&json!(true)), Err(OzonReportParseError::Value));
    assert_eq!(parse_minor(&json!(true)), Err(OzonReportParseError::Value));
    assert_eq!(
        parse_minor(&json!("184467440737095516.16")),
        Err(OzonReportParseError::Value)
    );
}
