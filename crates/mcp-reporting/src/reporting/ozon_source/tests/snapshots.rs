use super::*;

#[tokio::test]
async fn required_facts_are_returned_only_after_all_sources_succeed() {
    let source = OzonReportSource::new(FixtureTransport(Mutex::new(VecDeque::from([
        Ok(json!({"result":{"data":[]}})),
        Ok(json!({"accrual_types":[]})),
        Ok(json!({"accruals":[],"last_id":""})),
        Ok(json!({"items":[],"cursor":""})),
        Ok(json!({"items":[],"cursor":""})),
    ]))));
    let day = NaiveDate::from_ymd_opt(2026, 8, 16).unwrap();
    assert_eq!(
        source
            .collect_required_seller_facts(day, day)
            .await
            .unwrap(),
        OzonCollectedFacts {
            sales: vec![],
            finance: vec![],
            stocks: vec![],
            prices: vec![]
        }
    );
}

#[tokio::test]
async fn complete_collection_builds_five_validated_snapshots_without_database_io() {
    let transport = FixtureTransport(Mutex::new(VecDeque::from([
        Ok(json!({"result":{"data":[]}})),
        Ok(json!({"accrual_types":[]})),
        Ok(json!({"accruals":[],"last_id":""})),
        Ok(json!({"items":[],"cursor":""})),
        Ok(json!({"items":[],"cursor":""})),
    ])));
    let as_of = Utc.with_ymd_and_hms(2026, 8, 16, 19, 0, 0).unwrap();
    let period_start = Utc.with_ymd_and_hms(2026, 8, 15, 19, 0, 0).unwrap();
    let snapshots = collect_complete_snapshots(
        &transport,
        vec![CollectedAdvertisingFact {
            business_date: NaiveDate::from_ymd_opt(2026, 8, 16).unwrap(),
            campaign_id: 7,
            sku: 1,
            impressions: 10,
            clicks: 1,
            spend_minor: 100,
            attributed_orders: 0,
            attributed_revenue_minor: 0,
            basket_additions: 0,
            model_attributed_orders: 0,
            model_attributed_revenue_minor: 0,
            product_price_minor: 0,
            average_cpc_minor: None,
            cpm_minor: None,
            cpl_minor: None,
        }],
        "ozon".to_owned(),
        as_of,
        || {
            assert!(transport.0.lock().unwrap().is_empty());
            as_of
        },
        period_start,
        as_of,
        "test-1".to_owned(),
    )
    .await
    .unwrap();
    assert_eq!(snapshots.len(), 5);
}

#[tokio::test]
async fn complete_collection_accepts_the_production_clock_after_sources_finish() {
    let transport = FixtureTransport(Mutex::new(VecDeque::from([
        Ok(json!({"result":{"data":[]}})),
        Ok(json!({"accrual_types":[]})),
        Ok(json!({"accruals":[],"last_id":""})),
        Ok(json!({"items":[],"cursor":""})),
        Ok(json!({"items":[],"cursor":""})),
    ])));
    let cutoff_at = Utc::now();
    let offset = crate::reporting::yekaterinburg_offset();
    let local_midnight = cutoff_at
        .with_timezone(&offset)
        .date_naive()
        .and_hms_opt(0, 0, 0)
        .unwrap();
    let period_end = offset
        .from_local_datetime(&local_midnight)
        .single()
        .unwrap()
        .with_timezone(&Utc);
    let period_start = period_end - Duration::days(1);

    let snapshots = collect_complete_snapshots(
        &transport,
        Vec::new(),
        "ozon".to_owned(),
        cutoff_at,
        Utc::now,
        period_start,
        period_end,
        "test-1".to_owned(),
    )
    .await
    .unwrap();

    assert_eq!(snapshots.len(), 5);
    assert!(transport.0.lock().unwrap().is_empty());

    assert_eq!(
        collect_complete_snapshots(
            &transport,
            Vec::new(),
            "ozon".to_owned(),
            cutoff_at,
            Utc::now,
            period_end,
            period_end,
            "test-1".to_owned(),
        )
        .await,
        Err(OzonReportSourceError::InvalidSnapshotInput)
    );
    assert!(transport.0.lock().unwrap().is_empty());
}

#[tokio::test]
async fn complete_collection_propagates_a_required_seller_source_failure() {
    let transport = FixtureTransport(Mutex::new(VecDeque::from([Err(
        OzonReportSourceError::Transport,
    )])));
    let as_of = Utc.with_ymd_and_hms(2026, 8, 16, 19, 0, 0).unwrap();
    let period_start = Utc.with_ymd_and_hms(2026, 8, 15, 19, 0, 0).unwrap();

    assert_eq!(
        collect_complete_snapshots(
            &transport,
            Vec::new(),
            "ozon".to_owned(),
            as_of,
            Utc::now,
            period_start,
            as_of,
            "test-1".to_owned(),
        )
        .await,
        Err(OzonReportSourceError::Transport)
    );
}

#[tokio::test]
async fn complete_collection_refuses_an_invalid_performance_fact_atomically() {
    let transport = FixtureTransport(Mutex::new(VecDeque::from([
        Ok(json!({"result":{"data":[]}})),
        Ok(json!({"accrual_types":[]})),
        Ok(json!({"accruals":[],"last_id":""})),
        Ok(json!({"items":[],"cursor":""})),
        Ok(json!({"items":[],"cursor":""})),
    ])));
    let as_of = Utc.with_ymd_and_hms(2026, 8, 16, 19, 0, 0).unwrap();
    let period_start = Utc.with_ymd_and_hms(2026, 8, 15, 19, 0, 0).unwrap();
    assert_eq!(
        collect_complete_snapshots(
            &transport,
            vec![CollectedAdvertisingFact {
                business_date: NaiveDate::from_ymd_opt(2026, 8, 16).unwrap(),
                campaign_id: 0,
                sku: 1,
                impressions: 0,
                clicks: 0,
                spend_minor: 0,
                attributed_orders: 0,
                attributed_revenue_minor: 0,
                basket_additions: 0,
                model_attributed_orders: 0,
                model_attributed_revenue_minor: 0,
                product_price_minor: 0,
                average_cpc_minor: None,
                cpm_minor: None,
                cpl_minor: None,
            }],
            "ozon".to_owned(),
            as_of,
            || as_of,
            period_start,
            as_of,
            "test-1".to_owned(),
        )
        .await,
        Err(OzonReportSourceError::InvalidSnapshotInput)
    );
}

#[test]
fn complete_facts_become_atomic_seller_and_performance_snapshots() {
    let as_of = Utc.with_ymd_and_hms(2026, 8, 16, 19, 0, 0).unwrap();
    let start = Utc.with_ymd_and_hms(2026, 8, 15, 19, 0, 0).unwrap();
    let facts = OzonCollectedFacts {
        sales: vec![CollectedSalesFact {
            business_date: NaiveDate::from_ymd_opt(2026, 8, 16).unwrap(),
            sku: 1,
            ordered_units: 1,
            operational_gmv_minor: 100,
            cancelled_units: Some(0),
            returned_units: Some(0),
        }],
        finance: vec![],
        stocks: vec![CollectedStockFact {
            sku: 1,
            warehouse_id: "fbo".to_owned(),
            sellable_units: 1,
            present_units: None,
            reserved_units: None,
        }],
        prices: vec![CollectedPriceFact {
            sku: 1,
            price_minor: 100,
            old_price_minor: None,
        }],
    };
    let seller_only = facts
        .clone()
        .into_snapshots(
            "ozon".to_owned(),
            as_of,
            as_of,
            start,
            as_of,
            "test-1".to_owned(),
        )
        .unwrap();
    assert_eq!(seller_only.len(), 4);
    assert_eq!(
        facts.clone().into_complete_snapshots_extended(
            Vec::new(),
            vec![CollectedAdvertisingExpenseFact {
                business_date: NaiveDate::from_ymd_opt(2026, 8, 16).unwrap(),
                campaign_id: 0,
                money_spent_minor: 100,
                bonus_spent_minor: 0,
                prepayment_spent_minor: 100,
            }],
            "ozon".to_owned(),
            as_of,
            as_of,
            start,
            as_of,
            "test-1".to_owned(),
        ),
        Err(PostgresCollectorError::InvalidInput)
    );
    let complete = facts
        .into_complete_snapshots(
            vec![CollectedAdvertisingFact {
                business_date: NaiveDate::from_ymd_opt(2026, 8, 16).unwrap(),
                campaign_id: 7,
                sku: 1,
                impressions: 10,
                clicks: 1,
                spend_minor: 100,
                attributed_orders: 0,
                attributed_revenue_minor: 0,
                basket_additions: 0,
                model_attributed_orders: 0,
                model_attributed_revenue_minor: 0,
                product_price_minor: 0,
                average_cpc_minor: None,
                cpm_minor: None,
                cpl_minor: None,
            }],
            "ozon".to_owned(),
            as_of,
            as_of,
            start,
            as_of,
            "test-1".to_owned(),
        )
        .unwrap();
    assert_eq!(complete.len(), 5);
}

#[test]
fn utc_period_is_mapped_to_the_same_yekaterinburg_business_date() {
    let start = Utc.with_ymd_and_hms(2026, 8, 16, 19, 0, 0).unwrap();
    let end = Utc.with_ymd_and_hms(2026, 8, 17, 19, 0, 0).unwrap();
    assert_eq!(
        report_business_dates(start, end).unwrap(),
        (
            NaiveDate::from_ymd_opt(2026, 8, 17).unwrap(),
            NaiveDate::from_ymd_opt(2026, 8, 17).unwrap()
        )
    );
    assert_eq!(
        report_business_dates(end, start),
        Err(OzonReportSourceError::InvalidSnapshotInput)
    );
}

#[test]
fn invalid_fact_in_each_source_refuses_the_entire_snapshot_set() {
    let as_of = Utc.with_ymd_and_hms(2026, 8, 16, 19, 0, 0).unwrap();
    let start = Utc.with_ymd_and_hms(2026, 8, 15, 19, 0, 0).unwrap();
    let valid_sales = || CollectedSalesFact {
        business_date: NaiveDate::from_ymd_opt(2026, 8, 16).unwrap(),
        sku: 1,
        ordered_units: 1,
        operational_gmv_minor: 100,
        cancelled_units: Some(0),
        returned_units: Some(0),
    };
    let valid_stock = || CollectedStockFact {
        sku: 1,
        warehouse_id: "fbo".to_owned(),
        sellable_units: 1,
        present_units: None,
        reserved_units: None,
    };
    let invalid_sets = [
        OzonCollectedFacts {
            sales: vec![CollectedSalesFact {
                sku: 0,
                ..valid_sales()
            }],
            finance: vec![],
            stocks: vec![valid_stock()],
            prices: Vec::new(),
        },
        OzonCollectedFacts {
            sales: vec![valid_sales()],
            finance: vec![CollectedFinanceFact {
                business_date: NaiveDate::from_ymd_opt(2026, 8, 16).unwrap(),
                sku: Some(1),
                category: FinanceCategory::Other,
                amount_minor: 1,
                line_count: 0,
                unknown_type_count: 0,
            }],
            stocks: vec![valid_stock()],
            prices: Vec::new(),
        },
        OzonCollectedFacts {
            sales: vec![valid_sales()],
            finance: vec![],
            stocks: vec![CollectedStockFact {
                warehouse_id: String::new(),
                ..valid_stock()
            }],
            prices: Vec::new(),
        },
        OzonCollectedFacts {
            sales: vec![valid_sales()],
            finance: vec![],
            stocks: vec![valid_stock()],
            prices: vec![CollectedPriceFact {
                sku: 0,
                price_minor: 100,
                old_price_minor: None,
            }],
        },
    ];
    for facts in invalid_sets {
        assert!(
            facts
                .into_snapshots(
                    "ozon".to_owned(),
                    as_of,
                    as_of,
                    start,
                    as_of,
                    "test-1".to_owned(),
                )
                .is_err()
        );
    }
    assert_eq!(
        OzonReportSourceError::InvalidFinanceResponse.code(),
        "invalid_finance_response"
    );

    let valid_advertising = || CollectedAdvertisingFact {
        business_date: NaiveDate::from_ymd_opt(2026, 8, 16).unwrap(),
        campaign_id: 7,
        sku: 1,
        impressions: 10,
        clicks: 1,
        spend_minor: 100,
        attributed_orders: 0,
        attributed_revenue_minor: 0,
        basket_additions: 0,
        model_attributed_orders: 0,
        model_attributed_revenue_minor: 0,
        product_price_minor: 0,
        average_cpc_minor: None,
        cpm_minor: None,
        cpl_minor: None,
    };
    assert!(
        OzonCollectedFacts {
            sales: vec![valid_sales()],
            finance: vec![],
            stocks: vec![valid_stock()],
            prices: Vec::new(),
        }
        .into_complete_snapshots(
            vec![CollectedAdvertisingFact {
                campaign_id: 0,
                ..valid_advertising()
            }],
            "ozon".to_owned(),
            as_of,
            as_of,
            start,
            as_of,
            "test-1".to_owned(),
        )
        .is_err()
    );
    assert!(
        OzonCollectedFacts {
            sales: vec![CollectedSalesFact {
                sku: 0,
                ..valid_sales()
            }],
            finance: vec![],
            stocks: vec![valid_stock()],
            prices: Vec::new(),
        }
        .into_complete_snapshots(
            vec![valid_advertising()],
            "ozon".to_owned(),
            as_of,
            as_of,
            start,
            as_of,
            "test-1".to_owned(),
        )
        .is_err()
    );
}
