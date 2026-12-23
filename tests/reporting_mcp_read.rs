use std::{collections::BTreeSet, str::FromStr};

use chrono::{DateTime, Duration, NaiveDate, TimeZone, Utc};
use mcp_ozon::reporting::{
    ReportKind,
    collector_plan::CollectionTarget,
    due_deliveries,
    mcp_read::{
        DataState, ManagerActionKind, ReadyReportKind, ReadyReportState, ReportingReadError,
        ReportingReader, SalesAnalyticsDirection, SalesAnalyticsGroup, SalesAnalyticsQuery,
        SalesAnalyticsSort, SalesDateCoverageState, SourceSnapshotQuery,
    },
    outbox::{ArtifactIdentity, DeliveryErrorClass},
    postgres_collector::{
        CollectedAdvertisingExpenseFact, CollectedAdvertisingFact, CollectedFacts,
        CollectedFinanceFact, CollectedPriceFact, CollectedSalesFact, CollectedSnapshot,
        CollectedStockFact, FinanceCategory, PostgresSnapshotWriter,
    },
    postgres_outbox::{CreateOutcome, PostgresOutboxRepository},
    snapshot::{AccountScope, Marketplace, SnapshotSource, SnapshotStatus},
};
use sha2::{Digest, Sha256};
use tokio_postgres::{Config, NoTls};

static DB_TEST_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

#[tokio::test]
async fn weekly_ranking_reads_fourteen_published_accounts_and_withholds_seven_of_fourteen() {
    let (Ok(reader_url), Ok(collector_url)) = (
        std::env::var("POSITION_REPOSITORY_TEST_READER_URL"),
        std::env::var("REPORT_SNAPSHOT_TEST_COLLECTOR_URL"),
    ) else {
        return;
    };
    let _guard = DB_TEST_LOCK.lock().await;
    let reader = ReportingReader::connect_optional(Some(&reader_url))
        .await
        .unwrap();
    let writer = PostgresSnapshotWriter::connect(&Config::from_str(&collector_url).unwrap())
        .await
        .unwrap();
    let from = NaiveDate::from_ymd_opt(2097, 8, 19).unwrap();
    let to = from + Duration::days(6);
    let accounts = (0..14)
        .map(|i| {
            AccountScope::new(
                format!("suite_rank_{}_{i}", std::process::id()),
                if i < 7 {
                    Marketplace::Ozon
                } else {
                    Marketplace::Wildberries
                },
            )
            .unwrap()
        })
        .collect::<Vec<_>>();

    for (index, account) in accounts.iter().enumerate() {
        for day in 0..7 {
            publish_ranking_day(
                &writer,
                account,
                from + Duration::days(day),
                u64::try_from(index).unwrap(),
                0,
            )
            .await;
        }
        if index == 6 {
            let partial = reader
                .weekly_marketplace_ranking(&accounts, from, to)
                .await
                .unwrap();
            assert_eq!(partial.state, DataState::Partial);
            assert_eq!(
                (partial.complete_accounts, partial.expected_accounts),
                (7, 14)
            );
            assert_eq!(partial.missing.len(), 7);
            assert!(partial.ranking.is_empty());
            assert!(partial.leader.is_none() && partial.outsider.is_none());
        }
    }
    let complete = reader
        .weekly_marketplace_ranking(&accounts, from, to)
        .await
        .unwrap();
    assert_eq!(complete.state, DataState::Complete);
    assert_eq!(
        (complete.complete_accounts, complete.expected_accounts),
        (14, 14)
    );
    assert!(complete.missing.is_empty());
    assert_eq!(complete.ranking.len(), 14);
    let leader = complete.leader.unwrap();
    assert_eq!(leader.account_id, accounts[13].account_id());
    assert_eq!(leader.operational_gmv_minor, 9_100);
    let outsider = complete.outsider.unwrap();
    assert_eq!(outsider.account_id, accounts[0].account_id());
    assert_eq!(outsider.operational_gmv_minor, 0);
}

async fn publish_ranking_day(
    writer: &PostgresSnapshotWriter,
    account: &AccountScope,
    day: NaiveDate,
    amount: u64,
    revision: i64,
) {
    let start = day.and_hms_opt(0, 0, 0).unwrap().and_utc() - Duration::hours(5);
    let end = start + Duration::days(1);
    let cutoff = end + Duration::hours(8) + Duration::minutes(revision);
    let source_as_of = cutoff - Duration::minutes(1);
    let mut sources = vec![
        SnapshotSource::Sales,
        SnapshotSource::Advertising,
        SnapshotSource::Stocks,
        SnapshotSource::Prices,
    ];
    if account.marketplace() == Marketplace::Ozon {
        sources.push(SnapshotSource::Finance);
    }
    let target = CollectionTarget {
        account_id: account.account_id().to_owned(),
        marketplace: account.marketplace(),
        sources,
    };
    let claim = writer
        .claim_target(&target, cutoff, "suite-ranking-test")
        .await
        .unwrap()
        .unwrap();
    let mut facts = vec![
        CollectedFacts::Sales(vec![CollectedSalesFact {
            business_date: day,
            sku: 1,
            ordered_units: amount,
            operational_gmv_minor: amount * 100,
            cancelled_units: Some(0),
            returned_units: Some(0),
        }]),
        CollectedFacts::Advertising(Vec::new()),
        CollectedFacts::Stocks(Vec::new()),
        CollectedFacts::Prices(Vec::new()),
    ];
    if account.marketplace() == Marketplace::Ozon {
        facts.push(CollectedFacts::Finance(Vec::new()));
    }
    let snapshots = facts
        .into_iter()
        .map(|facts| {
            let (period_start, period_end) = if matches!(
                &facts,
                CollectedFacts::Stocks(_)
                    | CollectedFacts::SellerStocks(_)
                    | CollectedFacts::Prices(_)
            ) {
                (source_as_of, source_as_of)
            } else {
                (start, end)
            };
            CollectedSnapshot::new(
                account.account_id().to_owned(),
                account.marketplace(),
                cutoff,
                source_as_of,
                period_start,
                period_end,
                SnapshotStatus::Succeeded,
                true,
                "suite-ranking-test".to_owned(),
                facts,
            )
            .unwrap()
        })
        .collect::<Vec<_>>();
    writer
        .persist_claimed_batch(&claim, &snapshots)
        .await
        .unwrap();
}

fn timestamp(value: &str) -> DateTime<Utc> {
    DateTime::parse_from_rfc3339(value)
        .unwrap()
        .with_timezone(&Utc)
}

fn target(account_id: &str) -> CollectionTarget {
    CollectionTarget {
        account_id: account_id.to_owned(),
        marketplace: Marketplace::Ozon,
        sources: vec![
            SnapshotSource::Sales,
            SnapshotSource::Advertising,
            SnapshotSource::Finance,
            SnapshotSource::Stocks,
            SnapshotSource::Prices,
        ],
    }
}

fn snapshot(
    account_id: &str,
    cutoff: DateTime<Utc>,
    source_as_of: DateTime<Utc>,
    facts: CollectedFacts,
) -> CollectedSnapshot {
    snapshot_with_status(
        account_id,
        cutoff,
        source_as_of,
        SnapshotStatus::Succeeded,
        facts,
    )
}

fn snapshot_with_status(
    account_id: &str,
    cutoff: DateTime<Utc>,
    source_as_of: DateTime<Utc>,
    status: SnapshotStatus,
    facts: CollectedFacts,
) -> CollectedSnapshot {
    let (period_start, period_end) = match &facts {
        CollectedFacts::Sales(_)
        | CollectedFacts::Advertising(_)
        | CollectedFacts::Finance(_)
        | CollectedFacts::PostingMovement(_) => (
            timestamp("2098-09-14T19:00:00Z"),
            timestamp("2098-09-15T19:00:00Z"),
        ),
        CollectedFacts::Stocks(_)
        | CollectedFacts::SellerStocks(_)
        | CollectedFacts::Prices(_)
        | CollectedFacts::ClusterStocks(_) => (source_as_of, source_as_of),
    };
    CollectedSnapshot::new(
        account_id.to_owned(),
        Marketplace::Ozon,
        cutoff,
        source_as_of,
        period_start,
        period_end,
        status,
        status == SnapshotStatus::Succeeded,
        "mcp-read-integration".to_owned(),
        facts,
    )
    .unwrap()
}

fn artifact(recipient_id: &str) -> ArtifactIdentity {
    ArtifactIdentity {
        object_key: format!("daily-reports/2099/09/16/{recipient_id}/v1/morning.xlsx"),
        sha256: hex_sha256(b"mcp-read-integration-xlsx"),
        html_sha256: hex_sha256(b"<html>mcp read integration</html>"),
    }
}

fn hex_sha256(bytes: &[u8]) -> String {
    Sha256::digest(bytes)
        .iter()
        .fold(String::with_capacity(64), |mut output, byte| {
            use std::fmt::Write as _;
            write!(output, "{byte:02x}").expect("writing to String cannot fail");
            output
        })
}

#[tokio::test]
async fn restricted_reader_rebuilds_complete_history_actions_and_safe_report_metadata() {
    let (Ok(admin_url), Ok(reader_url), Ok(collector_url), Ok(worker_url)) = (
        std::env::var("POSITION_REPOSITORY_TEST_ADMIN_URL"),
        std::env::var("POSITION_REPOSITORY_TEST_READER_URL"),
        std::env::var("REPORT_SNAPSHOT_TEST_COLLECTOR_URL"),
        std::env::var("REPORT_OUTBOX_TEST_WORKER_URL"),
    ) else {
        return;
    };
    let _guard = DB_TEST_LOCK.lock().await;
    let account_id = format!("mcp_read_{}", std::process::id());
    let account = AccountScope::new(account_id.clone(), Marketplace::Ozon).unwrap();
    let cutoff = timestamp("2098-09-16T03:00:00Z");
    let source_as_of = cutoff - Duration::minutes(30);
    let business_date = NaiveDate::from_ymd_opt(2098, 9, 15).unwrap();
    let sku = 3_411_079_879;

    let writer = PostgresSnapshotWriter::connect(&Config::from_str(&collector_url).unwrap())
        .await
        .unwrap();
    writer.verify_runtime_contract().await.unwrap();
    let claim = writer
        .claim_target(&target(&account_id), cutoff, "mcp-read-owner")
        .await
        .unwrap()
        .unwrap();
    let sales = snapshot(
        &account_id,
        cutoff,
        source_as_of,
        CollectedFacts::Sales(vec![CollectedSalesFact {
            business_date,
            sku,
            ordered_units: 3,
            operational_gmv_minor: 202_500,
            cancelled_units: Some(0),
            returned_units: Some(0),
        }]),
    );
    let advertising = snapshot(
        &account_id,
        cutoff,
        source_as_of,
        CollectedFacts::Advertising(vec![CollectedAdvertisingFact {
            business_date,
            campaign_id: 35_751_912,
            sku,
            impressions: 1_000,
            clicks: 20,
            spend_minor: 12_000,
            attributed_orders: 0,
            attributed_revenue_minor: 0,
            basket_additions: 4,
            model_attributed_orders: 0,
            model_attributed_revenue_minor: 0,
            product_price_minor: 67_500,
            average_cpc_minor: Some(600),
            cpm_minor: Some(12_000),
            cpl_minor: None,
        }]),
    )
    .with_advertising_expenses(vec![CollectedAdvertisingExpenseFact {
        business_date,
        campaign_id: 35_751_912,
        money_spent_minor: 12_000,
        bonus_spent_minor: 0,
        prepayment_spent_minor: 12_000,
    }])
    .unwrap();
    let finance = snapshot(
        &account_id,
        cutoff,
        source_as_of,
        CollectedFacts::Finance(vec![CollectedFinanceFact {
            business_date,
            sku: Some(sku),
            category: FinanceCategory::Sale,
            amount_minor: 180_000,
            line_count: 1,
            unknown_type_count: 0,
        }]),
    );
    let stocks = snapshot(
        &account_id,
        cutoff,
        source_as_of,
        CollectedFacts::Stocks(vec![CollectedStockFact {
            sku,
            warehouse_id: "fbo-msk".to_owned(),
            sellable_units: 0,
            present_units: None,
            reserved_units: None,
        }]),
    );
    let prices = snapshot(
        &account_id,
        cutoff,
        source_as_of,
        CollectedFacts::Prices(vec![CollectedPriceFact {
            sku,
            price_minor: 67_500,
            old_price_minor: Some(70_200),
        }]),
    );
    let snapshot_ids = writer
        .persist_claimed_batch(&claim, &[sales, advertising, finance, stocks, prices])
        .await
        .unwrap();
    assert_eq!(snapshot_ids.len(), 5);

    let partial_account_id = format!("mcp_read_partial_{}", std::process::id());
    let partial_account = AccountScope::new(partial_account_id.clone(), Marketplace::Ozon).unwrap();
    let partial_cutoff = cutoff + Duration::hours(1);
    let partial_source_as_of = partial_cutoff - Duration::minutes(30);
    let partial_claim = writer
        .claim_target(
            &target(&partial_account_id),
            partial_cutoff,
            "mcp-read-partial-owner",
        )
        .await
        .unwrap()
        .unwrap();
    let partial_batch = [
        snapshot_with_status(
            &partial_account_id,
            partial_cutoff,
            partial_source_as_of,
            SnapshotStatus::Partial,
            CollectedFacts::Sales(Vec::new()),
        ),
        snapshot(
            &partial_account_id,
            partial_cutoff,
            partial_source_as_of,
            CollectedFacts::Advertising(Vec::new()),
        ),
        snapshot(
            &partial_account_id,
            partial_cutoff,
            partial_source_as_of,
            CollectedFacts::Finance(Vec::new()),
        ),
        snapshot(
            &partial_account_id,
            partial_cutoff,
            partial_source_as_of,
            CollectedFacts::Stocks(Vec::new()),
        ),
        snapshot(
            &partial_account_id,
            partial_cutoff,
            partial_source_as_of,
            CollectedFacts::Prices(Vec::new()),
        ),
    ];
    writer
        .persist_claimed_batch(&partial_claim, &partial_batch)
        .await
        .unwrap();

    let recipient_id = format!("mcp_reader_{}", std::process::id());
    let delivery = due_deliveries(
        Utc.with_ymd_and_hms(2099, 9, 16, 3, 0, 0).unwrap(),
        &recipient_id,
        1,
        &BTreeSet::new(),
    )
    .unwrap()
    .remove(0);
    assert_eq!(delivery.covered_keys[0].kind, ReportKind::Morning);
    let outbox = PostgresOutboxRepository::connect(&Config::from_str(&worker_url).unwrap())
        .await
        .unwrap();
    let batch_id = match outbox.create_planned(delivery).await.unwrap() {
        CreateOutcome::Inserted(id) => id,
        CreateOutcome::Existing(_) => unreachable!(),
    };
    outbox.start_generation(batch_id).await.unwrap();
    outbox
        .mark_ready(batch_id, &artifact(&recipient_id))
        .await
        .unwrap();

    let reader = ReportingReader::connect_optional(Some(&reader_url))
        .await
        .unwrap();
    assert!(reader.is_enabled());
    let debug = format!("{reader:?}");
    assert!(debug.contains("enabled: true"));
    assert!(!debug.contains(&reader_url));

    let status = reader.collection_status(&account, 50).await.unwrap();
    assert_eq!(status.account_id, account_id);
    assert_eq!(status.items.len(), 5);
    assert!(
        status
            .items
            .iter()
            .all(|item| item.last_published.is_some())
    );

    let completeness = reader.data_completeness(&account, None).await.unwrap();
    assert_eq!(completeness.state, DataState::Complete);
    assert!(completeness.recommendations_allowed);
    assert!(completeness.sources.iter().all(|source| source.available));
    assert_eq!(
        reader
            .data_completeness(&account, Some(cutoff))
            .await
            .unwrap(),
        completeness
    );

    let missing = AccountScope::new(
        format!("missing_mcp_read_{}", std::process::id()),
        Marketplace::Ozon,
    )
    .unwrap();
    assert_eq!(
        reader
            .data_completeness(&missing, None)
            .await
            .unwrap()
            .state,
        DataState::Unavailable
    );
    let missing_at_cutoff = reader
        .data_completeness(&missing, Some(cutoff))
        .await
        .unwrap();
    assert_eq!(missing_at_cutoff.state, DataState::Unavailable);
    assert!(missing_at_cutoff.cutoff_at.is_some());

    let history = reader
        .metrics_history(
            &account,
            Some(NaiveDate::from_ymd_opt(2098, 9, 16).unwrap()),
            Some(NaiveDate::from_ymd_opt(2098, 9, 16).unwrap()),
            100,
        )
        .await
        .unwrap();
    assert_eq!(history.points.len(), 1);
    assert_eq!(history.points[0].state, DataState::Complete);
    let kpis = history.points[0].kpis.as_ref().unwrap();
    assert_eq!(kpis.ordered_units, 3);
    assert_eq!(kpis.ad_spend_minor, 12_000);
    let sales_analytics = reader
        .sales_analytics(
            &account,
            SalesAnalyticsQuery {
                date_from: business_date,
                date_to: business_date,
                group_by: SalesAnalyticsGroup::DaySku,
                sort_by: SalesAnalyticsSort::OperationalGmv,
                direction: SalesAnalyticsDirection::Desc,
                limit: 100,
                offset: 0,
            },
        )
        .await
        .unwrap();
    assert_eq!(sales_analytics.state, DataState::Complete);
    assert_eq!(sales_analytics.total_rows, 1);
    assert_eq!(sales_analytics.rows.len(), 1);
    assert_eq!(sales_analytics.rows[0].sku.as_deref(), Some("3411079879"));
    assert_eq!(sales_analytics.rows[0].ordered_units, 3);
    assert_eq!(sales_analytics.rows[0].operational_gmv_minor, 202_500);
    assert_eq!(sales_analytics.coverage.len(), 1);
    assert_eq!(
        sales_analytics.coverage[0].state,
        SalesDateCoverageState::Complete
    );
    let missing_wb = AccountScope::new(
        format!("missing_wb_mcp_read_{}", std::process::id()),
        Marketplace::Wildberries,
    )
    .unwrap();
    let wb_sales_analytics = reader
        .sales_analytics(
            &missing_wb,
            SalesAnalyticsQuery {
                date_from: business_date,
                date_to: business_date,
                group_by: SalesAnalyticsGroup::Day,
                sort_by: SalesAnalyticsSort::Dimension,
                direction: SalesAnalyticsDirection::Asc,
                limit: 100,
                offset: 0,
            },
        )
        .await
        .unwrap();
    assert_eq!(wb_sales_analytics.state, DataState::Unavailable);
    assert!(wb_sales_analytics.rows.is_empty());

    let ranking = reader
        .weekly_marketplace_ranking(
            &[missing.clone(), missing_wb],
            business_date - Duration::days(6),
            business_date,
        )
        .await
        .unwrap();
    assert_eq!(ranking.state, DataState::Unavailable);
    assert_eq!(ranking.expected_accounts, 2);
    assert_eq!(ranking.complete_accounts, 0);
    assert_eq!(ranking.missing.len(), 2);
    assert!(ranking.ranking.is_empty());
    assert!(ranking.leader.is_none());
    assert!(ranking.outsider.is_none());
    assert!(
        reader
            .metrics_history(
                &missing,
                Some(NaiveDate::from_ymd_opt(2098, 9, 16).unwrap()),
                Some(NaiveDate::from_ymd_opt(2098, 9, 16).unwrap()),
                100,
            )
            .await
            .unwrap()
            .points
            .is_empty()
    );

    let actions = reader.manager_actions(&account, None).await.unwrap();
    assert_eq!(actions.state, DataState::Complete);
    assert!(actions.recommendations_allowed);
    assert!(
        actions
            .actions
            .iter()
            .any(|action| action.kind == ManagerActionKind::AdvertisedWithoutStock)
    );
    assert_eq!(
        reader
            .manager_actions(&account, Some(cutoff))
            .await
            .unwrap(),
        actions
    );
    assert_eq!(
        reader.manager_actions(&missing, None).await.unwrap().state,
        DataState::Unavailable
    );
    let missing_actions = reader
        .manager_actions(&missing, Some(cutoff))
        .await
        .unwrap();
    assert_eq!(missing_actions.state, DataState::Unavailable);
    assert!(missing_actions.cutoff_at.is_some());
    let suppressed = reader
        .manager_actions(&partial_account, Some(partial_cutoff))
        .await
        .unwrap();
    assert_eq!(suppressed.state, DataState::Partial);
    assert!(!suppressed.recommendations_allowed);
    assert!(suppressed.actions.is_empty());

    let (debug_client, debug_connection) = Config::from_str(&reader_url)
        .unwrap()
        .connect(NoTls)
        .await
        .unwrap();
    tokio::spawn(async move {
        let _ = debug_connection.await;
    });
    assert!(
        debug_client
            .query(
                "SELECT id FROM daily_reporting.delivery_batches LIMIT 1",
                &[],
            )
            .await
            .is_err()
    );
    assert!(
        debug_client
            .execute(
                "DELETE FROM daily_reporting.mcp_ready_reports WHERE false",
                &[],
            )
            .await
            .is_err()
    );
    let ready = reader.ready_reports(100).await.unwrap();
    let serialized = serde_json::to_string(&ready).unwrap();
    for forbidden in [
        "recipient",
        "email",
        "provider",
        "object_key",
        "sha256",
        "error",
    ] {
        assert!(!serialized.contains(forbidden));
    }
    let report = ready
        .reports
        .iter()
        .find(|report| report.batch_id == format!("rb_{batch_id:016x}"))
        .unwrap();
    assert_eq!(report.kind, ReadyReportKind::Morning);
    assert_eq!(report.state, ReadyReportState::Ready);
    assert!(report.artifact_ready);
    assert!(!report.sent);

    let (admin_client, admin_connection) = Config::from_str(&admin_url)
        .unwrap()
        .connect(NoTls)
        .await
        .unwrap();
    tokio::spawn(async move {
        let _ = admin_connection.await;
    });
    admin_client
        .batch_execute("REVOKE SELECT ON daily_reporting.mcp_price_facts FROM position_reader")
        .await
        .unwrap();
    let missing_acl = ReportingReader::connect_optional(Some(&reader_url))
        .await
        .unwrap_err();
    admin_client
        .batch_execute("GRANT SELECT ON daily_reporting.mcp_price_facts TO position_reader")
        .await
        .unwrap();
    assert_eq!(
        missing_acl.to_string(),
        "reporting reader database contract is unavailable"
    );
    let claimed = outbox
        .claim_ready(timestamp("2099-09-16T03:01:00Z"))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(claimed.batch_id, batch_id);
    outbox
        .record_permanent_failure(
            &claimed,
            timestamp("2099-09-16T03:01:00Z"),
            timestamp("2099-09-16T03:02:00Z"),
            DeliveryErrorClass::Authentication,
        )
        .await
        .unwrap();
}

#[tokio::test]
async fn configured_reader_startup_errors_are_sanitized() {
    let disabled = ReportingReader::connect_optional(None).await.unwrap();
    assert!(!disabled.is_enabled());

    let malformed = ReportingReader::connect_optional(Some("not a database url"))
        .await
        .unwrap_err();
    assert_eq!(
        malformed.to_string(),
        "reporting reader database configuration is invalid"
    );
    let wrong_role =
        ReportingReader::connect_optional(Some("postgresql://position_admin:secret@127.0.0.1/ofk"))
            .await
            .unwrap_err();
    assert_eq!(
        wrong_role.to_string(),
        "reporting reader database configuration is invalid"
    );
}

#[tokio::test]
#[ignore = "requires the disposable PostgreSQL fixture"]
async fn sales_queries_sort_page_and_reject_corrupt_or_excessive_snapshot_history() {
    let _guard = DB_TEST_LOCK.lock().await;
    let reader_url = std::env::var("POSITION_REPOSITORY_TEST_READER_URL").unwrap();
    let collector_url = std::env::var("REPORT_SNAPSHOT_TEST_COLLECTOR_URL").unwrap();
    let admin_url = std::env::var("POSITION_REPOSITORY_TEST_ADMIN_URL").unwrap();
    let reader = ReportingReader::connect_optional(Some(&reader_url))
        .await
        .unwrap();
    let writer = PostgresSnapshotWriter::connect(&Config::from_str(&collector_url).unwrap())
        .await
        .unwrap();
    let (mut admin, connection) = tokio_postgres::connect(&admin_url, NoTls).await.unwrap();
    let driver = tokio::spawn(connection);
    let account = AccountScope::new(
        format!("sales_contract_{}", std::process::id()),
        Marketplace::Ozon,
    )
    .unwrap();
    let day = NaiveDate::from_ymd_opt(2076, 9, 1).unwrap();
    publish_ranking_day(&writer, &account, day, 3, 0).await;
    publish_ranking_day(&writer, &account, day.succ_opt().unwrap(), 9, 0).await;
    let query = SalesAnalyticsQuery {
        date_from: day,
        date_to: day.succ_opt().unwrap(),
        group_by: SalesAnalyticsGroup::Day,
        sort_by: SalesAnalyticsSort::OrderedUnits,
        direction: SalesAnalyticsDirection::Desc,
        limit: 100,
        offset: 0,
    };
    let sorted = reader.sales_analytics(&account, query).await.unwrap();
    assert_eq!(
        sorted
            .rows
            .iter()
            .map(|row| row.ordered_units)
            .collect::<Vec<_>>(),
        vec![9, 3]
    );
    let last = reader
        .sales_analytics(
            &account,
            SalesAnalyticsQuery {
                limit: 1,
                offset: 1,
                ..query
            },
        )
        .await
        .unwrap();
    assert_eq!(last.total_rows, 2);
    assert_eq!(last.rows.len(), 1);
    assert_eq!(last.rows[0].ordered_units, 3);
    let end = reader
        .sales_analytics(&account, SalesAnalyticsQuery { offset: 2, ..query })
        .await
        .unwrap();
    assert_eq!(end.total_rows, 2);
    assert!(end.rows.is_empty());
    let snapshot: i64 = admin
        .query_one(
            "SELECT f.snapshot_id FROM daily_reporting.sales_facts f \
         JOIN daily_reporting.source_snapshots s ON s.id=f.snapshot_id \
         WHERE s.account_id=$1 AND f.business_date=$2",
            &[&account.account_id(), &day],
        )
        .await
        .unwrap()
        .get(0);
    replace_sales_fact_date(&mut admin, snapshot, day + Duration::days(2)).await;
    let corrupted = reader.sales_analytics(&account, query).await;
    let invalid_day_only = reader
        .sales_analytics(
            &account,
            SalesAnalyticsQuery {
                date_to: day,
                ..query
            },
        )
        .await
        .unwrap();
    assert_eq!(invalid_day_only.state, DataState::Partial);
    assert!(invalid_day_only.rows.is_empty());
    assert_eq!(invalid_day_only.total_rows, 0);
    assert!(!invalid_day_only.coverage[0].served);
    replace_sales_fact_date(&mut admin, snapshot, day).await;
    let corrupted = corrupted.unwrap();
    assert_eq!(corrupted.state, DataState::Partial);
    assert_eq!(corrupted.total_rows, 1);
    assert_eq!(corrupted.rows[0].ordered_units, 9);
    assert!(!corrupted.coverage[0].served);
    assert_eq!(corrupted.coverage[0].state, SalesDateCoverageState::Partial);
    assert!(corrupted.coverage[1].served);
    // Two days and 61 replacements are exactly the supported 63 candidates.
    for revision in 1..=61 {
        publish_ranking_day(&writer, &account, day, 3, revision).await;
    }
    assert_eq!(
        reader.sales_analytics(&account, query).await.unwrap().state,
        DataState::Complete
    );
    publish_ranking_day(&writer, &account, day, 3, 62).await;
    assert_eq!(
        reader.sales_analytics(&account, query).await.err(),
        Some(ReportingReadError::InvalidPublishedData)
    );
    drop(admin);
    driver.await.unwrap().unwrap();
}

async fn replace_sales_fact_date(
    admin: &mut tokio_postgres::Client,
    snapshot: i64,
    date: NaiveDate,
) {
    // Simulate a damaged restored fact while retaining every SQL CHECK/FK.
    let transaction = admin.transaction().await.unwrap();
    transaction
        .batch_execute(
            "ALTER TABLE daily_reporting.sales_facts DISABLE TRIGGER sales_facts_append_only",
        )
        .await
        .unwrap();
    let updated = transaction
        .execute(
            "UPDATE daily_reporting.sales_facts SET business_date=$2 WHERE snapshot_id=$1",
            &[&snapshot, &date],
        )
        .await
        .unwrap();
    transaction
        .batch_execute(
            "ALTER TABLE daily_reporting.sales_facts ENABLE TRIGGER sales_facts_append_only",
        )
        .await
        .unwrap();
    transaction.commit().await.unwrap();
    assert_eq!(updated, 1);
}

#[tokio::test]
async fn historical_stock_scope_includes_seller_rows_outside_the_requested_page() {
    let (Ok(reader_url), Ok(collector_url)) = (
        std::env::var("POSITION_REPOSITORY_TEST_READER_URL"),
        std::env::var("REPORT_SNAPSHOT_TEST_COLLECTOR_URL"),
    ) else {
        return;
    };
    let _guard = DB_TEST_LOCK.lock().await;
    let account = AccountScope::new(
        format!("legacy_inventory_{}", std::process::id()),
        Marketplace::Wildberries,
    )
    .unwrap();
    let target = CollectionTarget {
        account_id: account.account_id().to_owned(),
        marketplace: account.marketplace(),
        sources: vec![
            SnapshotSource::Sales,
            SnapshotSource::Advertising,
            SnapshotSource::Stocks,
            SnapshotSource::Prices,
        ],
    };
    let writer = PostgresSnapshotWriter::connect(&Config::from_str(&collector_url).unwrap())
        .await
        .unwrap();
    let cutoff = Utc::now();
    let claim = writer
        .claim_target(&target, cutoff, "legacy-inventory-test")
        .await
        .unwrap()
        .unwrap();
    let snapshots = [
        CollectedFacts::Sales(Vec::new()),
        CollectedFacts::Advertising(Vec::new()),
        CollectedFacts::Stocks(vec![
            CollectedStockFact {
                sku: 1,
                warehouse_id: "wb:10".to_owned(),
                sellable_units: 2,
                present_units: None,
                reserved_units: None,
            },
            CollectedStockFact {
                sku: 2,
                warehouse_id: "wb:seller:2:20".to_owned(),
                sellable_units: 3,
                present_units: None,
                reserved_units: None,
            },
        ]),
        CollectedFacts::Prices(Vec::new()),
    ]
    .into_iter()
    .map(|facts| {
        let period_start = if matches!(
            &facts,
            CollectedFacts::Sales(_) | CollectedFacts::Advertising(_)
        ) {
            cutoff - Duration::days(1)
        } else {
            cutoff
        };
        CollectedSnapshot::new(
            account.account_id().to_owned(),
            account.marketplace(),
            cutoff,
            cutoff,
            period_start,
            cutoff,
            SnapshotStatus::Succeeded,
            true,
            "legacy-inventory-test".to_owned(),
            facts,
        )
        .unwrap()
    })
    .collect::<Vec<_>>();
    writer
        .persist_claimed_batch(&claim, &snapshots)
        .await
        .unwrap();
    let reader = ReportingReader::connect_optional(Some(&reader_url))
        .await
        .unwrap();
    let query = SourceSnapshotQuery {
        source: SnapshotSource::Stocks,
        snapshot_id: None,
        limit: 1,
        offset: 0,
    };
    let first = reader.source_snapshot(&account, query).await.unwrap();
    assert_eq!(first.total_rows, 2);
    assert_eq!(first.rows.len(), 1);
    assert_eq!(first.rows[0]["warehouse_id"], "wb:10");
    assert_eq!(first.inventory_scope.as_deref(), Some("mixed"));
    assert_eq!(first.next_offset, Some(1));
    let second = reader
        .source_snapshot(
            &account,
            SourceSnapshotQuery {
                snapshot_id: Some(first.snapshot_id.unwrap().parse().unwrap()),
                offset: 1,
                ..query
            },
        )
        .await
        .unwrap();
    assert_eq!(second.rows[0]["warehouse_id"], "wb:seller:2:20");
    assert_eq!(second.inventory_scope.as_deref(), Some("mixed"));
    assert_eq!(second.next_offset, None);
}
