mod projection;
mod repository;

use super::decode::validate_scope;
use super::facts::{
    FactProvenance, validate_advertising_counts, validate_fact_provenance,
    validate_fact_query_size, validate_finance_identity, validate_price_relation,
    validate_warehouse_id,
};
use super::sales::{sales_analytics_row, sales_direction_sql, sales_group_sql};
use super::*;

fn account() -> AccountScope {
    AccountScope::new("store_1".to_owned(), Marketplace::Ozon).unwrap()
}

#[derive(Debug)]
struct FakeReportingRepository;

fn ranked_sales_fixture(
    account: &AccountScope,
    query: SalesAnalyticsQuery,
) -> SalesAnalyticsResult {
    let multiplier = if account.account_id() == "rank_high" {
        10
    } else {
        1
    };
    let unavailable = account.account_id().starts_with("rank_unavailable_");
    let incomplete = account.account_id() == "rank_missing" || unavailable;
    let mut coverage = Vec::new();
    let mut rows = Vec::new();
    for date in query
        .date_from
        .iter_days()
        .take_while(|date| *date <= query.date_to)
    {
        let missing = unavailable || (incomplete && date == query.date_to);
        coverage.push(SalesDateCoverage {
            business_date: date.to_string(),
            state: if missing {
                SalesDateCoverageState::Unavailable
            } else {
                SalesDateCoverageState::Complete
            },
            served: !missing,
            cutoff_at: (!missing).then(|| "2026-08-31T03:00:00Z".to_owned()),
            source_as_of: (!missing).then(|| "2026-08-31T02:59:00Z".to_owned()),
            period_end: (!missing).then(|| "2026-08-31T19:00:00Z".to_owned()),
        });
        if !missing {
            rows.push(SalesAnalyticsRow {
                business_date: Some(date.to_string()),
                sku: None,
                ordered_units: multiplier,
                operational_gmv_minor: multiplier * 1_000,
                currency: "RUB".to_owned(),
            });
        }
    }
    SalesAnalyticsResult {
        account_id: account.account_id().to_owned(),
        marketplace: account.marketplace().into(),
        date_from: query.date_from.to_string(),
        date_to: query.date_to.to_string(),
        state: if unavailable {
            DataState::Unavailable
        } else if incomplete {
            DataState::Partial
        } else {
            DataState::Complete
        },
        source: "published_postgresql_snapshots".to_owned(),
        group_by: query.group_by,
        sort_by: query.sort_by,
        direction: query.direction,
        limit: query.limit,
        offset: query.offset,
        total_rows: rows.len() as u64,
        rows,
        coverage,
    }
}

impl ReportingReadRepository for FakeReportingRepository {
    fn enabled(&self) -> bool {
        true
    }

    fn collection_status<'a>(
        &'a self,
        account: &'a AccountScope,
        _limit: u16,
    ) -> ReportingReadFuture<'a, CollectionStatusResult> {
        Box::pin(async move {
            Ok(CollectionStatusResult {
                account_id: account.account_id().to_owned(),
                marketplace: account.marketplace().into(),
                items: Vec::new(),
            })
        })
    }

    fn data_completeness<'a>(
        &'a self,
        account: &'a AccountScope,
        _cutoff: Option<DateTime<Utc>>,
    ) -> ReportingReadFuture<'a, DataCompletenessResult> {
        Box::pin(async move { Ok(unavailable_completeness(account)) })
    }

    fn metrics_history<'a>(
        &'a self,
        account: &'a AccountScope,
        from: Option<NaiveDate>,
        to: Option<NaiveDate>,
        _limit: u16,
    ) -> ReportingReadFuture<'a, MetricsHistoryResult> {
        Box::pin(async move {
            let date = NaiveDate::from_ymd_opt(2026, 8, 20).unwrap();
            Ok(MetricsHistoryResult {
                account_id: account.account_id().to_owned(),
                marketplace: account.marketplace().into(),
                date_from: from.unwrap_or(date).to_string(),
                date_to: to.unwrap_or(date).to_string(),
                points: Vec::new(),
            })
        })
    }

    fn sales_analytics<'a>(
        &'a self,
        account: &'a AccountScope,
        query: SalesAnalyticsQuery,
    ) -> ReportingReadFuture<'a, SalesAnalyticsResult> {
        Box::pin(async move {
            if account.account_id().starts_with("rank_") {
                return Ok(ranked_sales_fixture(account, query));
            }
            Ok(SalesAnalyticsResult {
                account_id: account.account_id().to_owned(),
                marketplace: account.marketplace().into(),
                date_from: query.date_from.to_string(),
                date_to: query.date_to.to_string(),
                state: DataState::Unavailable,
                source: "published_postgresql_snapshots".to_owned(),
                group_by: query.group_by,
                sort_by: query.sort_by,
                direction: query.direction,
                limit: query.limit,
                offset: query.offset,
                total_rows: 0,
                rows: Vec::new(),
                coverage: Vec::new(),
            })
        })
    }

    fn manager_actions<'a>(
        &'a self,
        account: &'a AccountScope,
        _cutoff: Option<DateTime<Utc>>,
    ) -> ReportingReadFuture<'a, ManagerActionsResult> {
        Box::pin(async move { Ok(unavailable_actions(account)) })
    }

    fn ready_reports(&self, _limit: u16) -> ReportingReadFuture<'_, ReadyReportsResult> {
        Box::pin(async {
            Ok(ReadyReportsResult {
                reports: Vec::new(),
            })
        })
    }
}

#[tokio::test]
async fn disabled_mode_fails_closed_with_stable_errors() {
    let reader = ReportingReader::disabled();
    let account = account();
    let date = NaiveDate::from_ymd_opt(2026, 8, 20).unwrap();
    assert!(!reader.is_enabled());
    assert_eq!(reader.probe().await, Ok(()));
    assert_eq!(
        reader.collection_status(&account, 1).await,
        Err(ReportingReadError::Disabled)
    );
    assert_eq!(
        reader.data_completeness(&account, None).await,
        Err(ReportingReadError::Disabled)
    );
    assert_eq!(
        reader
            .metrics_history(&account, Some(date), Some(date), 1)
            .await,
        Err(ReportingReadError::Disabled)
    );
    assert_eq!(
        reader
            .sales_analytics(
                &account,
                SalesAnalyticsQuery {
                    date_from: date,
                    date_to: date,
                    group_by: SalesAnalyticsGroup::Day,
                    sort_by: SalesAnalyticsSort::Dimension,
                    direction: SalesAnalyticsDirection::Asc,
                    limit: 1,
                    offset: 0,
                },
            )
            .await,
        Err(ReportingReadError::Disabled)
    );
    assert_eq!(
        reader.manager_actions(&account, None).await,
        Err(ReportingReadError::Disabled)
    );
    assert_eq!(
        reader.ready_reports(1).await,
        Err(ReportingReadError::Disabled)
    );
    assert_eq!(
        ReportingReadError::Unavailable.to_string(),
        "reporting history is temporarily unavailable"
    );
}

#[tokio::test]
async fn weekly_ranking_is_published_only_for_complete_shared_coverage() {
    let reader = ReportingReader::from_repository(Arc::new(FakeReportingRepository));
    let from = NaiveDate::from_ymd_opt(2026, 8, 24).unwrap();
    let to = NaiveDate::from_ymd_opt(2026, 8, 30).unwrap();
    let complete_accounts = [
        AccountScope::new("rank_low".to_owned(), Marketplace::Wildberries).unwrap(),
        AccountScope::new("rank_high".to_owned(), Marketplace::Ozon).unwrap(),
    ];
    let complete = reader
        .weekly_marketplace_ranking(&complete_accounts, from, to)
        .await
        .unwrap();
    assert_eq!(complete.state, DataState::Complete);
    assert_eq!(complete.expected_accounts, 2);
    assert_eq!(complete.complete_accounts, 2);
    assert!(complete.missing.is_empty());
    assert_eq!(complete.ranking.len(), 2);
    assert_eq!(complete.leader.unwrap().account_id, "rank_high");
    assert_eq!(complete.outsider.unwrap().account_id, "rank_low");

    let tied_accounts = [
        AccountScope::new("rank_beta".to_owned(), Marketplace::Ozon).unwrap(),
        AccountScope::new("rank_alpha".to_owned(), Marketplace::Wildberries).unwrap(),
    ];
    let tied = reader
        .weekly_marketplace_ranking(&tied_accounts, from, to)
        .await
        .unwrap();
    assert_eq!(tied.ranking[0].account_id, "rank_alpha");
    assert_eq!(tied.ranking[1].account_id, "rank_beta");

    let incomplete_accounts = [
        complete_accounts[0].clone(),
        AccountScope::new("rank_missing".to_owned(), Marketplace::Ozon).unwrap(),
    ];
    let incomplete = reader
        .weekly_marketplace_ranking(&incomplete_accounts, from, to)
        .await
        .unwrap();
    assert_eq!(incomplete.state, DataState::Partial);
    assert_eq!(incomplete.complete_accounts, 1);
    assert_eq!(incomplete.missing.len(), 1);
    assert_eq!(incomplete.missing[0].dates.len(), 1);
    assert!(incomplete.ranking.is_empty());
    assert!(incomplete.leader.is_none());
    assert!(incomplete.outsider.is_none());

    assert_eq!(
        reader
            .weekly_marketplace_ranking(&complete_accounts, from, from)
            .await,
        Err(ReportingReadError::InvalidRequest)
    );
    assert_eq!(
        reader
            .weekly_marketplace_ranking(
                &[complete_accounts[0].clone(), complete_accounts[0].clone()],
                from,
                to,
            )
            .await,
        Err(ReportingReadError::InvalidRequest)
    );
}

#[tokio::test]
async fn weekly_ranking_requires_all_fourteen_accounts_not_only_ozon() {
    let reader = ReportingReader::from_repository(Arc::new(FakeReportingRepository));
    let from = NaiveDate::from_ymd_opt(2026, 8, 24).unwrap();
    let to = NaiveDate::from_ymd_opt(2026, 8, 30).unwrap();
    let mut accounts = (0..14)
        .map(|i| {
            AccountScope::new(
                format!("rank_{i:02}"),
                if i < 7 {
                    Marketplace::Ozon
                } else {
                    Marketplace::Wildberries
                },
            )
            .unwrap()
        })
        .collect::<Vec<_>>();
    let complete = reader
        .weekly_marketplace_ranking(&accounts, from, to)
        .await
        .unwrap();
    assert_eq!(
        (complete.expected_accounts, complete.complete_accounts),
        (14, 14)
    );
    assert_eq!(complete.state, DataState::Complete);
    assert_eq!(complete.ranking.len(), 14);
    assert!(complete.leader.is_some() && complete.outsider.is_some());
    for (i, account) in accounts.iter_mut().enumerate().skip(7) {
        *account =
            AccountScope::new(format!("rank_unavailable_{i}"), Marketplace::Wildberries).unwrap();
    }
    let partial = reader
        .weekly_marketplace_ranking(&accounts, from, to)
        .await
        .unwrap();
    assert_eq!(
        (partial.expected_accounts, partial.complete_accounts),
        (14, 7)
    );
    assert_eq!(partial.state, DataState::Partial);
    assert_eq!(partial.missing.len(), 7);
    assert!(partial.missing.iter().all(|gap| gap.marketplace
        == ReportingMarketplace::Wildberries
        && gap.dates.len() == 7));
    assert!(partial.ranking.is_empty());
    assert!(partial.leader.is_none() && partial.outsider.is_none());
}

#[tokio::test]
async fn weekly_ranking_rejects_mixed_identity_period_truncation_and_unserved_facts() {
    let account = AccountScope::new("rank_low".to_owned(), Marketplace::Ozon).unwrap();
    let from = NaiveDate::from_ymd_opt(2026, 8, 24).unwrap();
    let to = NaiveDate::from_ymd_opt(2026, 8, 30).unwrap();
    let query = SalesAnalyticsQuery {
        date_from: from,
        date_to: to,
        group_by: SalesAnalyticsGroup::Day,
        sort_by: SalesAnalyticsSort::Dimension,
        direction: SalesAnalyticsDirection::Asc,
        limit: 7,
        offset: 0,
    };
    let valid = FakeReportingRepository
        .sales_analytics(&account, query)
        .await
        .unwrap();
    for mutation in 0..9 {
        let mut invalid = valid.clone();
        match mutation {
            0 => invalid.account_id = "other".to_owned(),
            1 => invalid.marketplace = ReportingMarketplace::Wildberries,
            2 => invalid.date_to = from.to_string(),
            3 => invalid.total_rows += 1,
            4 => invalid.coverage[0] = invalid.coverage[1].clone(),
            5 => invalid.rows[0].currency = "USD".to_owned(),
            6 => invalid.coverage[0].served = false,
            7 => invalid.rows[0].business_date = None,
            _ => invalid.limit = 6,
        }
        assert_eq!(
            validate_weekly_ranking_result(&account, from, to, &invalid),
            Err(ReportingReadError::InvalidPublishedData)
        );
    }
    let wrong_end = to.succ_opt().unwrap();
    let mut wrong_period = valid;
    wrong_period.date_to = wrong_end.to_string();
    assert_eq!(
        validate_weekly_ranking_result(&account, from, wrong_end, &wrong_period),
        Err(ReportingReadError::InvalidPublishedData)
    );
    assert_eq!(
        FakeReportingRepository
            .source_snapshot(
                &account,
                SourceSnapshotQuery {
                    source: SnapshotSource::Stocks,
                    snapshot_id: None,
                    limit: 1,
                    offset: 0
                }
            )
            .await
            .err(),
        Some(ReportingReadError::Disabled)
    );
}

#[tokio::test]
async fn public_bounds_are_checked_before_repository_dispatch() {
    let reader = ReportingReader::from_repository(Arc::new(FakeReportingRepository));
    let account = account();
    assert!(reader.is_enabled());
    assert_eq!(
        reader.collection_status(&account, 0).await,
        Err(ReportingReadError::InvalidRequest)
    );
    assert_eq!(
        reader
            .collection_status(&account, MAX_STATUS_ROWS + 1)
            .await,
        Err(ReportingReadError::InvalidRequest)
    );
    assert_eq!(
        reader.metrics_history(&account, None, None, 0).await,
        Err(ReportingReadError::InvalidRequest)
    );
    let date = NaiveDate::from_ymd_opt(2026, 8, 1).unwrap();
    let sales_query = SalesAnalyticsQuery {
        date_from: date,
        date_to: date,
        group_by: SalesAnalyticsGroup::Day,
        sort_by: SalesAnalyticsSort::Dimension,
        direction: SalesAnalyticsDirection::Asc,
        limit: 1,
        offset: 0,
    };
    assert_eq!(
        reader
            .sales_analytics(
                &account,
                SalesAnalyticsQuery {
                    limit: 0,
                    ..sales_query
                },
            )
            .await,
        Err(ReportingReadError::InvalidRequest)
    );
    assert_eq!(
        reader
            .sales_analytics(
                &account,
                SalesAnalyticsQuery {
                    date_to: date + Duration::days(MAX_SALES_ANALYTICS_DAYS),
                    ..sales_query
                },
            )
            .await,
        Err(ReportingReadError::InvalidRequest)
    );
    assert_eq!(
        reader
            .sales_analytics(
                &account,
                SalesAnalyticsQuery {
                    offset: MAX_SALES_ANALYTICS_OFFSET + 1,
                    ..sales_query
                },
            )
            .await,
        Err(ReportingReadError::InvalidRequest)
    );
    assert_eq!(
        reader.ready_reports(MAX_READY_REPORTS + 1).await,
        Err(ReportingReadError::InvalidRequest)
    );

    let sales = reader.sales_analytics(&account, sales_query).await.unwrap();
    assert_eq!(sales.account_id, account.account_id());
    assert_eq!(sales.state, DataState::Unavailable);
    assert!(sales.rows.is_empty());

    let result = reader.collection_status(&account, 1).await.unwrap();
    assert_eq!(result.account_id, account.account_id());
    assert_eq!(result.marketplace, ReportingMarketplace::Ozon);
    assert_eq!(
        reader
            .data_completeness(&account, None)
            .await
            .unwrap()
            .state,
        DataState::Unavailable
    );
    assert!(
        reader
            .metrics_history(&account, None, None, 1)
            .await
            .unwrap()
            .points
            .is_empty()
    );
    assert_eq!(
        reader.manager_actions(&account, None).await.unwrap().state,
        DataState::Unavailable
    );
    assert!(reader.ready_reports(1).await.unwrap().reports.is_empty());
}

fn sales_descriptor(
    id: i64,
    business_date: NaiveDate,
    cutoff: DateTime<Utc>,
    period_end: DateTime<Utc>,
    status: SnapshotStatus,
) -> SnapshotDescriptor {
    sales_descriptor_rows(id, business_date, cutoff, period_end, status, 1)
}

fn sales_descriptor_rows(
    id: i64,
    business_date: NaiveDate,
    cutoff: DateTime<Utc>,
    period_end: DateTime<Utc>,
    status: SnapshotStatus,
    row_count: u32,
) -> SnapshotDescriptor {
    let offset = crate::reporting::yekaterinburg_offset();
    let period_start = offset
        .from_local_datetime(&business_date.and_hms_opt(0, 0, 0).unwrap())
        .single()
        .unwrap()
        .with_timezone(&Utc);
    SnapshotDescriptor::new(
        id,
        "store_1".to_owned(),
        Marketplace::Ozon,
        SnapshotSource::Sales,
        cutoff,
        cutoff,
        period_start,
        period_end,
        row_count,
        status == SnapshotStatus::Succeeded,
        status,
    )
    .unwrap()
}

#[test]
fn sales_snapshot_selection_prefers_latest_complete_day_and_never_serves_partial_rows() {
    let first = NaiveDate::from_ymd_opt(2026, 8, 20).unwrap();
    let second = first.succ_opt().unwrap();
    let third = second.succ_opt().unwrap();
    let full_first_end = Utc.with_ymd_and_hms(2026, 8, 20, 19, 0, 0).unwrap();
    let full_second_end = Utc.with_ymd_and_hms(2026, 8, 21, 19, 0, 0).unwrap();
    let query = SalesAnalyticsQuery {
        date_from: first,
        date_to: third,
        group_by: SalesAnalyticsGroup::DaySku,
        sort_by: SalesAnalyticsSort::OperationalGmv,
        direction: SalesAnalyticsDirection::Desc,
        limit: 100,
        offset: 0,
    };
    let selection = select_sales_snapshots(
        query,
        vec![
            sales_descriptor(
                1,
                first,
                Utc.with_ymd_and_hms(2026, 8, 20, 12, 0, 0).unwrap(),
                Utc.with_ymd_and_hms(2026, 8, 20, 12, 0, 0).unwrap(),
                SnapshotStatus::Succeeded,
            ),
            sales_descriptor(
                2,
                first,
                Utc.with_ymd_and_hms(2026, 8, 21, 3, 0, 0).unwrap(),
                full_first_end,
                SnapshotStatus::Succeeded,
            ),
            sales_descriptor(
                3,
                second,
                Utc.with_ymd_and_hms(2026, 8, 22, 3, 0, 0).unwrap(),
                full_second_end,
                SnapshotStatus::Partial,
            ),
        ],
    )
    .unwrap();
    assert_eq!(selection.state, DataState::Partial);
    assert_eq!(selection.expected.len(), 1);
    assert!(selection.expected.contains_key(&2));
    assert_eq!(
        selection
            .coverage
            .iter()
            .map(|item| (item.state, item.served))
            .collect::<Vec<_>>(),
        vec![
            (SalesDateCoverageState::Complete, true),
            (SalesDateCoverageState::Partial, false),
            (SalesDateCoverageState::Unavailable, false),
        ]
    );

    for group in [
        SalesAnalyticsGroup::Day,
        SalesAnalyticsGroup::Sku,
        SalesAnalyticsGroup::DaySku,
    ] {
        for direction in [SalesAnalyticsDirection::Asc, SalesAnalyticsDirection::Desc] {
            let (dimensions, grouping, ordering) = sales_group_sql(group, direction);
            assert!(!dimensions.is_empty());
            assert!(!grouping.is_empty());
            assert!(!ordering.is_empty());
        }
    }
    assert_eq!(sales_direction_sql(SalesAnalyticsDirection::Asc), "ASC");
    assert_eq!(sales_direction_sql(SalesAnalyticsDirection::Desc), "DESC");

    let unavailable = select_sales_snapshots(query, Vec::new()).unwrap();
    assert_eq!(unavailable.state, DataState::Unavailable);
    let preliminary = select_sales_snapshots(
        SalesAnalyticsQuery {
            date_from: first,
            date_to: first,
            ..query
        },
        vec![sales_descriptor(
            10,
            first,
            Utc.with_ymd_and_hms(2026, 8, 20, 12, 0, 0).unwrap(),
            Utc.with_ymd_and_hms(2026, 8, 20, 12, 0, 0).unwrap(),
            SnapshotStatus::Succeeded,
        )],
    )
    .unwrap();
    assert_eq!(
        preliminary.coverage[0].state,
        SalesDateCoverageState::Preliminary
    );

    let invalid_source = SnapshotDescriptor::new(
        11,
        "store_1".to_owned(),
        Marketplace::Ozon,
        SnapshotSource::Stocks,
        Utc.with_ymd_and_hms(2026, 8, 21, 3, 0, 0).unwrap(),
        Utc.with_ymd_and_hms(2026, 8, 21, 3, 0, 0).unwrap(),
        Utc.with_ymd_and_hms(2026, 8, 21, 3, 0, 0).unwrap(),
        Utc.with_ymd_and_hms(2026, 8, 21, 3, 0, 0).unwrap(),
        1,
        true,
        SnapshotStatus::Succeeded,
    )
    .unwrap();
    assert_eq!(
        select_sales_snapshots(query, vec![invalid_source]).err(),
        Some(ReportingReadError::InvalidPublishedData)
    );
    let invalid_period = sales_descriptor(
        12,
        first,
        Utc.with_ymd_and_hms(2026, 8, 21, 3, 0, 0).unwrap(),
        Utc.with_ymd_and_hms(2026, 8, 20, 20, 0, 0).unwrap(),
        SnapshotStatus::Succeeded,
    );
    assert_eq!(
        select_sales_snapshots(query, vec![invalid_period]).err(),
        Some(ReportingReadError::InvalidPublishedData)
    );
    let duplicate_cutoff = Utc.with_ymd_and_hms(2026, 8, 21, 3, 0, 0).unwrap();
    assert_eq!(
        select_sales_snapshots(
            query,
            vec![
                sales_descriptor(
                    13,
                    first,
                    duplicate_cutoff,
                    full_first_end,
                    SnapshotStatus::Succeeded
                ),
                sales_descriptor(
                    14,
                    first,
                    duplicate_cutoff,
                    full_first_end,
                    SnapshotStatus::Succeeded
                ),
            ],
        )
        .err(),
        Some(ReportingReadError::InvalidPublishedData)
    );
    assert_eq!(
        select_sales_snapshots(
            SalesAnalyticsQuery {
                date_from: first,
                date_to: second,
                ..query
            },
            vec![
                sales_descriptor(
                    15,
                    first,
                    duplicate_cutoff,
                    full_first_end,
                    SnapshotStatus::Succeeded
                ),
                sales_descriptor(
                    15,
                    second,
                    Utc.with_ymd_and_hms(2026, 8, 22, 3, 0, 0).unwrap(),
                    full_second_end,
                    SnapshotStatus::Succeeded
                ),
            ],
        )
        .err(),
        Some(ReportingReadError::InvalidPublishedData)
    );
    let oversized = BTreeMap::from([(
        16,
        (
            first,
            sales_descriptor_rows(
                16,
                first,
                duplicate_cutoff,
                full_first_end,
                SnapshotStatus::Succeeded,
                250_001,
            ),
        ),
    )]);
    assert_eq!(
        validate_selected_sales_fact_count(&oversized),
        Err(ReportingReadError::InvalidRequest)
    );
}
