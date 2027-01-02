//! Queries against the restricted reporting views.

use super::{
    AccountScope, BTreeMap, CONTRACT_PROBES, CollectionLifecycle, CollectionStatusItem,
    CollectionStatusResult, Config, DataCompletenessResult, DataState, DateTime,
    FrozenSnapshotManifest, MAX_HISTORY_POINTS, MAX_READY_REPORTS, MAX_SALES_SNAPSHOT_CANDIDATES,
    MAX_STATUS_ROWS, ManagerActionsResult, MetricsHistoryPoint, MetricsHistoryResult, NaiveDate,
    PostgresReportingRepository, PublishedCheckpointParts, PublishedReportFacts, READER_COMPONENT,
    READER_SESSIONS, ReadyReportsResult, ReportDataset, ReportingReadError, Row,
    SALES_SNAPSHOT_CANDIDATES_QUERY, SalesAnalyticsQuery, SalesAnalyticsResult, SnapshotDescriptor,
    SupervisedPool, Utc, aggregate_sales_rows, column, completeness_from_descriptors,
    exclude_invalid_sales_periods, history_range, load_history_kpis, marketplace_str,
    nonnegative_i32, parse_collection_status, parse_snapshot_status, parse_source, positive_i64,
    priority_problems, published_checkpoint, query_advertising_expense_facts,
    query_advertising_facts, query_finance_facts, query_price_facts, query_sales_facts,
    query_stock_facts, ready_report_item, rule_inputs, select_sales_snapshots,
    state_for_descriptors, state_from_quality, timestamp_string, unavailable_actions,
    unavailable_completeness, valid_http_status, validate_collection_lifecycle,
    validate_collector_version, validate_descriptor_cutoff, validate_expected_fact_rows,
    validate_limit, validate_runtime_contract, validate_sales_analytics_query,
    validate_sales_fact_rows, validate_scope_columns, validate_selected_sales_fact_count,
};

impl PostgresReportingRepository {
    pub(super) async fn connect(
        config: &Config,
        rules: super::ReportRules,
    ) -> Result<Self, ReportingReadError> {
        let client = SupervisedPool::connect(config, READER_COMPONENT, READER_SESSIONS)
            .await
            .map_err(|_| ReportingReadError::Unavailable)?;
        let repository = Self { client, rules };
        repository.verify_runtime_contract().await?;
        Ok(repository)
    }

    #[cfg(any(test, feature = "test-support"))]
    pub(super) fn from_client(client: tokio_postgres::Client) -> Self {
        Self {
            client: SupervisedPool::preconnected(client, READER_COMPONENT),
            rules: super::ReportRules::default(),
        }
    }

    pub(super) async fn verify_runtime_contract(&self) -> Result<(), ReportingReadError> {
        self.client
            .verify_session_bounds()
            .await
            .map_err(|_| ReportingReadError::Unavailable)?;
        let client = self
            .client
            .acquire()
            .await
            .map_err(|_| ReportingReadError::Unavailable)?;
        let row = client
            .query_one(
                "SELECT current_user = 'position_reader' \
                    AND current_setting('transaction_read_only')::boolean \
                    AND has_schema_privilege(current_user, 'daily_reporting', 'USAGE') \
                    AND NOT has_schema_privilege(current_user, 'daily_reporting', 'CREATE') \
                    AND has_table_privilege(current_user, \
                        'daily_reporting.mcp_source_collection_jobs', 'SELECT') \
                    AND has_table_privilege(current_user, \
                        'daily_reporting.mcp_collection_status', 'SELECT') \
                    AND has_table_privilege(current_user, \
                        'daily_reporting.mcp_published_source_snapshots', 'SELECT') \
                    AND has_table_privilege(current_user, \
                        'daily_reporting.mcp_sales_facts', 'SELECT') \
                    AND has_table_privilege(current_user, \
                        'daily_reporting.mcp_advertising_facts', 'SELECT') \
                    AND has_table_privilege(current_user, \
                        'daily_reporting.mcp_advertising_expense_facts', 'SELECT') \
                    AND has_table_privilege(current_user, \
                        'daily_reporting.mcp_finance_facts', 'SELECT') \
                    AND has_table_privilege(current_user, \
                        'daily_reporting.mcp_stock_facts', 'SELECT') \
                    AND has_table_privilege(current_user, \
                        'daily_reporting.mcp_price_facts', 'SELECT') \
                    AND has_table_privilege(current_user, \
                        'daily_reporting.mcp_ready_reports', 'SELECT') \
                    AND NOT has_table_privilege(current_user, \
                        'daily_reporting.source_snapshots', 'SELECT') \
                    AND NOT has_table_privilege(current_user, \
                        'daily_reporting.delivery_batches', 'SELECT')",
                &[],
            )
            .await
            .map_err(|_| ReportingReadError::Unavailable)?;
        validate_runtime_contract(
            row.try_get::<_, bool>(0)
                .map_err(|_| ReportingReadError::Unavailable)?,
        )?;
        for query in CONTRACT_PROBES {
            client
                .prepare(query)
                .await
                .map_err(|_| ReportingReadError::Unavailable)?;
        }
        Ok(())
    }

    pub(super) async fn collection_status_impl(
        &self,
        account: &AccountScope,
        limit: u16,
    ) -> Result<CollectionStatusResult, ReportingReadError> {
        validate_limit(limit, MAX_STATUS_ROWS)?;
        let client = self
            .client
            .acquire()
            .await
            .map_err(|_| ReportingReadError::Unavailable)?;
        let marketplace = marketplace_str(account.marketplace());
        let rows = client
            .query(
                COLLECTION_STATUS_QUERY,
                &[&account.account_id(), &marketplace, &i64::from(limit)],
            )
            .await
            .map_err(|_| ReportingReadError::Unavailable)?;
        let items = rows
            .into_iter()
            .map(|row| collection_status_item(&row, account))
            .collect::<Result<Vec<_>, _>>()?;
        Ok(CollectionStatusResult {
            account_id: account.account_id().to_owned(),
            marketplace: account.marketplace().into(),
            items,
        })
    }

    pub(super) async fn data_completeness_impl(
        &self,
        account: &AccountScope,
        requested_cutoff: Option<DateTime<Utc>>,
    ) -> Result<DataCompletenessResult, ReportingReadError> {
        let Some(cutoff) = self.resolve_cutoff(account, requested_cutoff).await? else {
            return Ok(unavailable_completeness(account));
        };
        let descriptors = self.load_descriptors(account, cutoff).await?;
        completeness_from_descriptors(account, cutoff, &descriptors)
    }

    async fn resolve_cutoff(
        &self,
        account: &AccountScope,
        requested: Option<DateTime<Utc>>,
    ) -> Result<Option<DateTime<Utc>>, ReportingReadError> {
        if requested.is_some() {
            return Ok(requested);
        }
        let client = self
            .client
            .acquire()
            .await
            .map_err(|_| ReportingReadError::Unavailable)?;
        let marketplace = marketplace_str(account.marketplace());
        let row = client
            .query_one(
                "SELECT max(cutoff_at) \
                 FROM daily_reporting.mcp_published_source_snapshots \
                 WHERE account_id = $1 AND marketplace = $2 AND source NOT IN ('seller_stocks','cluster_stocks','posting_movement')",
                &[&account.account_id(), &marketplace],
            )
            .await
            .map_err(|_| ReportingReadError::Unavailable)?;
        row.try_get(0)
            .map_err(|_| ReportingReadError::InvalidPublishedData)
    }

    async fn load_descriptors(
        &self,
        account: &AccountScope,
        cutoff: DateTime<Utc>,
    ) -> Result<Vec<SnapshotDescriptor>, ReportingReadError> {
        let client = self
            .client
            .acquire()
            .await
            .map_err(|_| ReportingReadError::Unavailable)?;
        let marketplace = marketplace_str(account.marketplace());
        let rows = client
            .query(
                PUBLISHED_SNAPSHOTS_QUERY,
                &[&account.account_id(), &marketplace, &cutoff],
            )
            .await
            .map_err(|_| ReportingReadError::Unavailable)?;
        rows.iter()
            .map(|row| published_descriptor(row, account, cutoff))
            .collect()
    }

    pub(super) async fn sales_analytics_impl(
        &self,
        account: &AccountScope,
        query: SalesAnalyticsQuery,
    ) -> Result<SalesAnalyticsResult, ReportingReadError> {
        validate_sales_analytics_query(query)?;
        let range = history_range(Some(query.date_from), Some(query.date_to))?;
        let client = self
            .client
            .acquire()
            .await
            .map_err(|_| ReportingReadError::Unavailable)?;
        let marketplace = marketplace_str(account.marketplace());
        let rows = client
            .query(
                SALES_SNAPSHOT_CANDIDATES_QUERY,
                &[
                    &account.account_id(),
                    &marketplace,
                    &range.utc_start,
                    &range.utc_end,
                ],
            )
            .await
            .map_err(|_| ReportingReadError::Unavailable)?;
        if rows.len() > MAX_SALES_SNAPSHOT_CANDIDATES {
            return Err(ReportingReadError::InvalidPublishedData);
        }
        let descriptors = rows
            .iter()
            .map(|row| {
                let cutoff = column(row, 4)?;
                published_descriptor(row, account, cutoff)
            })
            .collect::<Result<Vec<_>, _>>()?;
        let mut selection = select_sales_snapshots(query, descriptors)?;
        validate_selected_sales_fact_count(&selection.expected)?;
        if !selection.expected.is_empty() {
            let invalid = validate_sales_fact_rows(&client, account, &selection.expected).await?;
            exclude_invalid_sales_periods(&mut selection, &invalid);
        }
        let snapshot_ids = selection.expected.keys().copied().collect::<Vec<_>>();
        let (total_rows, rows) = if snapshot_ids.is_empty() {
            (0, Vec::new())
        } else {
            aggregate_sales_rows(&client, &snapshot_ids, query).await?
        };
        Ok(SalesAnalyticsResult {
            account_id: account.account_id().to_owned(),
            marketplace: account.marketplace().into(),
            date_from: query.date_from.to_string(),
            date_to: query.date_to.to_string(),
            state: selection.state,
            source: "published_postgresql_snapshots".to_owned(),
            group_by: query.group_by,
            sort_by: query.sort_by,
            direction: query.direction,
            limit: query.limit,
            offset: query.offset,
            total_rows,
            rows,
            coverage: selection.coverage,
        })
    }
}

pub(super) fn collection_status_item(
    row: &Row,
    account: &AccountScope,
) -> Result<CollectionStatusItem, ReportingReadError> {
    let snapshot_id = positive_i64(column(row, 0)?)?;
    validate_scope_columns(row, account, 1, 2)?;
    let source = parse_source(&column::<String>(row, 3)?)?;
    let cutoff: DateTime<Utc> = column(row, 4)?;
    let source_as_of: DateTime<Utc> = column(row, 5)?;
    let status = parse_collection_status(&column::<String>(row, 6)?)?;
    let pagination_complete: bool = column(row, 7)?;
    let row_count = nonnegative_i32(column(row, 8)?)?;
    let collector_version: String = column(row, 9)?;
    let started_at: DateTime<Utc> = column(row, 10)?;
    let finished_at: Option<DateTime<Utc>> = column(row, 11)?;
    let error_class: Option<String> = column(row, 12)?;
    let http_status = column::<Option<i16>>(row, 13)?
        .map(valid_http_status)
        .transpose()?;
    validate_collector_version(&collector_version)?;
    validate_collection_lifecycle(CollectionLifecycle {
        status,
        pagination_complete,
        cutoff,
        source_as_of,
        started_at,
        finished_at,
        error_class: error_class.as_deref(),
        http_status,
    })?;

    let last_cutoff: Option<DateTime<Utc>> = column(row, 14)?;
    let last_as_of: Option<DateTime<Utc>> = column(row, 15)?;
    let last_status: Option<String> = column(row, 16)?;
    let last_count: Option<i32> = column(row, 17)?;
    let last_published = published_checkpoint(PublishedCheckpointParts {
        current_cutoff: cutoff,
        cutoff: last_cutoff,
        source_as_of: last_as_of,
        status: last_status.as_deref(),
        row_count: last_count,
    })?;
    Ok(CollectionStatusItem {
        snapshot_id: format!("cs_{snapshot_id:016x}"),
        source: source.into(),
        cutoff_at: timestamp_string(cutoff),
        source_as_of: timestamp_string(source_as_of),
        status,
        pagination_complete,
        row_count,
        collector_version,
        started_at: timestamp_string(started_at),
        finished_at: finished_at.map(timestamp_string),
        error_class,
        http_status,
        last_published,
    })
}

fn published_descriptor(
    row: &Row,
    account: &AccountScope,
    expected_cutoff: DateTime<Utc>,
) -> Result<SnapshotDescriptor, ReportingReadError> {
    let snapshot_id: i64 = column(row, 0)?;
    validate_scope_columns(row, account, 1, 2)?;
    let source = parse_source(&column::<String>(row, 3)?)?;
    let cutoff: DateTime<Utc> = column(row, 4)?;
    let source_as_of: DateTime<Utc> = column(row, 5)?;
    let period_start: DateTime<Utc> = column(row, 6)?;
    let period_end: DateTime<Utc> = column(row, 7)?;
    let status = parse_snapshot_status(&column::<String>(row, 8)?)?;
    let pagination_complete: bool = column(row, 9)?;
    let row_count = u32::try_from(nonnegative_i32(column(row, 10)?)?)
        .map_err(|_| ReportingReadError::InvalidPublishedData)?;
    validate_descriptor_cutoff(cutoff, expected_cutoff)?;
    SnapshotDescriptor::new(
        snapshot_id,
        account.account_id().to_owned(),
        account.marketplace(),
        source,
        cutoff,
        source_as_of,
        period_start,
        period_end,
        row_count,
        pagination_complete,
        status,
    )
    .map_err(|_| ReportingReadError::InvalidPublishedData)
}

const COLLECTION_STATUS_QUERY: &str = "SELECT snapshot_id, account_id, marketplace, source, cutoff_at, source_as_of, \
            status, pagination_complete, row_count, collector_version, started_at, \
            finished_at, error_class, http_status, last_published_cutoff_at, \
            last_published_source_as_of, last_published_status, last_published_row_count \
     FROM daily_reporting.mcp_collection_status \
     WHERE account_id = $1 AND marketplace = $2 \
     ORDER BY cutoff_at DESC, source \
     LIMIT $3";

const PUBLISHED_SNAPSHOTS_QUERY: &str = "SELECT snapshot_id, account_id, marketplace, source, cutoff_at, source_as_of, \
            period_start, period_end, status, pagination_complete, row_count \
     FROM daily_reporting.mcp_published_source_snapshots \
     WHERE account_id = $1 AND marketplace = $2 AND cutoff_at = $3 AND source NOT IN ('seller_stocks','cluster_stocks','posting_movement') \
     ORDER BY source";

impl PostgresReportingRepository {
    pub(super) async fn metrics_history_impl(
        &self,
        account: &AccountScope,
        from: Option<NaiveDate>,
        to: Option<NaiveDate>,
        limit: u16,
    ) -> Result<MetricsHistoryResult, ReportingReadError> {
        validate_limit(limit, MAX_HISTORY_POINTS)?;
        let range = history_range(from, to)?;
        let marketplace = marketplace_str(account.marketplace());
        let client = self
            .client
            .acquire()
            .await
            .map_err(|_| ReportingReadError::Unavailable)?;
        let cutoff_rows = client
            .query(
                "SELECT cutoff_at \
                 FROM daily_reporting.mcp_published_source_snapshots \
                 WHERE account_id = $1 AND marketplace = $2 \
                   AND cutoff_at >= $3 AND cutoff_at < $4 AND source NOT IN ('seller_stocks','cluster_stocks','posting_movement') \
                 GROUP BY cutoff_at \
                 ORDER BY cutoff_at DESC \
                 LIMIT $5",
                &[
                    &account.account_id(),
                    &marketplace,
                    &range.utc_start,
                    &range.utc_end,
                    &i64::from(limit),
                ],
            )
            .await
            .map_err(|_| ReportingReadError::Unavailable)?;
        let cutoffs = cutoff_rows
            .iter()
            .map(|row| column(row, 0))
            .collect::<Result<Vec<DateTime<Utc>>, _>>()?;
        if cutoffs.is_empty() {
            return Ok(MetricsHistoryResult {
                account_id: account.account_id().to_owned(),
                marketplace: account.marketplace().into(),
                date_from: range.from.to_string(),
                date_to: range.to.to_string(),
                points: Vec::new(),
            });
        }

        let snapshot_rows = client
            .query(
                "SELECT snapshot_id, account_id, marketplace, source, cutoff_at, source_as_of, \
                        period_start, period_end, status, pagination_complete, row_count \
                 FROM daily_reporting.mcp_published_source_snapshots \
                 WHERE account_id = $1 AND marketplace = $2 \
                   AND cutoff_at = ANY($3::timestamptz[]) AND source NOT IN ('seller_stocks','cluster_stocks','posting_movement') \
                 ORDER BY cutoff_at, source",
                &[&account.account_id(), &marketplace, &cutoffs],
            )
            .await
            .map_err(|_| ReportingReadError::Unavailable)?;
        let mut by_cutoff = BTreeMap::<DateTime<Utc>, Vec<SnapshotDescriptor>>::new();
        for row in snapshot_rows {
            let cutoff: DateTime<Utc> = column(&row, 4)?;
            let descriptor = published_descriptor(&row, account, cutoff)?;
            by_cutoff.entry(cutoff).or_default().push(descriptor);
        }
        let expected = by_cutoff
            .values()
            .flatten()
            .map(|descriptor| (descriptor.snapshot_id(), descriptor.clone()))
            .collect::<BTreeMap<_, _>>();
        let kpis = load_history_kpis(&client, &expected).await?;
        std::mem::drop(client);

        let mut points = Vec::with_capacity(cutoffs.len());
        for cutoff in cutoffs.into_iter().rev() {
            let descriptors = by_cutoff.remove(&cutoff).unwrap_or_default();
            let state = state_for_descriptors(account, &descriptors)?;
            let summary = kpis.get(&cutoff).cloned();
            points.push(MetricsHistoryPoint {
                cutoff_at: timestamp_string(cutoff),
                state,
                kpis: summary.map(Into::into),
            });
        }
        Ok(MetricsHistoryResult {
            account_id: account.account_id().to_owned(),
            marketplace: account.marketplace().into(),
            date_from: range.from.to_string(),
            date_to: range.to.to_string(),
            points,
        })
    }

    fn actions_for_dataset(
        &self,
        dataset: &ReportDataset,
    ) -> Result<Vec<super::ManagerAction>, ReportingReadError> {
        let inputs = rule_inputs(dataset, &self.rules)
            .map_err(|_| ReportingReadError::InvalidPublishedData)?;
        Ok(priority_problems(&inputs, true)
            .map_err(|_| ReportingReadError::InvalidPublishedData)?
            .into_iter()
            .map(Into::into)
            .collect())
    }

    pub(super) async fn morning_snapshot_impl(
        &self,
        account: &AccountScope,
        day: NaiveDate,
        with_actions: bool,
    ) -> Result<super::MorningSnapshot, ReportingReadError> {
        use crate::{ReportKey, ReportKind, preview::validate_manifest_period, report_cutoff};

        let key = ReportKey {
            local_date: day.succ_opt().ok_or(ReportingReadError::InvalidRequest)?,
            kind: ReportKind::Morning,
            recipient_id: account.account_id().to_owned(),
            report_version: 1,
        };
        let cutoff = report_cutoff(&key).map_err(|_| ReportingReadError::InvalidRequest)?;
        let descriptors = self.load_descriptors(account, cutoff).await?;
        let completeness = completeness_from_descriptors(account, cutoff, &descriptors)?;
        let mut result = super::MorningSnapshot {
            completeness,
            kpis: None,
            actions: vec![],
        };
        if result.completeness.state != DataState::Complete
            || !result.completeness.recommendations_allowed
        {
            return Ok(result);
        }
        let manifest = FrozenSnapshotManifest::new(cutoff, vec![account.clone()], descriptors)
            .map_err(|_| ReportingReadError::InvalidPublishedData)?;
        validate_manifest_period(&key, cutoff, &manifest)
            .map_err(|_| ReportingReadError::InvalidPublishedData)?;
        let facts = self.load_report_facts(&manifest).await?;
        let dataset = ReportDataset::from_published(&manifest, facts)
            .map_err(|_| ReportingReadError::InvalidPublishedData)?;
        if with_actions {
            result.actions = self.actions_for_dataset(&dataset)?;
        }
        result.kpis = Some(dataset.kpis.into());
        Ok(result)
    }

    pub(super) async fn manager_actions_impl(
        &self,
        account: &AccountScope,
        requested_cutoff: Option<DateTime<Utc>>,
    ) -> Result<ManagerActionsResult, ReportingReadError> {
        let Some(cutoff) = self.resolve_cutoff(account, requested_cutoff).await? else {
            return Ok(unavailable_actions(account));
        };
        let descriptors = self.load_descriptors(account, cutoff).await?;
        if descriptors.is_empty() {
            return Ok(ManagerActionsResult {
                account_id: account.account_id().to_owned(),
                marketplace: account.marketplace().into(),
                cutoff_at: Some(timestamp_string(cutoff)),
                state: DataState::Unavailable,
                recommendations_allowed: false,
                actions: Vec::new(),
            });
        }
        let manifest = FrozenSnapshotManifest::new(cutoff, vec![account.clone()], descriptors)
            .map_err(|_| ReportingReadError::InvalidPublishedData)?;
        let state = state_from_quality(manifest.quality());
        if !manifest.recommendations_allowed() {
            return Ok(ManagerActionsResult {
                account_id: account.account_id().to_owned(),
                marketplace: account.marketplace().into(),
                cutoff_at: Some(timestamp_string(cutoff)),
                state,
                recommendations_allowed: false,
                actions: Vec::new(),
            });
        }
        let facts = self.load_report_facts(&manifest).await?;
        let dataset = ReportDataset::from_published(&manifest, facts)
            .map_err(|_| ReportingReadError::InvalidPublishedData)?;
        let actions = self.actions_for_dataset(&dataset)?;
        Ok(ManagerActionsResult {
            account_id: account.account_id().to_owned(),
            marketplace: account.marketplace().into(),
            cutoff_at: Some(timestamp_string(cutoff)),
            state,
            recommendations_allowed: true,
            actions,
        })
    }

    pub(super) async fn ready_reports_impl(
        &self,
        limit: u16,
    ) -> Result<ReadyReportsResult, ReportingReadError> {
        validate_limit(limit, MAX_READY_REPORTS)?;
        let client = self
            .client
            .acquire()
            .await
            .map_err(|_| ReportingReadError::Unavailable)?;
        let rows = client
            .query(
                "SELECT batch_id, recipient_id, report_version, local_date, report_kind, \
                        scheduled_for, deadline_at, status, delayed, created_at, updated_at, sent_at \
                 FROM daily_reporting.mcp_ready_reports \
                 ORDER BY local_date DESC, scheduled_for DESC, batch_id DESC \
                 LIMIT $1",
                &[&i64::from(limit)],
            )
            .await
            .map_err(|_| ReportingReadError::Unavailable)?;
        let reports = rows
            .iter()
            .map(ready_report_item)
            .collect::<Result<Vec<_>, _>>()?;
        Ok(ReadyReportsResult { reports })
    }

    async fn load_report_facts(
        &self,
        manifest: &FrozenSnapshotManifest,
    ) -> Result<PublishedReportFacts, ReportingReadError> {
        let expected_rows = manifest
            .snapshots()
            .iter()
            .try_fold(0usize, |total, snapshot| {
                total.checked_add(snapshot.row_count() as usize)
            })
            .ok_or(ReportingReadError::InvalidPublishedData)?;
        validate_expected_fact_rows(expected_rows)?;
        let expected = manifest
            .snapshots()
            .iter()
            .map(|descriptor| (descriptor.snapshot_id(), descriptor.clone()))
            .collect::<BTreeMap<_, _>>();
        let snapshot_ids = expected.keys().copied().collect::<Vec<_>>();
        let client = self
            .client
            .acquire()
            .await
            .map_err(|_| ReportingReadError::Unavailable)?;
        let sales = query_sales_facts(&client, &snapshot_ids, &expected).await?;
        let advertising = query_advertising_facts(&client, &snapshot_ids, &expected).await?;
        let advertising_expenses =
            query_advertising_expense_facts(&client, &snapshot_ids, &expected).await?;
        let finance = query_finance_facts(&client, &snapshot_ids, &expected).await?;
        let stocks = query_stock_facts(&client, &snapshot_ids, &expected).await?;
        let prices = query_price_facts(&client, &snapshot_ids, &expected).await?;
        Ok(PublishedReportFacts {
            sales,
            advertising,
            advertising_expenses,
            finance,
            stocks,
            prices,
        })
    }
}
