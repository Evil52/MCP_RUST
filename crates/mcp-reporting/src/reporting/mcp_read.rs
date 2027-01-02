#![expect(
    clippy::significant_drop_tightening,
    reason = "query rows borrow data associated with the supervised PostgreSQL session"
)]

//! Least-privilege read projection for deterministic daily-report data.
//!
//! The main MCP process may connect only as `position_reader`. It reads the
//! deliberately curated `daily_reporting.mcp_*` views and never receives a
//! table, outbox, recipient, provider or artifact capability. All calculated
//! values are rebuilt from immutable published facts with the same Rust KPI
//! and rule code used by server-generated reports.

use super::rules::ReportRules;
mod contract;
mod postgres;
use contract::CONTRACT_PROBES;
mod finance_ledger;
mod repository;
/// A single, exact morning publication. KPI and actions share one frozen manifest.
pub struct MorningSnapshot {
    pub completeness: DataCompletenessResult,
    pub kpis: Option<KpiValues>,
    pub actions: Vec<ManagerAction>,
}
pub use repository::ReportingReadRepository;
use repository::validate_reader_database;
mod wb_report;
pub use finance_ledger::{
    FinancialLedgerAmount, FinancialLedgerProvenance, FinancialLedgerRow, WbFinancialLedgerQuery,
    WbFinancialLedgerResult,
};
pub use wb_report::{
    WbOfficialReportProvenance, WbReportColumnComparison, WbReportComparison,
    WbReportComparisonStatus, WbReportReconciliationQuery, WbReportReconciliationResult,
};

mod model;
pub use model::{
    ActionSeverity, CollectionState, CollectionStatusItem, CollectionStatusResult,
    DataCompletenessResult, DataQuality, DataState, KpiValues, ManagerAction, ManagerActionKind,
    ManagerActionsResult, MetricsHistoryPoint, MetricsHistoryResult, PublishedCheckpoint,
    ReadyReportItem, ReadyReportKind, ReadyReportState, ReadyReportsResult, ReportingMarketplace,
    ReportingSource, SalesAnalyticsDirection, SalesAnalyticsGroup, SalesAnalyticsQuery,
    SalesAnalyticsResult, SalesAnalyticsRow, SalesAnalyticsSort, SalesDateCoverage,
    SalesDateCoverageState, SourceCompleteness, WeeklyMarketplaceRankingResult,
    WeeklyRankingCoverageGap, WeeklyRankingEntry,
};
mod sales;
use sales::{
    SALES_SNAPSHOT_CANDIDATES_QUERY, aggregate_sales_rows, exclude_invalid_sales_periods,
    select_sales_snapshots, validate_sales_fact_rows, validate_selected_sales_fact_count,
    validate_weekly_ranking_result,
};
mod facts;
use facts::{
    load_history_kpis, query_advertising_expense_facts, query_advertising_facts,
    query_finance_facts, query_price_facts, query_sales_facts, query_stock_facts,
};
mod decode;
use decode::{
    column, marketplace_str, nonnegative_i32, nonnegative_i64, nonnegative_optional_i32,
    nonnegative_optional_i64, parse_collection_status, parse_finance_category, parse_marketplace,
    parse_published_collection_status, parse_report_kind, parse_report_state,
    parse_snapshot_status, parse_source, positive_i32, positive_i64, timestamp_string,
    valid_error_class, valid_http_status, valid_identifier, valid_warehouse_id,
    validate_collector_version, validate_currency, validate_scope_columns,
};

mod source_snapshot;
pub use source_snapshot::{SourceSnapshotCoverage, SourceSnapshotQuery, SourceSnapshotResult};

use std::{
    collections::{BTreeMap, BTreeSet},
    fmt,
    future::Future,
    pin::Pin,
    str::FromStr,
    sync::Arc,
};

use anyhow::{Result as AnyResult, anyhow};
use chrono::{DateTime, Duration, NaiveDate, NaiveTime, TimeZone, Utc};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use tokio_postgres::{Client, Config, Row, types::FromSql};

use crate::postgres::SupervisedPool;

use super::{
    dataset::ReportDataset,
    kpi::{AdvertisingMetricInput, KpiSummary, SalesMetricInput, calculate_kpis},
    postgres_collector::FinanceCategory,
    postgres_snapshot::{
        PublishedAdvertisingExpenseFact, PublishedAdvertisingFact, PublishedFinanceFact,
        PublishedPriceFact, PublishedReportFacts, PublishedSalesFact, PublishedStockFact,
    },
    preview::rule_inputs,
    rules::{PriorityProblem, ProblemKind, Severity, priority_problems},
    snapshot::{
        AccountScope, FrozenSnapshotManifest, Marketplace, SnapshotDescriptor, SnapshotQuality,
        SnapshotSource, SnapshotStatus,
    },
};

const READER_COMPONENT: &str = "mcp-ozon-reporting-reader";
/// Concurrent reporting sessions; the `position_reader` role allows 16 in total
/// across the analytics servers and the Ozon Control position reader.
const READER_SESSIONS: std::num::NonZeroUsize = std::num::NonZeroUsize::new(4).unwrap();
const MAX_STATUS_ROWS: u16 = 50;
const MAX_HISTORY_POINTS: u16 = 100;
const MAX_READY_REPORTS: u16 = 100;
const MAX_HISTORY_DAYS: i64 = 366;
pub const MAX_SALES_ANALYTICS_DAYS: i64 = 31;
pub const MAX_SALES_ANALYTICS_ROWS: u16 = 1_000;
pub const MAX_SALES_ANALYTICS_OFFSET: u32 = 100_000;
const MAX_SALES_ANALYTICS_FACT_ROWS: u64 = 250_000;
const MAX_SALES_SNAPSHOT_CANDIDATES: usize = 63;
const WEEKLY_RANKING_DAYS: i64 = 7;
const MAX_WEEKLY_RANKING_ACCOUNTS: usize = 100;
const MAX_FACT_ROWS: usize = 25_000;
const UTC_03_00: NaiveTime = NaiveTime::from_hms_opt(3, 0, 0).unwrap();
const UTC_09_00: NaiveTime = NaiveTime::from_hms_opt(9, 0, 0).unwrap();
const UTC_12_00: NaiveTime = NaiveTime::from_hms_opt(12, 0, 0).unwrap();
const UTC_18_00: NaiveTime = NaiveTime::from_hms_opt(18, 0, 0).unwrap();

pub type ReportingReadFuture<'a, T> =
    Pin<Box<dyn Future<Output = Result<T, ReportingReadError>> + Send + 'a>>;

/// Sanitized runtime failures safe to expose through an MCP tool result.
#[derive(Debug, thiserror::Error, Clone, Copy, PartialEq, Eq)]
pub enum ReportingReadError {
    #[error("reporting history is disabled")]
    Disabled,
    #[error("reporting read request is invalid")]
    InvalidRequest,
    #[error("reporting history is temporarily unavailable")]
    Unavailable,
    #[error("published reporting data failed validation")]
    InvalidPublishedData,
}

/// Cloneable service handle installed in every MCP server instance.
#[derive(Clone)]
pub struct ReportingReader {
    repository: Arc<dyn ReportingReadRepository>,
}

impl fmt::Debug for ReportingReader {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("ReportingReader")
            .field("enabled", &self.repository.enabled())
            .finish_non_exhaustive()
    }
}

impl ReportingReader {
    /// Constructs the shipped no-database mode.
    #[must_use]
    pub fn disabled() -> Self {
        Self::from_repository(Arc::new(DisabledReportingRepository))
    }

    /// Connects only when an explicit restricted-reader URL is configured.
    ///
    /// An absent URL is the intentional disabled mode. A present but malformed,
    /// over-privileged, unreachable or outdated database fails startup.
    pub async fn connect_optional(database_url: Option<&str>) -> AnyResult<Self> {
        Self::connect_with_rules(database_url, ReportRules::default()).await
    }

    pub async fn connect_with_rules(
        database_url: Option<&str>,
        rules: ReportRules,
    ) -> AnyResult<Self> {
        let Some(database_url) = database_url else {
            return Ok(Self::disabled());
        };
        let mut config = Config::from_str(database_url)
            .map_err(|_| anyhow!("reporting reader database configuration is invalid"))?;
        validate_reader_database(&config)
            .map_err(|_| anyhow!("reporting reader database configuration is invalid"))?;
        crate::postgres::harden(&mut config, READER_COMPONENT);
        let repository = PostgresReportingRepository::connect(&config, rules)
            .await
            .map_err(|_| anyhow!("reporting reader database contract is unavailable"))?;
        Ok(Self::from_repository(Arc::new(repository)))
    }

    /// Injects a fake repository without weakening the production constructor.
    pub fn from_repository(repository: Arc<dyn ReportingReadRepository>) -> Self {
        Self { repository }
    }

    #[must_use]
    pub fn is_enabled(&self) -> bool {
        self.repository.enabled()
    }

    /// Revalidates a configured repository's schema, query and role contracts.
    pub async fn probe(&self) -> Result<(), ReportingReadError> {
        self.repository.probe().await
    }

    pub async fn collection_status(
        &self,
        account: &AccountScope,
        limit: u16,
    ) -> Result<CollectionStatusResult, ReportingReadError> {
        validate_limit(limit, MAX_STATUS_ROWS)?;
        self.repository.collection_status(account, limit).await
    }

    pub async fn data_completeness(
        &self,
        account: &AccountScope,
        cutoff: Option<DateTime<Utc>>,
    ) -> Result<DataCompletenessResult, ReportingReadError> {
        self.repository.data_completeness(account, cutoff).await
    }

    pub async fn morning_snapshot(
        &self,
        account: &AccountScope,
        day: NaiveDate,
        with_actions: bool,
    ) -> Result<MorningSnapshot, ReportingReadError> {
        self.repository
            .morning_snapshot(account, day, with_actions)
            .await
    }

    pub async fn metrics_history(
        &self,
        account: &AccountScope,
        from: Option<NaiveDate>,
        to: Option<NaiveDate>,
        limit: u16,
    ) -> Result<MetricsHistoryResult, ReportingReadError> {
        validate_limit(limit, MAX_HISTORY_POINTS)?;
        self.repository
            .metrics_history(account, from, to, limit)
            .await
    }

    pub async fn sales_analytics(
        &self,
        account: &AccountScope,
        query: SalesAnalyticsQuery,
    ) -> Result<SalesAnalyticsResult, ReportingReadError> {
        validate_sales_analytics_query(query)?;
        self.repository.sales_analytics(account, query).await
    }

    /// Builds one cross-marketplace ranking exclusively from published
    /// PostgreSQL sales snapshots. A ranking is withheld unless every account
    /// has complete coverage for every day of the same seven-day period.
    pub async fn weekly_marketplace_ranking(
        &self,
        accounts: &[AccountScope],
        date_from: NaiveDate,
        date_to: NaiveDate,
    ) -> Result<WeeklyMarketplaceRankingResult, ReportingReadError> {
        if accounts.is_empty()
            || accounts.len() > MAX_WEEKLY_RANKING_ACCOUNTS
            || date_to.signed_duration_since(date_from).num_days() + 1 != WEEKLY_RANKING_DAYS
        {
            return Err(ReportingReadError::InvalidRequest);
        }
        let mut identities = BTreeSet::new();
        if accounts.iter().any(|account| {
            !identities.insert((account.account_id().to_owned(), account.marketplace()))
        }) {
            return Err(ReportingReadError::InvalidRequest);
        }

        let mut complete = Vec::with_capacity(accounts.len());
        let mut missing = Vec::new();
        for account in accounts {
            let result = self
                .sales_analytics(
                    account,
                    SalesAnalyticsQuery {
                        date_from,
                        date_to,
                        group_by: SalesAnalyticsGroup::Day,
                        sort_by: SalesAnalyticsSort::Dimension,
                        direction: SalesAnalyticsDirection::Asc,
                        limit: u16::try_from(WEEKLY_RANKING_DAYS)
                            .map_err(|_| ReportingReadError::InvalidRequest)?,
                        offset: 0,
                    },
                )
                .await?;
            validate_weekly_ranking_result(account, date_from, date_to, &result)?;
            let incomplete_dates = result
                .coverage
                .iter()
                .filter(|date| date.state != SalesDateCoverageState::Complete || !date.served)
                .cloned()
                .collect::<Vec<_>>();
            let complete_coverage = result.state == DataState::Complete
                && result.coverage.len()
                    == usize::try_from(WEEKLY_RANKING_DAYS)
                        .map_err(|_| ReportingReadError::InvalidRequest)?
                && incomplete_dates.is_empty();
            if !complete_coverage {
                missing.push(WeeklyRankingCoverageGap {
                    account_id: result.account_id,
                    marketplace: result.marketplace,
                    dates: incomplete_dates,
                });
                continue;
            }
            let (ordered_units, operational_gmv_minor) = result
                .rows
                .iter()
                .try_fold((0_u64, 0_u64), |(units, gmv), row| {
                    Some((
                        units.checked_add(row.ordered_units)?,
                        gmv.checked_add(row.operational_gmv_minor)?,
                    ))
                })
                .ok_or(ReportingReadError::InvalidPublishedData)?;
            complete.push(WeeklyRankingEntry {
                rank: 0,
                account_id: result.account_id,
                marketplace: result.marketplace,
                ordered_units,
                operational_gmv_minor,
                currency: "RUB".to_owned(),
            });
        }

        let expected_accounts =
            u16::try_from(accounts.len()).map_err(|_| ReportingReadError::InvalidRequest)?;
        let complete_accounts =
            u16::try_from(complete.len()).map_err(|_| ReportingReadError::InvalidPublishedData)?;
        let state = if complete_accounts == expected_accounts {
            DataState::Complete
        } else if complete_accounts == 0 {
            DataState::Unavailable
        } else {
            DataState::Partial
        };
        if state != DataState::Complete {
            return Ok(WeeklyMarketplaceRankingResult {
                date_from: date_from.to_string(),
                date_to: date_to.to_string(),
                state,
                source: "published_postgresql_snapshots".to_owned(),
                expected_accounts,
                complete_accounts,
                missing,
                ranking: Vec::new(),
                leader: None,
                outsider: None,
            });
        }

        complete.sort_by(|left, right| {
            right
                .operational_gmv_minor
                .cmp(&left.operational_gmv_minor)
                .then_with(|| right.ordered_units.cmp(&left.ordered_units))
                .then_with(|| left.account_id.cmp(&right.account_id))
        });
        for (index, entry) in complete.iter_mut().enumerate() {
            entry.rank =
                u16::try_from(index + 1).map_err(|_| ReportingReadError::InvalidPublishedData)?;
        }
        Ok(WeeklyMarketplaceRankingResult {
            date_from: date_from.to_string(),
            date_to: date_to.to_string(),
            state,
            source: "published_postgresql_snapshots".to_owned(),
            expected_accounts,
            complete_accounts,
            missing,
            leader: complete.first().cloned(),
            outsider: complete.last().cloned(),
            ranking: complete,
        })
    }

    pub async fn manager_actions(
        &self,
        account: &AccountScope,
        cutoff: Option<DateTime<Utc>>,
    ) -> Result<ManagerActionsResult, ReportingReadError> {
        self.repository.manager_actions(account, cutoff).await
    }

    pub async fn ready_reports(
        &self,
        limit: u16,
    ) -> Result<ReadyReportsResult, ReportingReadError> {
        validate_limit(limit, MAX_READY_REPORTS)?;
        self.repository.ready_reports(limit).await
    }
}

#[derive(Debug)]
struct DisabledReportingRepository;

impl ReportingReadRepository for DisabledReportingRepository {
    fn enabled(&self) -> bool {
        false
    }

    fn collection_status<'a>(
        &'a self,
        _account: &'a AccountScope,
        _limit: u16,
    ) -> ReportingReadFuture<'a, CollectionStatusResult> {
        disabled()
    }

    fn data_completeness<'a>(
        &'a self,
        _account: &'a AccountScope,
        _cutoff: Option<DateTime<Utc>>,
    ) -> ReportingReadFuture<'a, DataCompletenessResult> {
        disabled()
    }

    fn metrics_history<'a>(
        &'a self,
        _account: &'a AccountScope,
        _from: Option<NaiveDate>,
        _to: Option<NaiveDate>,
        _limit: u16,
    ) -> ReportingReadFuture<'a, MetricsHistoryResult> {
        disabled()
    }

    fn sales_analytics<'a>(
        &'a self,
        _account: &'a AccountScope,
        _query: SalesAnalyticsQuery,
    ) -> ReportingReadFuture<'a, SalesAnalyticsResult> {
        disabled()
    }

    fn manager_actions<'a>(
        &'a self,
        _account: &'a AccountScope,
        _cutoff: Option<DateTime<Utc>>,
    ) -> ReportingReadFuture<'a, ManagerActionsResult> {
        disabled()
    }

    fn ready_reports(&self, _limit: u16) -> ReportingReadFuture<'_, ReadyReportsResult> {
        disabled()
    }
}

fn disabled<T>() -> ReportingReadFuture<'static, T> {
    Box::pin(async { Err(ReportingReadError::Disabled) })
}

fn validate_limit(limit: u16, maximum: u16) -> Result<(), ReportingReadError> {
    (limit > 0 && limit <= maximum)
        .then_some(())
        .ok_or(ReportingReadError::InvalidRequest)
}

fn validate_sales_analytics_query(query: SalesAnalyticsQuery) -> Result<(), ReportingReadError> {
    let inclusive_days = query
        .date_to
        .signed_duration_since(query.date_from)
        .num_days()
        + 1;
    if !(1..=MAX_SALES_ANALYTICS_DAYS).contains(&inclusive_days)
        || !(1..=MAX_SALES_ANALYTICS_ROWS).contains(&query.limit)
        || query.offset > MAX_SALES_ANALYTICS_OFFSET
    {
        Err(ReportingReadError::InvalidRequest)
    } else {
        Ok(())
    }
}

fn validate_runtime_contract(valid: bool) -> Result<(), ReportingReadError> {
    valid.then_some(()).ok_or(ReportingReadError::Unavailable)
}

struct PostgresReportingRepository {
    client: SupervisedPool,
    rules: ReportRules,
}

struct SalesSnapshotSelection {
    state: DataState,
    coverage: Vec<SalesDateCoverage>,
    expected: BTreeMap<i64, (NaiveDate, SnapshotDescriptor)>,
}

#[derive(Debug, Clone, Copy)]
struct HistoryRange {
    from: NaiveDate,
    to: NaiveDate,
    utc_start: DateTime<Utc>,
    utc_end: DateTime<Utc>,
}

#[derive(Debug, Clone, Copy)]
struct CollectionLifecycle<'a> {
    status: CollectionState,
    pagination_complete: bool,
    cutoff: DateTime<Utc>,
    source_as_of: DateTime<Utc>,
    started_at: DateTime<Utc>,
    finished_at: Option<DateTime<Utc>>,
    error_class: Option<&'a str>,
    http_status: Option<u16>,
}

fn validate_collection_lifecycle(
    lifecycle: CollectionLifecycle<'_>,
) -> Result<(), ReportingReadError> {
    if lifecycle.source_as_of > lifecycle.cutoff + Duration::hours(24)
        || lifecycle.started_at > lifecycle.cutoff + Duration::hours(24)
        || lifecycle
            .finished_at
            .is_some_and(|finished| finished < lifecycle.started_at)
    {
        return Err(ReportingReadError::InvalidPublishedData);
    }
    let state_valid = match lifecycle.status {
        CollectionState::Running => {
            lifecycle.finished_at.is_none()
                && lifecycle.error_class.is_none()
                && lifecycle.http_status.is_none()
        }
        CollectionState::Succeeded => {
            lifecycle.finished_at.is_some()
                && lifecycle.error_class.is_none()
                && lifecycle.http_status.is_none()
                && lifecycle.pagination_complete
        }
        CollectionState::Partial => {
            lifecycle.finished_at.is_some()
                && lifecycle.error_class.is_none()
                && lifecycle.http_status.is_none()
        }
        CollectionState::Failed => {
            lifecycle.finished_at.is_some() && lifecycle.error_class.is_some()
        }
    };
    if state_valid && lifecycle.error_class.is_none_or(valid_error_class) {
        Ok(())
    } else {
        Err(ReportingReadError::InvalidPublishedData)
    }
}

#[derive(Debug, Clone, Copy)]
struct PublishedCheckpointParts<'a> {
    current_cutoff: DateTime<Utc>,
    cutoff: Option<DateTime<Utc>>,
    source_as_of: Option<DateTime<Utc>>,
    status: Option<&'a str>,
    row_count: Option<i32>,
}

fn published_checkpoint(
    parts: PublishedCheckpointParts<'_>,
) -> Result<Option<PublishedCheckpoint>, ReportingReadError> {
    match (
        parts.cutoff,
        parts.source_as_of,
        parts.status,
        parts.row_count,
    ) {
        (None, None, None, None) => Ok(None),
        (Some(cutoff), Some(source_as_of), Some(status), Some(row_count)) => {
            if cutoff > parts.current_cutoff || source_as_of > cutoff + Duration::hours(24) {
                return Err(ReportingReadError::InvalidPublishedData);
            }
            Ok(Some(PublishedCheckpoint {
                cutoff_at: timestamp_string(cutoff),
                source_as_of: timestamp_string(source_as_of),
                status: parse_published_collection_status(status)?,
                row_count: nonnegative_i32(row_count)?,
            }))
        }
        _ => Err(ReportingReadError::InvalidPublishedData),
    }
}

fn history_range(
    requested_from: Option<NaiveDate>,
    requested_to: Option<NaiveDate>,
) -> Result<HistoryRange, ReportingReadError> {
    let offset = super::yekaterinburg_offset();
    let today = Utc::now().with_timezone(&offset).date_naive();
    let to = requested_to.unwrap_or(today);
    let from = requested_from.unwrap_or_else(|| to - Duration::days(29));
    let inclusive_days = to.signed_duration_since(from).num_days() + 1;
    if !(1..=MAX_HISTORY_DAYS).contains(&inclusive_days) {
        return Err(ReportingReadError::InvalidRequest);
    }
    let next_day = to.succ_opt().ok_or(ReportingReadError::InvalidRequest)?;
    let local_start = from
        .and_hms_opt(0, 0, 0)
        .ok_or(ReportingReadError::InvalidRequest)?;
    let local_end = next_day
        .and_hms_opt(0, 0, 0)
        .ok_or(ReportingReadError::InvalidRequest)?;
    let utc_start = offset
        .from_local_datetime(&local_start)
        .single()
        .ok_or(ReportingReadError::InvalidRequest)?
        .with_timezone(&Utc);
    let utc_end = offset
        .from_local_datetime(&local_end)
        .single()
        .ok_or(ReportingReadError::InvalidRequest)?
        .with_timezone(&Utc);
    Ok(HistoryRange {
        from,
        to,
        utc_start,
        utc_end,
    })
}

fn validate_descriptor_cutoff(
    actual: DateTime<Utc>,
    expected: DateTime<Utc>,
) -> Result<(), ReportingReadError> {
    (actual == expected)
        .then_some(())
        .ok_or(ReportingReadError::InvalidPublishedData)
}

fn completeness_from_descriptors(
    account: &AccountScope,
    cutoff: DateTime<Utc>,
    descriptors: &[SnapshotDescriptor],
) -> Result<DataCompletenessResult, ReportingReadError> {
    if descriptors.is_empty() {
        let mut result = unavailable_completeness(account);
        result.cutoff_at = Some(timestamp_string(cutoff));
        return Ok(result);
    }
    let required = SnapshotSource::required_for(account.marketplace());
    let mut by_source = BTreeMap::new();
    for descriptor in descriptors {
        if descriptor.account_id() != account.account_id()
            || descriptor.marketplace() != account.marketplace()
            || descriptor.cutoff_at() != cutoff
            || !required.contains(&descriptor.source())
            || by_source.insert(descriptor.source(), descriptor).is_some()
        {
            return Err(ReportingReadError::InvalidPublishedData);
        }
    }
    let manifest = if by_source.len() == required.len() {
        Some(
            FrozenSnapshotManifest::new(cutoff, vec![account.clone()], descriptors.to_vec())
                .map_err(|_| ReportingReadError::InvalidPublishedData)?,
        )
    } else {
        None
    };
    let state = manifest.as_ref().map_or(DataState::Partial, |value| {
        state_from_quality(value.quality())
    });
    let recommendations_allowed = manifest
        .as_ref()
        .is_some_and(FrozenSnapshotManifest::recommendations_allowed);
    let sources = required
        .iter()
        .map(|source| {
            let descriptor = by_source.get(source).copied();
            SourceCompleteness {
                source: (*source).into(),
                available: descriptor.is_some(),
                status: descriptor.map(|value| value.status().into()),
                quality: descriptor.map(|value| value.quality().into()),
                pagination_complete: descriptor.map(SnapshotDescriptor::pagination_complete),
                row_count: descriptor.map(|value| u64::from(value.row_count())),
                source_as_of: descriptor.map(|value| timestamp_string(value.source_as_of())),
            }
        })
        .collect();
    Ok(DataCompletenessResult {
        account_id: account.account_id().to_owned(),
        marketplace: account.marketplace().into(),
        cutoff_at: Some(timestamp_string(cutoff)),
        state,
        recommendations_allowed,
        sources,
    })
}

fn unavailable_completeness(account: &AccountScope) -> DataCompletenessResult {
    DataCompletenessResult {
        account_id: account.account_id().to_owned(),
        marketplace: account.marketplace().into(),
        cutoff_at: None,
        state: DataState::Unavailable,
        recommendations_allowed: false,
        sources: SnapshotSource::required_for(account.marketplace())
            .iter()
            .map(|source| SourceCompleteness {
                source: (*source).into(),
                available: false,
                status: None,
                quality: None,
                pagination_complete: None,
                row_count: None,
                source_as_of: None,
            })
            .collect(),
    }
}

fn unavailable_actions(account: &AccountScope) -> ManagerActionsResult {
    ManagerActionsResult {
        account_id: account.account_id().to_owned(),
        marketplace: account.marketplace().into(),
        cutoff_at: None,
        state: DataState::Unavailable,
        recommendations_allowed: false,
        actions: Vec::new(),
    }
}

fn state_for_descriptors(
    account: &AccountScope,
    descriptors: &[SnapshotDescriptor],
) -> Result<DataState, ReportingReadError> {
    if descriptors.is_empty() {
        return Ok(DataState::Unavailable);
    }
    let required = SnapshotSource::required_for(account.marketplace());
    let seen = descriptors
        .iter()
        .map(SnapshotDescriptor::source)
        .collect::<BTreeSet<_>>();
    if descriptors.iter().any(|descriptor| {
        descriptor.account_id() != account.account_id()
            || descriptor.marketplace() != account.marketplace()
            || !required.contains(&descriptor.source())
    }) || seen.len() != descriptors.len()
    {
        return Err(ReportingReadError::InvalidPublishedData);
    }
    if seen.len() != required.len() {
        return Ok(DataState::Partial);
    }
    let quality = descriptors
        .iter()
        .map(SnapshotDescriptor::quality)
        .max()
        .unwrap_or(SnapshotQuality::Critical);
    Ok(state_from_quality(quality))
}

fn state_from_quality(quality: SnapshotQuality) -> DataState {
    if quality == SnapshotQuality::Complete {
        DataState::Complete
    } else {
        DataState::Partial
    }
}

fn validate_expected_fact_rows(rows: usize) -> Result<(), ReportingReadError> {
    (rows <= MAX_FACT_ROWS)
        .then_some(())
        .ok_or(ReportingReadError::InvalidRequest)
}

const fn metric_fact_count(
    source: SnapshotSource,
    sales_count: usize,
    advertising_count: usize,
) -> Result<usize, ReportingReadError> {
    match source {
        SnapshotSource::Sales => Ok(sales_count),
        SnapshotSource::Advertising => Ok(advertising_count),
        _ => Err(ReportingReadError::InvalidPublishedData),
    }
}

fn validate_snapshot_fact_count(actual: usize, expected: u32) -> Result<(), ReportingReadError> {
    (actual == expected as usize)
        .then_some(())
        .ok_or(ReportingReadError::InvalidPublishedData)
}

type MetricSourceIds = BTreeMap<DateTime<Utc>, (Option<i64>, Option<i64>)>;

fn insert_metric_source_id(
    source_ids: &mut MetricSourceIds,
    descriptor: &SnapshotDescriptor,
) -> Result<(), ReportingReadError> {
    let entry = source_ids.entry(descriptor.cutoff_at()).or_default();
    let slot = match descriptor.source() {
        SnapshotSource::Sales => &mut entry.0,
        SnapshotSource::Advertising => &mut entry.1,
        _ => return Err(ReportingReadError::InvalidPublishedData),
    };
    if slot.replace(descriptor.snapshot_id()).is_some() {
        Err(ReportingReadError::InvalidPublishedData)
    } else {
        Ok(())
    }
}

fn complete_metric_pair(pair: (Option<i64>, Option<i64>)) -> Option<(i64, i64)> {
    pair.0.zip(pair.1)
}

fn ready_report_item(row: &Row) -> Result<ReadyReportItem, ReportingReadError> {
    let batch_id = positive_i64(column(row, 0)?)?;
    let recipient_id: String = column(row, 1)?;
    validate_recipient_id(&recipient_id)?;
    let report_version = positive_i32(column(row, 2)?)?;
    let report_version =
        u32::try_from(report_version).map_err(|_| ReportingReadError::InvalidPublishedData)?;
    let local_date: NaiveDate = column(row, 3)?;
    let kind = parse_report_kind(&column::<String>(row, 4)?)?;
    let scheduled_for: DateTime<Utc> = column(row, 5)?;
    let deadline_at: DateTime<Utc> = column(row, 6)?;
    let state = parse_report_state(&column::<String>(row, 7)?)?;
    let delayed: bool = column(row, 8)?;
    let created_at: DateTime<Utc> = column(row, 9)?;
    let updated_at: DateTime<Utc> = column(row, 10)?;
    let sent_at: Option<DateTime<Utc>> = column(row, 11)?;
    validate_ready_report_contract(ReadyReportContract {
        local_date,
        kind,
        scheduled_for,
        deadline_at,
        state,
        created_at,
        updated_at,
        sent_at,
    })?;
    let state_changed_at = sent_at.unwrap_or(updated_at);
    Ok(ReadyReportItem {
        batch_id: format!("rb_{batch_id:016x}"),
        report_version,
        local_date: local_date.to_string(),
        kind,
        state,
        artifact_ready: true,
        sent: state == ReadyReportState::Sent,
        delayed,
        scheduled_for: timestamp_string(scheduled_for),
        deadline_at: timestamp_string(deadline_at),
        state_changed_at: timestamp_string(state_changed_at),
        sent_at: sent_at.map(timestamp_string),
    })
}

fn validate_recipient_id(value: &str) -> Result<(), ReportingReadError> {
    valid_identifier(value)
        .then_some(())
        .ok_or(ReportingReadError::InvalidPublishedData)
}

#[derive(Debug, Clone, Copy)]
struct ReadyReportContract {
    local_date: NaiveDate,
    kind: ReadyReportKind,
    scheduled_for: DateTime<Utc>,
    deadline_at: DateTime<Utc>,
    state: ReadyReportState,
    created_at: DateTime<Utc>,
    updated_at: DateTime<Utc>,
    sent_at: Option<DateTime<Utc>>,
}

fn validate_ready_report_contract(contract: ReadyReportContract) -> Result<(), ReportingReadError> {
    let date = contract.local_date;
    let kind = contract.kind;
    let start = contract.scheduled_for;
    let end = contract.deadline_at;
    let schedule_matches = report_schedule_matches(date, kind, start, end);

    if contract.updated_at >= contract.created_at
        && contract.deadline_at >= contract.scheduled_for
        && schedule_matches
        && (contract.state != ReadyReportState::Ready || contract.sent_at.is_none())
        && (contract.state != ReadyReportState::Sent || contract.sent_at.is_some())
    {
        Ok(())
    } else {
        Err(ReportingReadError::InvalidPublishedData)
    }
}

fn report_schedule_matches(
    local_date: NaiveDate,
    kind: ReadyReportKind,
    scheduled_for: DateTime<Utc>,
    deadline_at: DateTime<Utc>,
) -> bool {
    // Yekaterinburg is a fixed UTC+5 zone with no daylight-saving transitions.
    // These UTC times are the exact 08:00-14:00 and 17:00-23:00 local windows.
    let matches_hours = |scheduled_time, deadline_time| {
        let scheduled = local_date.and_time(scheduled_time).and_utc();
        let deadline = local_date.and_time(deadline_time).and_utc();
        scheduled == scheduled_for && deadline == deadline_at
    };

    match kind {
        ReadyReportKind::Morning => {
            matches_hours(UTC_03_00, UTC_09_00) || matches_hours(UTC_12_00, UTC_18_00)
        }
        ReadyReportKind::Evening => matches_hours(UTC_12_00, UTC_18_00),
    }
}

#[cfg(feature = "test-support")]
#[doc(hidden)]
pub struct ReadinessFixture(Arc<PostgresReportingRepository>);

#[cfg(feature = "test-support")]
impl ReadinessFixture {
    #[must_use]
    pub fn new(client: Client) -> Self {
        Self(Arc::new(PostgresReportingRepository::from_client(client)))
    }

    #[must_use]
    pub fn reader(&self) -> ReportingReader {
        let repository = Arc::clone(&self.0);
        ReportingReader::from_repository(repository)
    }

    #[must_use]
    pub fn pool(&self) -> &SupervisedPool {
        &self.0.client
    }
}

#[cfg(test)]
mod tests;
