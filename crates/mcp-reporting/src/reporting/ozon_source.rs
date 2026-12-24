//! Bounded read-only Ozon report source.
//!
//! This module keeps collection transport-agnostic for tests and delegates the
//! explicit canary runtime to `OzonClient`. Every request is first built by the
//! exact contract in `ozon_adapter` and every response is normalized before it
//! can reach report persistence.
mod failures;
mod replenishment;
mod sales;
use sales::report_business_dates;
mod stocks;
pub use failures::OzonReportSourceError;

use std::{collections::BTreeSet, future::Future, pin::Pin};

use chrono::{DateTime, Duration, NaiveDate, Utc};
use serde::{Serialize, de::DeserializeOwned};
use serde_json::{Value, json};

use crate::ozon::{OzonClient, OzonError, OzonErrorKind};
use mcp_marketplace_types::StoreId;

use super::{
    checkpoint::{Checkpoints, checkpointed},
    ozon_adapter::{
        OzonReportParseError, OzonReportRequest, parse_price_page, parse_sales_control_totals,
        parse_sales_page, product_page_request, sales_request,
    },
    ozon_finance_source::collect_finance_facts,
    postgres_collector::{
        CollectedAdvertisingExpenseFact, CollectedAdvertisingFact, CollectedFacts,
        CollectedFinanceFact, CollectedPriceFact, CollectedSalesFact, CollectedSnapshot,
        CollectedStockFact, PostgresCollectorError,
    },
    snapshot::{Marketplace, SnapshotStatus},
};

/// How many times a locally-refused page request is re-offered.
///
/// `Overloaded` is the one Ozon error that never reached the marketplace:
/// `OzonClient` returns it from permit acquisition, before anything is sent,
/// and suppresses it in favour of the causal error once an upstream attempt
/// has been made. Retrying it therefore cannot duplicate a request.
///
/// Without this, one transient burst of local contention aborted an entire
/// account's collection and discarded every page already gathered — the whole
/// run has to be re-done because snapshots are published atomically.
const OVERLOAD_RETRY_ATTEMPTS: usize = 4;
const OVERLOAD_RETRY_DELAY: std::time::Duration = std::time::Duration::from_millis(250);

// `/v1/analytics/data` uses the shared guarded 65-second queue. Ten bounded
// pages cover up to 9,999 rows and keep a complete collection inside the
// operator dry-run deadline; a tenth full page fails closed instead of
// starting an unbounded multi-hour backfill. On 429 the client installs an
// adaptive cooldown and allows this collector at most two queued retries
// inside a ten-minute retry budget.
const MAX_SALES_PAGES: usize = 10;
// At 100 products/page this still accommodates 10,000 products, while the
// manual dry-run's absolute deadline bounds the total request time.
const MAX_PRODUCT_PAGES: usize = 100;

#[cfg(test)]
use super::ozon_adapter::warehouse_stock_page_request;

#[cfg(test)]
mod detailed_stock_tests;
#[cfg(test)]
mod replenishment_tests;
#[cfg(test)]
mod stock_checkpoint_tests;

/// Collects the three Seller sources and atomically publishes them together
/// with a separately verified Performance SKU snapshot.
///
/// The observation clock is invoked only after every Seller request has
/// completed. This prevents callers from accidentally labelling later facts
/// with a timestamp captured before collection finished.
#[allow(clippy::too_many_arguments)]
pub async fn collect_complete_snapshots<F>(
    transport: &dyn OzonReportTransport,
    advertising: Vec<CollectedAdvertisingFact>,
    account_id: String,
    cutoff_at: DateTime<Utc>,
    completed_at: F,
    sales_period_start: DateTime<Utc>,
    sales_period_end: DateTime<Utc>,
    collector_version: String,
) -> Result<Vec<CollectedSnapshot>, OzonReportSourceError>
where
    F: FnOnce() -> DateTime<Utc>,
{
    collect_complete_snapshots_extended(
        transport,
        advertising,
        Vec::new(),
        account_id,
        cutoff_at,
        completed_at,
        sales_period_start,
        sales_period_end,
        collector_version,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
pub async fn collect_complete_snapshots_extended<F>(
    transport: &dyn OzonReportTransport,
    advertising: Vec<CollectedAdvertisingFact>,
    advertising_expenses: Vec<CollectedAdvertisingExpenseFact>,
    account_id: String,
    cutoff_at: DateTime<Utc>,
    completed_at: F,
    sales_period_start: DateTime<Utc>,
    sales_period_end: DateTime<Utc>,
    collector_version: String,
) -> Result<Vec<CollectedSnapshot>, OzonReportSourceError>
where
    F: FnOnce() -> DateTime<Utc>,
{
    let source = OzonReportSource::new(transport);
    let (date_from, date_to) = report_business_dates(sales_period_start, sales_period_end)?;
    let facts = source
        .collect_required_seller_facts(date_from, date_to)
        .await?;
    let source_as_of = completed_at();
    facts
        .into_complete_snapshots_extended(
            advertising,
            advertising_expenses,
            account_id,
            cutoff_at,
            source_as_of,
            sales_period_start,
            sales_period_end,
            collector_version,
        )
        .map_err(|_| OzonReportSourceError::InvalidSnapshotInput)
}

pub trait OzonReportTransport: Send + Sync {
    fn post<'a>(
        &'a self,
        request: OzonReportRequest,
    ) -> Pin<Box<dyn Future<Output = Result<Value, OzonReportSourceError>> + Send + 'a>>;
}

impl<T: OzonReportTransport + ?Sized> OzonReportTransport for &T {
    fn post<'a>(
        &'a self,
        request: OzonReportRequest,
    ) -> Pin<Box<dyn Future<Output = Result<Value, OzonReportSourceError>> + Send + 'a>> {
        (**self).post(request)
    }
}

/// Production transport adapter. It deliberately owns no credential material:
/// `OzonClient` owns the policy-scoped store map and enforces the central
/// Seller API read-only egress allowlist at request time.
#[derive(Clone)]
pub struct OzonClientReportTransport {
    durable_retry: bool,
    client: OzonClient,
    store: StoreId,
}

impl OzonClientReportTransport {
    #[must_use]
    pub const fn new(client: OzonClient, store: StoreId) -> Self {
        Self {
            client,
            store,
            durable_retry: false,
        }
    }
    #[must_use]
    pub const fn with_durable_retry(mut self) -> Self {
        self.durable_retry = true;
        self
    }
}

impl OzonReportTransport for OzonClientReportTransport {
    fn post<'a>(
        &'a self,
        request: OzonReportRequest,
    ) -> Pin<Box<dyn Future<Output = Result<Value, OzonReportSourceError>> + Send + 'a>> {
        let path = request.path;
        Box::pin(async move {
            retry_local_overload(path, || async {
                let result = if self.durable_retry {
                    self.client
                        .post_checkpoint_page(&self.store, path, &request.payload)
                        .await
                } else {
                    self.client
                        .post_queued(&self.store, path, &request.payload)
                        .await
                };
                result
                    // Keep only the stable, non-sensitive classification. In
                    // particular, never retain Ozon's error body in report
                    // collection diagnostics.
                    .map_err(|error| failures::source_failure(&error))
            })
            .await
        })
    }
}

/// Re-offers a page request that local admission control refused.
///
/// Extracted from the transport so the policy is testable without saturating
/// a real client's semaphores, which are private to `OzonClient` for good
/// reason.
async fn retry_local_overload<F, Fut, E>(
    path: &'static str,
    mut attempt_once: F,
) -> Result<Value, OzonReportSourceError>
where
    F: FnMut() -> Fut,
    Fut: Future<Output = Result<Value, E>>,
    E: Into<OzonReportSourceError>,
{
    let mut attempt = 1;
    loop {
        match attempt_once().await.map_err(Into::into) {
            Ok(value) => return Ok(value),
            Err(OzonReportSourceError::Upstream(OzonErrorKind::Overloaded))
                if attempt < OVERLOAD_RETRY_ATTEMPTS =>
            {
                tracing::debug!(
                    endpoint = path,
                    attempt,
                    "report collection deferred by local admission control"
                );
                attempt += 1;
                tokio::time::sleep(OVERLOAD_RETRY_DELAY).await;
            }
            Err(OzonReportSourceError::Upstream(kind)) => {
                return Err(report_upstream_failure(path, kind));
            }
            Err(error) => return Err(error),
        }
    }
}

fn report_upstream_failure(path: &'static str, kind: OzonErrorKind) -> OzonReportSourceError {
    let error_code = kind.code();
    tracing::warn!(
        endpoint = path,
        error_code,
        "Ozon daily-report request failed"
    );
    OzonReportSourceError::Upstream(kind)
}

pub struct OzonReportSource<T> {
    transport: T,
    checkpoints: Checkpoints,
}

/// Complete in-memory Ozon Seller input for one report cutoff.
///
/// It is only
/// returned after all requested sources have succeeded, so callers can pass
/// it to the transactional PostgreSQL writer without mixing partial data.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OzonCollectedFacts {
    pub sales: Vec<CollectedSalesFact>,
    pub finance: Vec<CollectedFinanceFact>,
    pub stocks: Vec<CollectedStockFact>,
    pub prices: Vec<CollectedPriceFact>,
}

impl OzonCollectedFacts {
    #[allow(clippy::too_many_arguments)]
    pub fn into_snapshots(
        self,
        account_id: String,
        cutoff_at: DateTime<Utc>,
        source_as_of: DateTime<Utc>,
        sales_period_start: DateTime<Utc>,
        sales_period_end: DateTime<Utc>,
        collector_version: String,
    ) -> Result<Vec<CollectedSnapshot>, PostgresCollectorError> {
        let sales = CollectedSnapshot::new(
            account_id.clone(),
            Marketplace::Ozon,
            cutoff_at,
            source_as_of,
            sales_period_start,
            sales_period_end,
            SnapshotStatus::Succeeded,
            true,
            collector_version.clone(),
            CollectedFacts::Sales(self.sales),
        )
        .map_err(|error| snapshot_validation_error("sales", error))?;
        let stocks = CollectedSnapshot::new(
            account_id.clone(),
            Marketplace::Ozon,
            cutoff_at,
            source_as_of,
            source_as_of,
            source_as_of,
            SnapshotStatus::Succeeded,
            true,
            collector_version.clone(),
            CollectedFacts::Stocks(self.stocks),
        )
        .map_err(|error| snapshot_validation_error("stocks", error))?;
        let finance = CollectedSnapshot::new(
            account_id.clone(),
            Marketplace::Ozon,
            cutoff_at,
            source_as_of,
            sales_period_start,
            sales_period_end,
            SnapshotStatus::Succeeded,
            true,
            collector_version.clone(),
            CollectedFacts::Finance(self.finance),
        )
        .map_err(|error| snapshot_validation_error("finance", error))?;
        let prices = CollectedSnapshot::new(
            account_id,
            Marketplace::Ozon,
            cutoff_at,
            source_as_of,
            source_as_of,
            source_as_of,
            SnapshotStatus::Succeeded,
            true,
            collector_version,
            CollectedFacts::Prices(self.prices),
        )
        .map_err(|error| snapshot_validation_error("prices", error))?;
        Ok(vec![sales, finance, stocks, prices])
    }

    #[allow(clippy::too_many_arguments)]
    pub fn into_complete_snapshots(
        self,
        advertising: Vec<CollectedAdvertisingFact>,
        account_id: String,
        cutoff_at: DateTime<Utc>,
        source_as_of: DateTime<Utc>,
        sales_period_start: DateTime<Utc>,
        sales_period_end: DateTime<Utc>,
        collector_version: String,
    ) -> Result<Vec<CollectedSnapshot>, PostgresCollectorError> {
        self.into_complete_snapshots_extended(
            advertising,
            Vec::new(),
            account_id,
            cutoff_at,
            source_as_of,
            sales_period_start,
            sales_period_end,
            collector_version,
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub fn into_complete_snapshots_extended(
        self,
        advertising: Vec<CollectedAdvertisingFact>,
        advertising_expenses: Vec<CollectedAdvertisingExpenseFact>,
        account_id: String,
        cutoff_at: DateTime<Utc>,
        source_as_of: DateTime<Utc>,
        sales_period_start: DateTime<Utc>,
        sales_period_end: DateTime<Utc>,
        collector_version: String,
    ) -> Result<Vec<CollectedSnapshot>, PostgresCollectorError> {
        let advertising = CollectedSnapshot::new(
            account_id.clone(),
            Marketplace::Ozon,
            cutoff_at,
            source_as_of,
            sales_period_start,
            sales_period_end,
            SnapshotStatus::Succeeded,
            true,
            collector_version.clone(),
            CollectedFacts::Advertising(advertising),
        )?
        .with_advertising_expenses(advertising_expenses)?;
        let mut snapshots = self.into_snapshots(
            account_id,
            cutoff_at,
            source_as_of,
            sales_period_start,
            sales_period_end,
            collector_version,
        )?;
        snapshots.insert(1, advertising);
        Ok(snapshots)
    }
}

fn snapshot_validation_error(
    source: &'static str,
    error: PostgresCollectorError,
) -> PostgresCollectorError {
    tracing::warn!(source, "Ozon daily-report snapshot facts failed validation");
    error
}

impl<T> OzonReportSource<T> {
    pub const fn new(transport: T) -> Self {
        Self {
            transport,
            checkpoints: None,
        }
    }
    #[must_use]
    pub fn with_checkpoints(mut self, checkpoints: Checkpoints) -> Self {
        self.checkpoints = checkpoints;
        self
    }
}

impl<T: OzonReportTransport> OzonReportSource<T> {
    pub async fn collect_finance_pages(
        &self,
        from: NaiveDate,
        to: NaiveDate,
    ) -> Result<Vec<CollectedFinanceFact>, OzonReportSourceError> {
        super::ozon_finance_source::collect_finance_facts_checkpointed(
            &self.transport,
            from,
            to,
            &self.checkpoints,
        )
        .await
    }

    pub async fn collect_required_seller_facts(
        &self,
        date_from: NaiveDate,
        date_to: NaiveDate,
    ) -> Result<OzonCollectedFacts, OzonReportSourceError> {
        tracing::info!(source = "sales", "collecting Ozon daily-report source");
        let sales = self.collect_sales_pages(date_from, date_to).await?;
        tracing::info!(source = "finance", "collecting Ozon daily-report source");
        let finance = collect_finance_facts(&self.transport, date_from, date_to).await?;
        tracing::info!(source = "stocks", "collecting Ozon daily-report source");
        let stocks = self.collect_detailed_stock_pages().await?;
        tracing::info!(source = "prices", "collecting Ozon daily-report source");
        let prices = self.collect_price_pages().await?;
        Ok(OzonCollectedFacts {
            sales,
            finance,
            stocks,
            prices,
        })
    }

    /// Collects cursor-paginated price pages with a fixed upper bound.
    pub async fn collect_price_pages(
        &self,
    ) -> Result<Vec<CollectedPriceFact>, OzonReportSourceError> {
        self.collect_product_pages(
            "/v5/product/info/prices",
            parse_price_page,
            OzonReportSourceError::InvalidPricesResponse,
        )
        .await
    }

    async fn collect_product_pages<F, Fact>(
        &self,
        path: &'static str,
        parse: F,
        invalid_response: OzonReportSourceError,
    ) -> Result<Vec<Fact>, OzonReportSourceError>
    where
        F: Fn(&Value) -> Result<Vec<Fact>, OzonReportParseError> + Copy + Send + Sync,
        Fact: Serialize + DeserializeOwned + Send,
    {
        let mut cursor = None;
        let mut seen_cursors = BTreeSet::new();
        let mut facts = Vec::new();
        for _ in 0..MAX_PRODUCT_PAGES {
            let request = product_page_request(path, cursor.as_deref())
                .map_err(|_| OzonReportSourceError::InvalidResponse)?;
            // Stock checkpoints written before v2 contain product IDs and
            // gross quantities. Never replay them under the corrected parser.
            // Price checkpoints retain their existing identity.
            let identity = if path == "/v4/product/info/stocks" {
                json!(["ozon-sku-reserves-v3", request.path, request.payload])
            } else {
                json!([request.path, request.payload])
            };
            let (rows, next) = checkpointed(&self.checkpoints, identity, || async {
                let response = self.transport.post(request).await?;
                Ok::<_, OzonReportSourceError>((
                    parse(&response).map_err(|_| invalid_response.clone())?,
                    next_cursor(&response, invalid_response.clone())?,
                ))
            })
            .await?;
            facts.extend(rows);
            cursor = next;
            if cursor
                .as_ref()
                .is_some_and(|cursor| !seen_cursors.insert(cursor.clone()))
            {
                return Err(invalid_response);
            }
            if cursor.is_none() {
                return Ok(facts);
            }
        }
        Err(OzonReportSourceError::PaginationLimit)
    }
}

fn next_cursor(
    response: &Value,
    invalid_response: OzonReportSourceError,
) -> Result<Option<String>, OzonReportSourceError> {
    let cursor = response
        .get("cursor")
        .and_then(Value::as_str)
        .ok_or(invalid_response)?;
    if cursor.is_empty() {
        return Ok(None);
    }
    product_page_request("/v4/product/info/stocks", Some(cursor))
        .map_err(|_| OzonReportSourceError::InvalidResponse)?;
    Ok(Some(cursor.to_owned()))
}

/// Stock diagnostics contain only fixed field names, JSON types and row counts.
/// Never log upstream identifiers, cursor contents, unexpected keys or values.
fn rejected_stock_response(
    endpoint: &'static str,
    phase: &'static str,
    error: OzonReportParseError,
    response: &Value,
) -> OzonReportSourceError {
    let shape = stock_response_shape(response);
    tracing::warn!(
        endpoint,
        phase,
        parse_error = ?error,
        shape,
        "Ozon Seller warehouse stock response was rejected"
    );
    OzonReportSourceError::InvalidStocksResponse
}

fn stock_response_shape(response: &Value) -> String {
    let products = response.get("products").and_then(Value::as_array);
    let first = products.and_then(|rows| rows.first());
    let kind = |value: Option<&Value>| value.map_or("missing", json_kind);
    let fields = ["sku", "warehouse_id", "present", "reserved", "free_stock"]
        .map(|name| format!("{name}={}", kind(first.and_then(|row| row.get(name)))))
        .join(",");
    format!(
        "root={},products={},rows={},first={},has_next={},cursor={},{}",
        json_kind(response),
        kind(response.get("products")),
        products.map_or(0, Vec::len),
        kind(first),
        kind(response.get("has_next")),
        kind(response.get("cursor")),
        fields,
    )
}

/// Produces a bounded, value-free structural fingerprint for a rejected sales
/// response. It intentionally emits neither identifiers nor metric values.
fn sales_response_shape(response: &Value) -> String {
    let result = response.get("result").and_then(Value::as_object);
    let data = result
        .and_then(|result| result.get("data"))
        .and_then(Value::as_array);
    let Some(first) = data
        .and_then(|rows| rows.first())
        .and_then(Value::as_object)
    else {
        return format!(
            "root={},result={},data={}",
            json_kind(response),
            result.is_some(),
            data.map_or_else(
                || "not_array".to_owned(),
                |rows| format!("array:{}", rows.len())
            )
        );
    };
    let dimensions = first.get("dimensions").and_then(Value::as_array);
    let metrics = first.get("metrics").and_then(Value::as_array);
    let dimension_kinds = dimensions.map_or_else(
        || "not_array".to_owned(),
        |values| {
            values
                .iter()
                .take(4)
                .map(|value| json_kind(value).to_owned())
                .collect::<Vec<_>>()
                .join(",")
        },
    );
    let metric_kinds = metrics.map_or_else(
        || "not_array".to_owned(),
        |values| {
            values
                .iter()
                .take(6)
                .map(|value| json_kind(value).to_owned())
                .collect::<Vec<_>>()
                .join(",")
        },
    );
    format!(
        "root={},result={},data=array:{},dimensions={}:[{}],metrics={}:[{}]",
        json_kind(response),
        result.is_some(),
        data.map_or(0, Vec::len),
        dimensions.map_or(0, Vec::len),
        dimension_kinds,
        metrics.map_or(0, Vec::len),
        metric_kinds,
    )
}

const fn json_kind(value: &Value) -> &'static str {
    match value {
        Value::Null => "null",
        Value::Bool(_) => "bool",
        Value::Number(_) => "number",
        Value::String(_) => "string",
        Value::Array(_) => "array",
        Value::Object(_) => "object",
    }
}

impl From<OzonErrorKind> for OzonReportSourceError {
    fn from(kind: OzonErrorKind) -> Self {
        Self::Upstream(kind)
    }
}

#[cfg(test)]
mod tests;
