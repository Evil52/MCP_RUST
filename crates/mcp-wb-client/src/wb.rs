mod constants;
mod coverage_policy;
mod error;
pub mod fbs_orders;
mod finance;
mod finance_quota;
mod hosts;
mod inventory;
mod limiter;
mod operational_policy;
mod operator_reads;
mod policy;
mod promotion_details;
pub mod promotion_money;
pub mod quota;
pub mod read_coverage;
pub mod recent_policy;
pub mod recent_queries;
mod recent_reads;
mod report_archive;
mod request;
mod response;
pub mod seller_stock_report;
mod validation;

use constants::{
    ACCEPTANCE_COEFFICIENTS_PATH, ACCEPTANCE_MIN_REQUEST_INTERVAL, ANALYTICS_API_BASE_URL,
    ANALYTICS_MIN_REQUEST_INTERVAL, BASE_RETRY_DELAY, COMMISSION_MIN_REQUEST_INTERVAL,
    COMMON_API_BASE_URL, CONTENT_API_BASE_URL, CONTENT_MIN_REQUEST_INTERVAL, FINANCE_API_BASE_URL,
    FINANCE_DETAILS_PATH, FINANCE_MIN_REQUEST_INTERVAL, HTTP2_KEEP_ALIVE_INTERVAL,
    LOGISTICS_TARIFF_MIN_REQUEST_INTERVAL, MARKETPLACE_API_BASE_URL, MAX_ATTEMPTS,
    MAX_CONNECT_TIMEOUT, MAX_ERROR_BODY_BYTES, MAX_GLOBAL_IN_FLIGHT_REQUESTS,
    MAX_IN_FLIGHT_REQUESTS_PER_TOKEN, MAX_LOGICAL_REQUEST_DURATION, MAX_PROMOTION_BID_NM_IDS,
    MAX_PROMOTION_CAMPAIGN_IDS, MAX_PROMOTION_CLUSTER_BID_ITEMS, MAX_PROMOTION_STATS_IDS,
    MAX_REQUEST_ID_BYTES, MAX_RESPONSE_BODY_BYTES, MAX_RETRY_DELAY, MAX_SEARCH_ORDERS_PERIOD_DAYS,
    MAX_SEARCH_PRODUCT_PERIOD_DAYS, MAX_SEARCH_REPORT_LIMIT, MAX_SEARCH_REPORT_NM_IDS,
    MAX_SEARCH_REPORT_TEXTS, MAX_SEARCH_TEXT_BYTES, MAX_SELLER_STOCK_CHRT_IDS, MAX_WB_SIGNED_ID,
    ORDERS_PATH, PING_MIN_REQUEST_INTERVAL, PING_PATH, POOL_IDLE_TIMEOUT, PRICES_API_BASE_URL,
    PRICES_MIN_REQUEST_INTERVAL, PRODUCT_CARDS_PATH, PRODUCT_PRICES_PATH, PROMOTION_API_BASE_URL,
    PROMOTION_BALANCE_PATH, PROMOTION_BUDGET_PATH, PROMOTION_CAMPAIGN_MIN_REQUEST_INTERVAL,
    PROMOTION_CAMPAIGNS_PATH, PROMOTION_CLUSTER_BIDS_MIN_REQUEST_INTERVAL,
    PROMOTION_CLUSTER_BIDS_PATH, PROMOTION_DETAILS_PATH,
    PROMOTION_MINIMUM_BIDS_MIN_REQUEST_INTERVAL, PROMOTION_MINIMUM_BIDS_PATH,
    PROMOTION_RECOMMENDATIONS_MIN_REQUEST_INTERVAL, PROMOTION_RECOMMENDATIONS_PATH,
    PROMOTION_STATS_MIN_REQUEST_INTERVAL, PROMOTION_STATS_PATH, SALES_FUNNEL_GROUPED_HISTORY_PATH,
    SALES_FUNNEL_HISTORY_PATH, SALES_FUNNEL_PATH, SALES_PATH, SEARCH_ORDERS_POSITIONS_PATH,
    SEARCH_PRODUCT_QUERIES_PATH, SEARCH_REPORT_MIN_REQUEST_INTERVAL,
    SELLER_INVENTORY_MIN_REQUEST_INTERVAL, SELLER_STOCKS_PATH, SELLER_WAREHOUSES_PATH,
    STATISTICS_API_BASE_URL, STATISTICS_MIN_REQUEST_INTERVAL, TARIFF_BOXES_PATH,
    TARIFF_COMMISSIONS_PATH, TARIFF_PALLETS_PATH, TARIFF_RETURNS_PATH, TCP_KEEPALIVE,
    WAREHOUSE_STOCKS_PATH,
};
pub use finance::{WB_FINANCE_FIELDS, WbFinancePeriod};
use finance_quota::FinanceAccess;
use hosts::BaseUrls;
use limiter::TokenLimiter;
pub use mcp_marketplace_types::WbCredentials;
use policy::{ApiHost, ClientPolicy, EndpointPolicy, RequestClass};
#[cfg(test)]
use response::{
    ParsedRetryDelay, extract_request_id, is_retriable, parse_retry_delay, retry_plan,
    trace_response,
};
use response::{
    classify_transport_error, is_retriable_transport, retry_delay, trace_transport_failure,
};
use validation::{
    bearer_authorization, comma_separated, validate_bid_items, validate_payment_type,
    validate_placement_types, validate_positive_unique_ids, validate_promotion_ids,
    validate_promotion_period, validate_promotion_statuses, validate_search_period,
    validate_search_texts, validate_top_order_by, validate_unsigned_id,
};

use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
    time::{Duration, Instant},
};

use chrono::{DateTime, NaiveDate, Utc};
use reqwest::{
    Client, Method, Proxy, Response, StatusCode, Url,
    header::{AUTHORIZATION, HeaderMap, HeaderValue, RETRY_AFTER},
    redirect::Policy,
};
use serde_json::Value;
use tokio::{
    sync::{Mutex, Semaphore},
    time::{Instant as TokioInstant, sleep, timeout_at},
};
use tracing::{info, warn};

use mcp_transport::marketplace_quota::SharedQuota;
use mcp_transport::retry::RetryPolicy;
use quota::read_quota_error;

pub use error::{WbError, WbErrorKind};

#[cfg(any(test, feature = "test-support"))]
#[doc(hidden)]
pub mod test_support;

#[derive(Debug)]
struct PacingGate {
    next_allowed: Mutex<Instant>,
}

impl PacingGate {
    fn new() -> Self {
        Self {
            next_allowed: Mutex::new(Instant::now()),
        }
    }

    /// Waits until a departure could be claimed, without consuming it. The
    /// caller commits the slot only after network and shared quota admission.
    async fn wait_until_ready(&self) {
        loop {
            let wait = self
                .next_allowed
                .lock()
                .await
                .saturating_duration_since(Instant::now());
            if wait.is_zero() {
                return;
            }
            sleep(wait).await;
        }
    }

    /// Checks availability without consuming a minute-scale quota slot.
    async fn ensure_ready_now(&self) -> Result<(), Duration> {
        let wait = self
            .next_allowed
            .lock()
            .await
            .saturating_duration_since(Instant::now());
        if !wait.is_zero() {
            return Err(wait);
        }
        Ok(())
    }

    async fn ready_in(&self) -> Duration {
        self.next_allowed
            .lock()
            .await
            .saturating_duration_since(Instant::now())
    }

    /// Reserve just this token/class. Dropping the guard before admission
    /// leaves the previous deadline intact, including on cancellation.
    async fn try_reserve(&self) -> Result<tokio::sync::MutexGuard<'_, Instant>, Duration> {
        let next_allowed = self.next_allowed.lock().await;
        let wait = next_allowed.saturating_duration_since(Instant::now());
        if !wait.is_zero() {
            return Err(wait);
        }
        Ok(next_allowed)
    }

    /// Extends a shared token/class cooldown without ever shortening an
    /// existing quota or another response's longer server-directed delay.
    async fn extend_cooldown(&self, delay: Duration) {
        let cooldown_until = Instant::now() + delay;
        let mut next_allowed = self.next_allowed.lock().await;
        if *next_allowed < cooldown_until {
            *next_allowed = cooldown_until;
        }
    }
}

#[derive(Debug, Clone)]
pub struct WbClient {
    http: Client,
    base_urls: BaseUrls,
    accounts: Arc<BTreeMap<String, WbCredentials>>,
    limiters: Arc<BTreeMap<String, Arc<TokenLimiter>>>,
    global_in_flight: Arc<Semaphore>,
    logical_timeout: Duration,
    policy: ClientPolicy,
    shared_quota: SharedQuota,
}

#[derive(Clone, Copy)]
struct AttemptContext<'a> {
    account: &'a str,
    /// The logical deadline for the whole call, used to refuse a pacing wait
    /// that could never finish inside it.
    deadline: TokioInstant,
    method: &'a Method,
    endpoint: &'static str,
    request_class: RequestClass,
    limiter: &'a TokenLimiter,
    url: &'a str,
    authorization: &'a HeaderValue,
    payload: Option<&'a Value>,
}

enum AttemptOutcome {
    Complete(Value),
    NoContent,
    Retry { delay: Duration, error: WbError },
}

impl WbClient {
    #[must_use]
    pub fn new(timeout: Duration, accounts: BTreeMap<String, WbCredentials>) -> Self {
        Self::build(
            timeout,
            accounts,
            BaseUrls::production(),
            ClientPolicy::production(timeout),
        )
    }

    /// Builds a client which uses one deployment-owned HTTPS forward proxy.
    ///
    /// Ambient proxy variables remain disabled. This constructor is reserved
    /// for the isolated report collector; the proxy itself pins the exact WB
    /// read-only API hosts that the central endpoint allowlist can reach.
    pub fn new_with_https_proxy(
        timeout: Duration,
        accounts: BTreeMap<String, WbCredentials>,
        proxy_url: &str,
    ) -> Result<Self, reqwest::Error> {
        Self::try_build(
            timeout,
            accounts,
            BaseUrls::production(),
            ClientPolicy::production(timeout),
            Some(proxy_url),
        )
    }

    #[cfg(any(test, feature = "test-support"))]
    #[doc(hidden)]
    #[must_use]
    pub fn new_for_test(
        timeout: Duration,
        accounts: BTreeMap<String, WbCredentials>,
        common_base_url: &str,
        analytics_base_url: &str,
    ) -> Self {
        Self::build(
            timeout,
            accounts,
            BaseUrls::for_test(common_base_url, analytics_base_url),
            ClientPolicy::immediate_single_attempt(timeout),
        )
    }

    #[cfg(any(test, feature = "test-support"))]
    #[allow(clippy::large_types_passed_by_value)]
    fn new_for_test_with_policy(
        timeout: Duration,
        accounts: BTreeMap<String, WbCredentials>,
        base_url: &str,
        policy: ClientPolicy,
    ) -> Self {
        Self::build(
            timeout,
            accounts,
            BaseUrls::for_test(base_url, base_url),
            policy,
        )
    }

    #[allow(clippy::large_types_passed_by_value)]
    fn build(
        timeout: Duration,
        accounts: BTreeMap<String, WbCredentials>,
        base_urls: BaseUrls,
        policy: ClientPolicy,
    ) -> Self {
        Self::try_build(timeout, accounts, base_urls, policy, None)
            .expect("static WB HTTP client configuration must be valid")
    }

    #[allow(clippy::large_types_passed_by_value)]
    fn try_build(
        timeout: Duration,
        accounts: BTreeMap<String, WbCredentials>,
        base_urls: BaseUrls,
        policy: ClientPolicy,
        explicit_https_proxy: Option<&str>,
    ) -> Result<Self, reqwest::Error> {
        let http = Client::builder()
            .timeout(timeout)
            .connect_timeout(timeout.min(MAX_CONNECT_TIMEOUT))
            .redirect(Policy::none())
            // Every wire departure must pass the shared quota coordinator.
            .retry(reqwest::retry::never())
            // Marketplace credentials must never traverse an ambient proxy.
            .no_proxy()
            .user_agent(concat!("mcp-ozon/", env!("CARGO_PKG_VERSION")))
            // Keep pooled TLS connections warm across tool calls and let
            // HTTP/2 multiplex concurrent requests over a single connection.
            .pool_idle_timeout(POOL_IDLE_TIMEOUT)
            .pool_max_idle_per_host(MAX_GLOBAL_IN_FLIGHT_REQUESTS)
            .tcp_keepalive(TCP_KEEPALIVE)
            .http2_adaptive_window(true)
            .http2_keep_alive_interval(HTTP2_KEEP_ALIVE_INTERVAL)
            .http2_keep_alive_while_idle(true)
            .no_proxy();
        let http = match explicit_https_proxy {
            Some(proxy_url) => http.proxy(Proxy::https(proxy_url)?),
            None => http,
        }
        .build()?;
        // WB enforces quotas per seller token, not per local account alias.
        // Reusing the same Arc makes aliases consume one shared quota without
        // ever logging or returning the token used as the temporary map key.
        let mut limiters_by_token = BTreeMap::new();
        let limiters = accounts
            .iter()
            .map(|(account, credentials)| {
                let limiter = limiters_by_token
                    .entry(credentials.token.clone())
                    .or_insert_with(|| Arc::new(TokenLimiter::new()));
                (account.clone(), Arc::clone(limiter))
            })
            .collect();
        Ok(Self {
            http,
            base_urls,
            accounts: Arc::new(accounts),
            limiters: Arc::new(limiters),
            global_in_flight: Arc::new(Semaphore::new(MAX_GLOBAL_IN_FLIGHT_REQUESTS)),
            logical_timeout: policy.logical_timeout,
            policy,
            shared_quota: SharedQuota::from_env(),
        })
    }

    #[must_use]
    pub fn with_shared_quota(mut self, shared_quota: SharedQuota) -> Self {
        self.shared_quota = shared_quota;
        self
    }

    #[must_use]
    pub fn empty(timeout: Duration) -> Self {
        Self::new(timeout, BTreeMap::new())
    }

    #[must_use]
    pub fn is_configured(&self, account: &str) -> bool {
        self.accounts.contains_key(account)
    }

    pub async fn ping(&self, account: &str) -> Result<Value, WbError> {
        self.request(account, Method::GET, PING_PATH, None, None)
            .await
    }

    pub async fn sales_funnel(&self, account: &str, payload: Value) -> Result<Value, WbError> {
        self.request(
            account,
            Method::POST,
            SALES_FUNNEL_PATH,
            None,
            Some(payload),
        )
        .await
    }

    pub async fn sales_funnel_history(
        &self,
        account: &str,
        payload: Value,
    ) -> Result<Value, WbError> {
        self.request(
            account,
            Method::POST,
            SALES_FUNNEL_HISTORY_PATH,
            None,
            Some(payload),
        )
        .await
    }

    pub async fn sales_funnel_grouped_history(
        &self,
        account: &str,
        payload: Value,
    ) -> Result<Value, WbError> {
        self.request(
            account,
            Method::POST,
            SALES_FUNNEL_GROUPED_HISTORY_PATH,
            None,
            Some(payload),
        )
        .await
    }

    /// Lists seller warehouses, including their upstream delivery types.
    pub async fn seller_warehouses(&self, account: &str) -> Result<Value, WbError> {
        self.request(account, Method::GET, SELLER_WAREHOUSES_PATH, None, None)
            .await
    }

    /// Current inventory for one seller warehouse and an explicit bounded
    /// batch of size IDs, not barcodes or historical stock reconstruction.
    pub async fn seller_warehouse_stocks(
        &self,
        account: &str,
        warehouse_id: u64,
        chrt_ids: impl AsRef<[u64]>,
    ) -> Result<Value, WbError> {
        validate_unsigned_id(warehouse_id, "warehouse_id", Some(MAX_WB_SIGNED_ID))?;
        validate_positive_unique_ids(
            chrt_ids.as_ref(),
            MAX_SELLER_STOCK_CHRT_IDS,
            "chrt_ids",
            Some(MAX_WB_SIGNED_ID),
        )?;
        self.request(
            account,
            Method::POST,
            &format!("/api/v3/stocks/{warehouse_id}"),
            None,
            Some(serde_json::json!({"chrtIds": chrt_ids.as_ref()})),
        )
        .await
    }

    pub async fn orders(
        &self,
        account: &str,
        date_from: String,
        flag: u8,
    ) -> Result<Value, WbError> {
        self.statistics_report(account, ORDERS_PATH, date_from, flag)
            .await
    }

    pub async fn sales(
        &self,
        account: &str,
        date_from: String,
        flag: u8,
    ) -> Result<Value, WbError> {
        self.statistics_report(account, SALES_PATH, date_from, flag)
            .await
    }

    pub async fn product_cards(
        &self,
        account: &str,
        locale: Option<String>,
        payload: Value,
    ) -> Result<Value, WbError> {
        self.request(
            account,
            Method::POST,
            PRODUCT_CARDS_PATH,
            locale.map(|locale| vec![("locale", locale)]),
            Some(payload),
        )
        .await
    }

    pub async fn product_prices(
        &self,
        account: &str,
        nm_id: Option<u64>,
        limit: u32,
        offset: u32,
    ) -> Result<Value, WbError> {
        let mut query = vec![("limit", limit.to_string()), ("offset", offset.to_string())];
        if let Some(nm_id) = nm_id {
            query.push(("filterNmID", nm_id.to_string()));
        }
        self.request(account, Method::GET, PRODUCT_PRICES_PATH, Some(query), None)
            .await
    }

    pub async fn tariff_commissions(
        &self,
        account: &str,
        locale: Option<String>,
    ) -> Result<Value, WbError> {
        self.request(
            account,
            Method::GET,
            TARIFF_COMMISSIONS_PATH,
            locale.map(|locale| vec![("locale", locale)]),
            None,
        )
        .await
    }

    pub async fn tariff_boxes(&self, account: &str, date: String) -> Result<Value, WbError> {
        self.dated_tariff(account, TARIFF_BOXES_PATH, date).await
    }

    pub async fn tariff_pallets(&self, account: &str, date: String) -> Result<Value, WbError> {
        self.dated_tariff(account, TARIFF_PALLETS_PATH, date).await
    }

    pub async fn tariff_returns(&self, account: &str, date: String) -> Result<Value, WbError> {
        self.dated_tariff(account, TARIFF_RETURNS_PATH, date).await
    }

    pub async fn acceptance_coefficients(
        &self,
        account: &str,
        warehouse_ids: Vec<u64>,
    ) -> Result<Value, WbError> {
        let query = (!warehouse_ids.is_empty()).then(|| {
            vec![(
                "warehouseIDs",
                warehouse_ids
                    .into_iter()
                    .map(|value| value.to_string())
                    .collect::<Vec<_>>()
                    .join(","),
            )]
        });
        self.request(
            account,
            Method::GET,
            ACCEPTANCE_COEFFICIENTS_PATH,
            query,
            None,
        )
        .await
    }

    /// Lists all promotion campaigns grouped by type and status.
    ///
    /// Although some WB write operations also use `GET`, this method can only
    /// reach anything except the exact read-only path enforced by the client allowlist.
    pub async fn promotion_campaigns(&self, account: &str) -> Result<Value, WbError> {
        self.request(account, Method::GET, PROMOTION_CAMPAIGNS_PATH, None, None)
            .await
    }

    /// Returns details for promotion campaigns using only documented filters.
    pub async fn promotion_campaign_details(
        &self,
        account: &str,
        ids: Vec<u64>,
        statuses: Vec<i32>,
        payment_type: Option<String>,
    ) -> Result<Value, WbError> {
        // Local safety cap: callers must select a bounded campaign set rather
        // than accidentally requesting every campaign in a large account.
        validate_promotion_ids(&ids, MAX_PROMOTION_CAMPAIGN_IDS)?;
        validate_promotion_statuses(&statuses)?;
        validate_payment_type(payment_type.as_deref())?;

        // WB v3 forbids combining advertIds with filters or pagination.
        let data = self
            .request(
                account,
                Method::GET,
                PROMOTION_DETAILS_PATH,
                Some(vec![("advertIds", comma_separated(&ids))]),
                None,
            )
            .await?;
        promotion_details::select(data, &ids, &statuses, payment_type.as_deref())
    }

    /// Convert v3 details to the stable internal composition used for bid checks.
    pub async fn promotion_campaign_snapshot(
        &self,
        account: &str,
        ids: Vec<u64>,
    ) -> Result<Value, WbError> {
        let expected = ids.len();
        let data = self
            .promotion_campaign_details(account, ids, Vec::new(), None)
            .await?;
        promotion_details::snapshot(data, expected)
    }

    /// Returns campaign statistics for an inclusive period of at most 31 days.
    pub async fn promotion_stats(
        &self,
        account: &str,
        ids: Vec<u64>,
        begin_date: String,
        end_date: String,
    ) -> Result<Value, WbError> {
        validate_promotion_ids(&ids, MAX_PROMOTION_STATS_IDS)?;
        validate_promotion_period(&begin_date, &end_date)?;
        self.request(
            account,
            Method::GET,
            PROMOTION_STATS_PATH,
            Some(vec![
                ("advertIds", comma_separated(ids)),
                ("beginDate", begin_date),
                ("endDate", end_date),
            ]),
            None,
        )
        .await
    }

    /// Returns the bounded top search texts for selected products.
    ///
    /// This deployment intentionally enables the Analytics/Jam report only for
    /// Personal tokens. WB also documents other token classes with different
    /// quotas; production configuration rejects those unsupported policies,
    /// while this client keeps the selected report quota isolated and fail-fast.
    ///
    /// # Panics
    ///
    /// Panics if the statically constructed search payload is not a JSON object.
    #[allow(clippy::too_many_arguments)]
    pub async fn search_product_queries(
        &self,
        account: &str,
        current_start: String,
        current_end: String,
        past_period: Option<(String, String)>,
        nm_ids: Vec<u64>,
        top_order_by: String,
        limit: u32,
    ) -> Result<Value, WbError> {
        let current_days = validate_search_period(
            &current_start,
            &current_end,
            "current_start",
            "current_end",
            MAX_SEARCH_PRODUCT_PERIOD_DAYS,
        )?;
        validate_positive_unique_ids(&nm_ids, MAX_SEARCH_REPORT_NM_IDS, "nm_ids", None)?;
        validate_top_order_by(&top_order_by)?;
        if !(1..=MAX_SEARCH_REPORT_LIMIT).contains(&limit) {
            return Err(WbError::InvalidArguments { field: "limit" });
        }

        let mut payload = serde_json::json!({
            "currentPeriod": {"start": current_start, "end": current_end},
            "nmIds": nm_ids,
            "topOrderBy": top_order_by,
            "includeSubstitutedSKUs": true,
            "includeSearchTexts": true,
            "orderBy": {"field": "avgPosition", "mode": "asc"},
            "limit": limit,
        });
        if let Some((past_start, past_end)) = past_period {
            let past_days = validate_search_period(
                &past_start,
                &past_end,
                "past_start",
                "past_end",
                MAX_SEARCH_PRODUCT_PERIOD_DAYS,
            )?;
            if past_days > current_days {
                return Err(WbError::InvalidArguments {
                    field: "past_period",
                });
            }
            payload
                .as_object_mut()
                .expect("fixed search payload is an object")
                .insert(
                    "pastPeriod".to_owned(),
                    serde_json::json!({"start": past_start, "end": past_end}),
                );
        }

        self.request(
            account,
            Method::POST,
            SEARCH_PRODUCT_QUERIES_PATH,
            None,
            Some(payload),
        )
        .await
    }

    /// Returns orders and average positions for an explicit bounded set of
    /// search texts. This deployment requires its Personal Analytics/Jam policy.
    pub async fn search_orders_positions(
        &self,
        account: &str,
        start: String,
        end: String,
        nm_id: u64,
        search_texts: Vec<String>,
    ) -> Result<Value, WbError> {
        validate_search_period(&start, &end, "start", "end", MAX_SEARCH_ORDERS_PERIOD_DAYS)?;
        validate_unsigned_id(nm_id, "nm_id", None)?;
        validate_search_texts(&search_texts)?;
        self.request(
            account,
            Method::POST,
            SEARCH_ORDERS_POSITIONS_PATH,
            None,
            Some(serde_json::json!({
                "period": {"start": start, "end": end},
                "nmId": nm_id,
                "searchTexts": search_texts,
            })),
        )
        .await
    }

    /// Returns the minimum read-only campaign bids for the requested products
    /// and placements. It cannot reach the neighboring bid mutation route.
    pub async fn promotion_minimum_bids(
        &self,
        account: &str,
        advert_id: u64,
        nm_ids: Vec<u64>,
        payment_type: String,
        placement_types: Vec<String>,
    ) -> Result<Value, WbError> {
        validate_unsigned_id(advert_id, "advert_id", Some(MAX_WB_SIGNED_ID))?;
        validate_positive_unique_ids(
            &nm_ids,
            MAX_PROMOTION_BID_NM_IDS,
            "nm_ids",
            Some(MAX_WB_SIGNED_ID),
        )?;
        validate_payment_type(Some(&payment_type))?;
        validate_placement_types(&placement_types)?;
        self.request(
            account,
            Method::POST,
            PROMOTION_MINIMUM_BIDS_PATH,
            None,
            Some(serde_json::json!({
                "advert_id": advert_id,
                "nm_ids": nm_ids,
                "payment_type": payment_type,
                "placement_types": placement_types,
            })),
        )
        .await
    }

    /// Returns recommended bids for one campaign/product pair.
    pub async fn promotion_recommended_bids(
        &self,
        account: &str,
        advert_id: u64,
        nm_id: u64,
    ) -> Result<Value, WbError> {
        validate_unsigned_id(advert_id, "advert_id", Some(MAX_WB_SIGNED_ID))?;
        validate_unsigned_id(nm_id, "nm_id", Some(MAX_WB_SIGNED_ID))?;
        self.request(
            account,
            Method::GET,
            PROMOTION_RECOMMENDATIONS_PATH,
            Some(vec![
                ("nmId", nm_id.to_string()),
                ("advertId", advert_id.to_string()),
            ]),
            None,
        )
        .await
    }

    /// Returns existing bids for a bounded set of campaign/product pairs.
    pub async fn promotion_search_cluster_bids(
        &self,
        account: &str,
        items: Vec<(u64, u64)>,
    ) -> Result<Value, WbError> {
        validate_bid_items(&items)?;
        let items = items
            .into_iter()
            .map(|(advert_id, nm_id)| {
                serde_json::json!({
                    "advert_id": advert_id,
                    "nm_id": nm_id,
                })
            })
            .collect::<Vec<_>>();
        self.request(
            account,
            Method::POST,
            PROMOTION_CLUSTER_BIDS_PATH,
            None,
            Some(serde_json::json!({"items": items})),
        )
        .await
    }

    async fn dated_tariff(
        &self,
        account: &str,
        path: &'static str,
        date: String,
    ) -> Result<Value, WbError> {
        self.request(account, Method::GET, path, Some(vec![("date", date)]), None)
            .await
    }

    async fn statistics_report(
        &self,
        account: &str,
        path: &'static str,
        date_from: String,
        flag: u8,
    ) -> Result<Value, WbError> {
        self.request(
            account,
            Method::GET,
            path,
            Some(vec![("dateFrom", date_from), ("flag", flag.to_string())]),
            None,
        )
        .await
    }

    /// Drives [`Self::request`] with an arbitrary method and path so the
    /// read-only guard can be exercised. Public methods above are allowlisted
    /// allowlisted by construction and cannot reach the denial branch.
    #[cfg(test)]
    pub(crate) async fn request_for_test(
        &self,
        account: &str,
        method: Method,
        path: &str,
    ) -> Result<Value, WbError> {
        self.request(account, method, path, None, None).await
    }

    #[allow(clippy::too_many_arguments)]
    async fn request_with_retries(
        &self,
        account: &str,
        method: Method,
        endpoint: &'static str,
        request_class: RequestClass,
        limiter: &TokenLimiter,
        url: String,
        authorization: HeaderValue,
        payload: Option<Value>,
        deadline: TokioInstant,
    ) -> Result<Option<Value>, WbError> {
        let context = AttemptContext {
            account,
            deadline,
            method: &method,
            endpoint,
            request_class,
            limiter,
            url: &url,
            authorization: &authorization,
            payload: payload.as_ref(),
        };
        let mut attempt = 1;
        let mut preceding_retry_error = None;
        loop {
            let retry = preceding_retry_error.is_some();
            let outcome =
                match timeout_at(deadline, self.request_attempt(context, attempt, retry)).await {
                    Err(_) => {
                        return Err(preceding_retry_error.unwrap_or(WbError::DeadlineExceeded));
                    }
                    Ok(Err(error)) if is_local_admission_error(&error) => {
                        return Err(preceding_retry_error.take().unwrap_or(error));
                    }
                    Ok(Err(error)) => return Err(error),
                    Ok(Ok(outcome)) => outcome,
                };
            match outcome {
                AttemptOutcome::Complete(value) => return Ok(Some(value)),
                AttemptOutcome::NoContent => return Ok(None),
                AttemptOutcome::Retry { delay, error } => {
                    // A timed-out quota-state read means no retry can fit. Map
                    // it to an impossible wait so the shared fit check below
                    // preserves the causal upstream error through one path.
                    let ready_in =
                        timeout_at(deadline, context.limiter.ready_in(context.request_class))
                            .await
                            .unwrap_or(Duration::MAX);
                    let remaining = deadline.saturating_duration_since(TokioInstant::now());
                    if !retry_wait_fits_deadline(remaining, delay, ready_in) {
                        return Err(error);
                    }
                    preceding_retry_error = Some(error);
                    // The strict fit check proves this sleep's deadline is
                    // earlier than the logical deadline. Tokio polls the inner
                    // sleep first even if scheduling wakes both timers late,
                    // so wrapping it in `timeout_at` had an unreachable error
                    // branch. The next attempt remains bounded by the outer
                    // `timeout_at(deadline, request_attempt(...))` above.
                    sleep(delay).await;
                    attempt += 1;
                }
            }
        }
    }
}

fn retry_wait_fits_deadline(
    remaining: Duration,
    retry_delay: Duration,
    quota_wait: Duration,
) -> bool {
    retry_delay.max(quota_wait) < remaining
}

const fn is_local_admission_error(error: &WbError) -> bool {
    matches!(
        error,
        WbError::LocalRateLimited { .. } | WbError::Overloaded
    )
}

fn classify_http_status(
    status: StatusCode,
    request_id: Option<String>,
    retry_after: Option<Duration>,
    diagnostic: String,
) -> WbError {
    match status {
        StatusCode::UNAUTHORIZED => WbError::Unauthorized { request_id },
        StatusCode::PAYMENT_REQUIRED => WbError::SubscriptionRequired { request_id },
        StatusCode::FORBIDDEN => WbError::Forbidden { request_id },
        StatusCode::TOO_MANY_REQUESTS => WbError::RateLimited {
            request_id,
            retry_after,
        },
        _ => WbError::Api {
            status,
            request_id,
            diagnostic,
        },
    }
}

fn transport_failure_outcome(
    context: AttemptContext<'_>,
    attempt: usize,
    started: Instant,
    source: reqwest::Error,
    policy: &ClientPolicy,
) -> Result<AttemptOutcome, WbError> {
    let error = classify_transport_error(source, None);
    let will_retry = context.request_class.allows_automatic_retry()
        && is_retriable_transport(error.kind())
        && attempt < policy.max_attempts;
    trace_transport_failure(
        context.account,
        context.endpoint,
        attempt,
        started,
        &error,
        will_retry,
    );
    if will_retry {
        Ok(AttemptOutcome::Retry {
            delay: retry_delay(attempt, None, policy),
            error,
        })
    } else {
        Err(error)
    }
}

#[cfg(test)]
mod tests;
