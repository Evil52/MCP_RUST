use crate::origin::Origin;
use crate::seller_oauth::{OAuthError, SecretToken, SellerGrant};
mod oauth;
mod proxy;
mod quota;
mod routes;
use routes::Route;
pub use routes::{READ_ONLY_ENDPOINT_ALLOWLIST, is_read_only_request_allowed};

use std::{
    collections::BTreeMap,
    fmt,
    sync::Arc,
    time::{Duration, Instant},
};

use reqwest::{
    Client, Method, Proxy, Response, StatusCode,
    header::{AUTHORIZATION, HeaderMap, HeaderValue},
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use thiserror::Error;
use tokio::sync::{Mutex, OwnedMutexGuard, Semaphore, SemaphorePermit};
use zeroize::Zeroizing;

use mcp_marketplace_types::{PerformanceCredentials, StoreId};
use mcp_transport::{
    bounded_body::{BoundedBodyError, read_bounded},
    marketplace_quota::{QuotaError, SharedQuota},
};

const TOKEN_PATH: &str = "/api/client/token";
pub const CAMPAIGNS_PATH: &str = "/api/client/campaign";
pub const DAILY_STATS_PATH: &str = "/api/client/statistics/daily/json";
pub const EXPENSES_PATH: &str = "/api/client/statistics/expense/json";
pub const LIMITS_PATH: &str = "/api/client/limits/list";
pub const PRODUCT_SKU_STATS_PATH: &str = "/api/client/statistics/products/sku";
pub const CAMPAIGN_OBJECTS_PATH_TEMPLATE: &str = "/api/client/campaign/{campaignId}/objects";
pub const CAMPAIGN_PRODUCTS_PATH_TEMPLATE: &str = "/api/client/campaign/{campaignId}/v2/products";
const CAMPAIGN_RESOURCE_PREFIX: &str = "/api/client/campaign/";
const MAX_RESPONSE_BODY_BYTES: usize = 2 * 1_048_576;
const MAX_TOKEN_BODY_BYTES: usize = 64 * 1_024;
const MAX_ACCESS_TOKEN_BYTES: usize = 16 * 1_024;
const MAX_TOKEN_LIFETIME: Duration = Duration::from_hours(24);
const MAX_CONNECT_TIMEOUT: Duration = Duration::from_secs(5);
const TOKEN_EXPIRY_SKEW: Duration = Duration::from_secs(60);
/// How long a failed token request suppresses further attempts.
///
/// OAuth has its own concurrency limit so refreshes do not occupy business
/// request capacity. A failure cooldown also suppresses queued single-flight
/// callers after an error or cancellation. The deployment quota, when enabled,
/// coordinates OAuth attempts across processes.
const TOKEN_FAILURE_COOLDOWN: Duration = Duration::from_secs(30);
const MIN_REQUEST_INTERVAL: Duration = Duration::from_secs(1);
const MAX_IN_FLIGHT_PER_CLIENT: usize = 2;
const MAX_GLOBAL_IN_FLIGHT: usize = 8;
const MAX_OAUTH_IN_FLIGHT: usize = 2;
const MAX_REQUEST_ID_BYTES: usize = 128;

#[derive(Debug, Clone)]
pub struct CampaignsQuery {
    pub campaign_ids: Vec<u64>,
    pub adv_object_type: Option<&'static str>,
    pub state: Option<&'static str>,
    pub page: u32,
    pub page_size: u32,
}

#[derive(Debug, Clone)]
pub struct StatisticsQuery {
    pub campaign_ids: Vec<u64>,
    pub date_from: String,
    pub date_to: String,
}

#[derive(Debug, Clone)]
pub struct CampaignProductsQuery {
    pub page: u64,
    pub page_size: u64,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct SkuStatisticsQuery {
    pub campaign_ids: Vec<u64>,
    pub date_from: String,
    pub date_to: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PerformanceErrorKind {
    EndpointNotAllowed,
    MissingCredentials,
    Unauthorized,
    Forbidden,
    RateLimited,
    Http,
    Timeout,
    Network,
    Overloaded,
    InvalidJson,
    InvalidToken,
    TokenUnavailable,
    ResponseTooLarge,
}

#[derive(Debug, Error)]
pub enum PerformanceClientBuildError {
    #[error("не удалось создать HTTP-клиент Ozon Performance")]
    Http(#[source] reqwest::Error),
    #[error("Performance client_id должен быть уникален для одного магазина")]
    SharedClientId,
}

impl PerformanceErrorKind {
    #[must_use]
    pub const fn code(self) -> &'static str {
        match self {
            Self::EndpointNotAllowed => "endpoint_not_allowed",
            Self::MissingCredentials => "missing_credentials",
            Self::Unauthorized => "unauthorized",
            Self::Forbidden => "forbidden",
            Self::RateLimited => "rate_limited",
            Self::Http => "upstream_http_error",
            Self::Timeout => "timeout",
            Self::Network => "network_error",
            Self::Overloaded => "local_overloaded",
            Self::InvalidJson => "invalid_json",
            Self::InvalidToken => "invalid_token_response",
            Self::TokenUnavailable => "token_endpoint_cooldown",
            Self::ResponseTooLarge => "response_too_large",
        }
    }
}

#[derive(Error)]
pub enum PerformanceError {
    #[error("запрос {method} {path} отсутствует в read-only allowlist Ozon Performance API")]
    EndpointNotAllowed { method: Method, path: String },
    #[error("для магазина {0} не настроены Performance Client ID и Client Secret")]
    MissingCredentials(StoreId),
    #[error("запрос отклонён политикой бюджета")]
    BudgetDenied,
    #[error("доступ OAuth Ozon недоступен")]
    ConsentUnavailable,
    #[error("Ozon Performance API отклонил авторизацию (HTTP 401, request-id: {request_id:?})")]
    Unauthorized { request_id: Option<String> },
    #[error("доступ к Ozon Performance API запрещён (HTTP 403, request-id: {request_id:?})")]
    Forbidden { request_id: Option<String> },
    #[error(
        "запрос Ozon Performance API ограничен квотой (request-id: {request_id:?}, retry-after: {retry_after:?})"
    )]
    RateLimited {
        request_id: Option<String>,
        retry_after: Option<Duration>,
    },
    #[error("Ozon Performance API вернул HTTP {status} (request-id: {request_id:?})")]
    Api {
        status: StatusCode,
        request_id: Option<String>,
        retry_after: Option<Duration>,
    },
    #[error("истёк таймаут запроса к Ozon Performance API")]
    Timeout,
    #[error("сетевая ошибка при обращении к Ozon Performance API")]
    Network,
    #[error("локальный лимит параллельных запросов Ozon Performance API исчерпан")]
    Overloaded,
    #[error("Ozon Performance shared quota: {0}")]
    SharedQuota(#[from] QuotaError),
    #[error("Ozon Performance API вернул некорректный JSON (request-id: {request_id:?})")]
    InvalidJson {
        request_id: Option<String>,
        #[source]
        source: serde_json::Error,
    },
    #[error("Ozon Performance API вернул некорректный OAuth token response")]
    InvalidToken,
    #[error(
        "запрос токена Ozon Performance API отложен после недавней ошибки \
         ({previous})"
    )]
    TokenUnavailable { previous: &'static str },
    #[error(
        "ответ Ozon Performance API превышает лимит {limit_bytes} байт (получено: {actual_bytes:?}, request-id: {request_id:?})"
    )]
    ResponseTooLarge {
        limit_bytes: usize,
        actual_bytes: Option<u64>,
        request_id: Option<String>,
    },
}

impl fmt::Debug for PerformanceError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("PerformanceError")
            .field("kind", &self.kind())
            .field("message", &self.to_string())
            .finish_non_exhaustive()
    }
}

impl PerformanceError {
    #[must_use]
    pub const fn kind(&self) -> PerformanceErrorKind {
        match self {
            Self::EndpointNotAllowed { .. } => PerformanceErrorKind::EndpointNotAllowed,
            Self::MissingCredentials(_) => PerformanceErrorKind::MissingCredentials,
            Self::Unauthorized { .. } | Self::ConsentUnavailable => {
                PerformanceErrorKind::Unauthorized
            }
            Self::Forbidden { .. } | Self::BudgetDenied => PerformanceErrorKind::Forbidden,
            Self::RateLimited { .. } | Self::SharedQuota(QuotaError::Limited { .. }) => {
                PerformanceErrorKind::RateLimited
            }
            Self::Api { .. } => PerformanceErrorKind::Http,
            Self::Timeout => PerformanceErrorKind::Timeout,
            Self::Network => PerformanceErrorKind::Network,
            Self::Overloaded | Self::SharedQuota(_) => PerformanceErrorKind::Overloaded,
            Self::InvalidJson { .. } => PerformanceErrorKind::InvalidJson,
            Self::InvalidToken => PerformanceErrorKind::InvalidToken,
            Self::TokenUnavailable { .. } => PerformanceErrorKind::TokenUnavailable,
            Self::ResponseTooLarge { .. } => PerformanceErrorKind::ResponseTooLarge,
        }
    }

    #[must_use]
    pub fn request_id(&self) -> Option<&str> {
        match self {
            Self::Unauthorized { request_id }
            | Self::Forbidden { request_id }
            | Self::RateLimited { request_id, .. }
            | Self::Api { request_id, .. }
            | Self::InvalidJson { request_id, .. }
            | Self::ResponseTooLarge { request_id, .. } => request_id.as_deref(),
            Self::EndpointNotAllowed { .. }
            | Self::SharedQuota(_)
            | Self::BudgetDenied
            | Self::ConsentUnavailable
            | Self::MissingCredentials(_)
            | Self::Timeout
            | Self::Network
            | Self::Overloaded
            | Self::InvalidToken
            | Self::TokenUnavailable { .. } => None,
        }
    }
}

struct CachedToken {
    value: Arc<SecretToken>,
    refresh_at: Instant,
}

impl fmt::Debug for CachedToken {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("CachedToken")
            .field("value", &"[REDACTED]")
            .field("refresh_at", &self.refresh_at)
            .finish()
    }
}

#[derive(Debug)]
/// Suppresses token requests for a while after one fails.
struct TokenCooldown {
    until: Instant,
    /// The stable code of the failure that opened the cooldown, reported to
    /// callers refused during it so the cause is never guessed at.
    previous: &'static str,
}

#[derive(Debug, Default)]
struct TokenSlot {
    cached: Option<CachedToken>,
    cooldown: Option<TokenCooldown>,
}

/// Shared request-start boundary for one Ozon Performance credential scope.
///
/// The read and write clients are deliberately separate capability objects,
/// but Ozon applies pacing to the underlying `Client-Id`.  A guard runtime
/// therefore injects the same arbiter into both clients.  Read requests claim
/// short start slots; a write keeps an exclusive guard from its final durable
/// permit through the HTTP result, so another read cannot slip between the
/// write marker and the actual mutation.
#[derive(Debug, Clone)]
pub struct PerformanceRequestPacer {
    next_allowed: Arc<Mutex<Instant>>,
}

impl PerformanceRequestPacer {
    #[must_use]
    pub fn new() -> Self {
        Self {
            next_allowed: Arc::new(Mutex::new(Instant::now())),
        }
    }

    async fn wait_until_ready(&self) {
        loop {
            let wait = {
                let next_allowed = self.next_allowed.lock().await;
                next_allowed.saturating_duration_since(Instant::now())
            };
            if wait.is_zero() {
                return;
            }
            tokio::time::sleep(wait).await;
        }
    }

    async fn try_reserve_request_slot(&self) -> Option<tokio::sync::MutexGuard<'_, Instant>> {
        let next = self.next_allowed.lock().await;
        (*next <= Instant::now()).then_some(next)
    }

    #[cfg(test)]
    async fn try_claim_request_slot(&self, interval: Duration) -> bool {
        let Some(mut slot) = self.try_reserve_request_slot().await else {
            return false;
        };
        *slot = Instant::now() + interval;
        true
    }

    /// Reserves the credential scope for a mutation. The returned guard must
    /// remain alive through the marketplace write result.
    pub async fn reserve_write(&self) -> PerformanceWritePacingGuard {
        let mut next_allowed = Arc::clone(&self.next_allowed).lock_owned().await;
        let wait = next_allowed.saturating_duration_since(Instant::now());
        if !wait.is_zero() {
            tokio::time::sleep(wait).await;
        }
        // The caller records the real request-start boundary immediately
        // before polling the HTTP send future.
        *next_allowed = Instant::now();
        PerformanceWritePacingGuard { next_allowed }
    }
}

impl Default for PerformanceRequestPacer {
    fn default() -> Self {
        Self::new()
    }
}

/// Exclusive write-side claim on a shared Performance pacing boundary.
pub struct PerformanceWritePacingGuard {
    next_allowed: OwnedMutexGuard<Instant>,
}

impl PerformanceWritePacingGuard {
    /// Records when the write request is about to start. Readers remain
    /// excluded until this guard is dropped after the write result.
    pub fn mark_request_started(&mut self, interval: Duration) {
        *self.next_allowed = Instant::now() + interval;
    }
}

struct AccountCredentials {
    client_id: Zeroizing<String>,
    client_secret: Zeroizing<String>,
}

impl fmt::Debug for AccountCredentials {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("AccountCredentials([REDACTED])")
    }
}

#[derive(Debug)]
struct AccountState {
    store: StoreId,
    grant: Option<SellerGrant>,
    credentials: AccountCredentials,
    token: Mutex<TokenSlot>,
    pacing: PerformanceRequestPacer,
    api_cooldown: quota::ResponseCooldown,
    oauth_cooldown: quota::ResponseCooldown,
    in_flight: Semaphore,
    statistics_in_flight: Semaphore,
}

impl AccountState {
    fn new(
        store: StoreId,
        credentials: PerformanceCredentials,
        pacing: PerformanceRequestPacer,
    ) -> Self {
        Self {
            store,
            grant: None,
            credentials: AccountCredentials {
                client_id: Zeroizing::new(credentials.client_id),
                client_secret: Zeroizing::new(credentials.client_secret),
            },
            token: Mutex::new(TokenSlot::default()),
            pacing,
            api_cooldown: quota::ResponseCooldown::default(),
            oauth_cooldown: quota::ResponseCooldown::default(),
            in_flight: Semaphore::new(MAX_IN_FLIGHT_PER_CLIENT),
            statistics_in_flight: Semaphore::new(1),
        }
    }

    async fn wait_until_ready(&self) {
        self.pacing.wait_until_ready().await;
    }

    #[cfg(test)]
    async fn try_claim_request_slot(&self, interval: Duration) -> bool {
        self.pacing.try_claim_request_slot(interval).await
    }
}

struct RequestPermits<'a> {
    _global: SemaphorePermit<'a>,
    _account: SemaphorePermit<'a>,
    _statistics: Option<SemaphorePermit<'a>>,
}

enum RequestAttempt {
    Complete(Value),
    Unauthorized { request_id: Option<String> },
}

#[derive(Debug, Clone)]
pub struct PerformanceClient {
    http: Client,
    origin: Origin,
    interval: Duration,
    logical_timeout: Duration,
    accounts: Arc<BTreeMap<StoreId, Arc<AccountState>>>,
    global_in_flight: Arc<Semaphore>,
    oauth_in_flight: Arc<Semaphore>,
    shared_quota: SharedQuota,
    budget: mcp_transport::meter::Budget,
}

impl PerformanceClient {
    /// Share the tenant's request budget across this client's attempts.
    #[must_use]
    pub fn with_budget(mut self, budget: mcp_transport::meter::Budget) -> Self {
        self.budget = budget;
        self
    }

    /// Use the seller's grant for Performance with no client credentials fallback.
    pub fn new_oauth(
        timeout: Duration,
        grants: BTreeMap<StoreId, SellerGrant>,
    ) -> Result<Self, OAuthError> {
        Self::oauth_at(Origin::Performance, timeout, grants)
    }

    pub(crate) fn oauth_at(
        origin: Origin,
        timeout: Duration,
        grants: BTreeMap<StoreId, SellerGrant>,
    ) -> Result<Self, OAuthError> {
        SellerGrant::validate_map(&grants)?;
        let credentials = grants
            .iter()
            .map(|(store, grant)| {
                (
                    store.clone(),
                    PerformanceCredentials {
                        client_id: grant.seller_id().to_owned(),
                        client_secret: String::new(),
                    },
                )
            })
            .collect();
        let mut client = Self::build(
            origin,
            timeout,
            MIN_REQUEST_INTERVAL,
            credentials,
            concat!("mcp-ozon/", env!("CARGO_PKG_VERSION")),
            None,
            None,
        )
        .map_err(|_| OAuthError::Configuration)?;
        let accounts = Arc::get_mut(&mut client.accounts).ok_or(OAuthError::Configuration)?;
        for (store, grant) in grants {
            let state = accounts
                .get_mut(&store)
                .and_then(Arc::get_mut)
                .ok_or(OAuthError::Configuration)?;
            state.grant = Some(grant);
        }
        Ok(client)
    }

    pub fn new(
        timeout: Duration,
        credentials: BTreeMap<StoreId, PerformanceCredentials>,
    ) -> Result<Self, PerformanceClientBuildError> {
        Self::build(
            Origin::Performance,
            timeout,
            MIN_REQUEST_INTERVAL,
            credentials,
            concat!("mcp-ozon/", env!("CARGO_PKG_VERSION")),
            None,
            None,
        )
    }

    /// Builds an unconfigured client with the fixed production HTTP settings.
    ///
    /// # Panics
    ///
    /// Panics if `reqwest` rejects the crate's fixed HTTP client settings.
    #[must_use]
    pub fn empty(timeout: Duration) -> Self {
        Self::new(timeout, BTreeMap::new()).expect("fixed reqwest client configuration is valid")
    }

    fn build(
        origin: Origin,
        timeout: Duration,
        interval: Duration,
        credentials: BTreeMap<StoreId, PerformanceCredentials>,
        user_agent: &str,
        explicit_https_proxy: Option<&str>,
        shared_pacing: Option<&PerformanceRequestPacer>,
    ) -> Result<Self, PerformanceClientBuildError> {
        // Take ownership before any fallible setup so errors wipe all accounts.
        let mut accounts = BTreeMap::new();
        for (store, credentials) in credentials {
            let pacing = shared_pacing.cloned().unwrap_or_default();
            accounts.insert(
                store.clone(),
                Arc::new(AccountState::new(store, credentials, pacing)),
            );
        }
        let mut client_ids = std::collections::BTreeSet::new();
        if accounts
            .values()
            .any(|state| !client_ids.insert(state.credentials.client_id.as_str()))
        {
            return Err(PerformanceClientBuildError::SharedClientId);
        }
        let http = origin
            .client_builder()
            .timeout(timeout)
            .connect_timeout(timeout.min(MAX_CONNECT_TIMEOUT))
            .user_agent(user_agent)
            .pool_idle_timeout(Duration::from_secs(90))
            .pool_max_idle_per_host(MAX_GLOBAL_IN_FLIGHT)
            .tcp_keepalive(Duration::from_secs(60))
            .http2_adaptive_window(true);
        let http = match explicit_https_proxy {
            Some(proxy_url) => {
                http.proxy(Proxy::https(proxy_url).map_err(PerformanceClientBuildError::Http)?)
            }
            None => http,
        }
        .build()
        .map_err(PerformanceClientBuildError::Http)?;
        Ok(Self {
            http,
            origin,
            interval,
            logical_timeout: timeout,
            accounts: Arc::new(accounts),
            global_in_flight: Arc::new(Semaphore::new(MAX_GLOBAL_IN_FLIGHT)),
            oauth_in_flight: Arc::new(Semaphore::new(MAX_OAUTH_IN_FLIGHT)),
            shared_quota: SharedQuota::from_env(),
            budget: mcp_transport::meter::Budget::default(),
        })
    }

    #[cfg(any(test, feature = "test-support"))]
    #[doc(hidden)]
    #[must_use]
    pub fn new_for_test(
        base_url: impl AsRef<str>,
        timeout: Duration,
        credentials: BTreeMap<StoreId, PerformanceCredentials>,
    ) -> Self {
        Self::build(
            Origin::fixture(base_url.as_ref()).expect("loopback fixture address"),
            timeout,
            Duration::ZERO,
            credentials,
            "mcp-ozon-test",
            None,
            None,
        )
        .unwrap()
    }

    #[must_use]
    pub fn is_configured(&self, store: &StoreId) -> bool {
        self.accounts.contains_key(store)
    }

    pub async fn campaigns(
        &self,
        store: &StoreId,
        query: CampaignsQuery,
    ) -> Result<Value, PerformanceError> {
        let mut pairs = Vec::with_capacity(query.campaign_ids.len() + 4);
        for campaign_id in query.campaign_ids {
            pairs.push(("campaignIds", campaign_id.to_string()));
        }
        if let Some(value) = query.adv_object_type {
            pairs.push(("advObjectType", value.to_owned()));
        }
        if let Some(value) = query.state {
            pairs.push(("state", value.to_owned()));
        }
        pairs.push(("page", query.page.to_string()));
        pairs.push(("pageSize", query.page_size.to_string()));
        self.get(store, CAMPAIGNS_PATH, pairs).await
    }

    pub async fn limits(&self, store: &StoreId) -> Result<Value, PerformanceError> {
        self.get(store, LIMITS_PATH, Vec::new()).await
    }

    pub async fn campaign_objects(
        &self,
        store: &StoreId,
        campaign_id: u64,
    ) -> Result<Value, PerformanceError> {
        let path = format!("{CAMPAIGN_RESOURCE_PREFIX}{campaign_id}/objects");
        self.get(store, &path, Vec::new()).await
    }

    pub async fn campaign_products(
        &self,
        store: &StoreId,
        campaign_id: u64,
        query: CampaignProductsQuery,
    ) -> Result<Value, PerformanceError> {
        let path = format!("{CAMPAIGN_RESOURCE_PREFIX}{campaign_id}/v2/products");
        self.get(
            store,
            &path,
            vec![
                ("page", query.page.to_string()),
                ("pageSize", query.page_size.to_string()),
            ],
        )
        .await
    }

    pub async fn sku_statistics(
        &self,
        store: &StoreId,
        query: SkuStatisticsQuery,
    ) -> Result<Value, PerformanceError> {
        self.post(store, PRODUCT_SKU_STATS_PATH, json!(query)).await
    }

    pub async fn daily_statistics(
        &self,
        store: &StoreId,
        query: StatisticsQuery,
    ) -> Result<Value, PerformanceError> {
        self.statistics(store, DAILY_STATS_PATH, query).await
    }

    pub async fn expenses(
        &self,
        store: &StoreId,
        query: StatisticsQuery,
    ) -> Result<Value, PerformanceError> {
        self.statistics(store, EXPENSES_PATH, query).await
    }

    async fn statistics(
        &self,
        store: &StoreId,
        path: &'static str,
        query: StatisticsQuery,
    ) -> Result<Value, PerformanceError> {
        let mut pairs = Vec::with_capacity(query.campaign_ids.len() + 2);
        for campaign_id in query.campaign_ids {
            pairs.push(("campaignIds", campaign_id.to_string()));
        }
        pairs.push(("dateFrom", query.date_from));
        pairs.push(("dateTo", query.date_to));
        self.get(store, path, pairs).await
    }

    async fn get(
        &self,
        store: &StoreId,
        path: &str,
        query: Vec<(&'static str, String)>,
    ) -> Result<Value, PerformanceError> {
        self.request(Method::GET, store, path, query, None).await
    }

    async fn post(
        &self,
        store: &StoreId,
        path: &str,
        body: Value,
    ) -> Result<Value, PerformanceError> {
        self.request(Method::POST, store, path, Vec::new(), Some(body))
            .await
    }

    async fn request(
        &self,
        method: Method,
        store: &StoreId,
        path: &str,
        query: Vec<(&'static str, String)>,
        body: Option<Value>,
    ) -> Result<Value, PerformanceError> {
        let route = Route::new(method, path)?;
        tokio::time::timeout(
            self.logical_timeout,
            self.request_within_deadline(&route, store, query, body),
        )
        .await
        .map_err(|_| PerformanceError::Timeout)?
    }

    async fn request_within_deadline(
        &self,
        route: &Route<'_>,
        store: &StoreId,
        query: Vec<(&'static str, String)>,
        body: Option<Value>,
    ) -> Result<Value, PerformanceError> {
        let state = self
            .accounts
            .get(store)
            .ok_or_else(|| PerformanceError::MissingCredentials(store.clone()))?;

        state.api_cooldown.check().await?;

        // Preserve fail-fast overload semantics without retaining any permit
        // while OAuth single-flight or account pacing may wait.
        drop(self.try_request_permits(state, route.path)?);

        let token = self.access_token(state).await?;
        match self
            .request_attempt(state, route, &query, body.as_ref(), token.as_str())
            .await?
        {
            RequestAttempt::Complete(value) => return Ok(value),
            RequestAttempt::Unauthorized { .. } => {}
        }

        if let Some(grant) = &state.grant {
            grant
                .invalidate(token.as_str())
                .await
                .map_err(|_| PerformanceError::ConsentUnavailable)?;
        } else {
            self.invalidate_token_if_current(state, token.as_str())
                .await;
        }
        drop(token);
        let refreshed_token = self.access_token(state).await?;
        match self
            .request_attempt(
                state,
                route,
                &query,
                body.as_ref(),
                refreshed_token.as_str(),
            )
            .await?
        {
            RequestAttempt::Complete(value) => Ok(value),
            RequestAttempt::Unauthorized { request_id } => {
                Err(PerformanceError::Unauthorized { request_id })
            }
        }
    }

    fn try_request_permits<'a>(
        &'a self,
        state: &'a AccountState,
        path: &str,
    ) -> Result<RequestPermits<'a>, PerformanceError> {
        let global = self
            .global_in_flight
            .try_acquire()
            .map_err(|_| PerformanceError::Overloaded)?;
        let account = state
            .in_flight
            .try_acquire()
            .map_err(|_| PerformanceError::Overloaded)?;
        let statistics = if matches!(
            path,
            DAILY_STATS_PATH | EXPENSES_PATH | PRODUCT_SKU_STATS_PATH
        ) {
            Some(
                state
                    .statistics_in_flight
                    .try_acquire()
                    .map_err(|_| PerformanceError::Overloaded)?,
            )
        } else {
            None
        };
        Ok(RequestPermits {
            _global: global,
            _account: account,
            _statistics: statistics,
        })
    }

    async fn request_attempt(
        &self,
        state: &AccountState,
        route: &Route<'_>,
        query: &[(&'static str, String)],
        body: Option<&Value>,
        token: &str,
    ) -> Result<RequestAttempt, PerformanceError> {
        let request = self.prepare_request(&route.method, route.path, query, body, token)?;
        loop {
            state.api_cooldown.check().await?;
            state.wait_until_ready().await;
            let permits = self.try_request_permits(state, route.path)?;

            // Another ready waiter may have claimed the account slot between
            // the non-blocking readiness check and permit acquisition. Never
            // sleep while retaining scarce network capacity: release and retry.
            let Some(mut slot) = state.pacing.try_reserve_request_slot().await else {
                drop(permits);
                continue;
            };
            let receipt = self.prepare_api_request(state, route.label).await?;
            // A sibling may have been throttled while the charge was being
            // saved. A confirmed local veto no longer needs network capacity.
            if let Err(veto) = state.api_cooldown.check().await {
                drop(slot);
                drop(permits);
                if !receipt.cancel_before_send().await {
                    return Err(PerformanceError::BudgetDenied);
                }
                return Err(veto);
            }
            drop(receipt);
            *slot = Instant::now() + self.interval;
            drop(slot);
            let response = request
                .send()
                .await
                .map_err(|error| classify_transport(&error))?;
            self.defer_shared_response(state, "api", &response).await?;
            if response.status() == StatusCode::UNAUTHORIZED {
                let request_id = safe_request_id(response.headers());
                drop(response);
                drop(permits);
                return Ok(RequestAttempt::Unauthorized { request_id });
            }

            let result = decode_json(response, MAX_RESPONSE_BODY_BYTES)
                .await
                .map(RequestAttempt::Complete);
            drop(permits);
            return result;
        }
    }

    fn prepare_request(
        &self,
        method: &Method,
        path: &str,
        query: &[(&'static str, String)],
        body: Option<&Value>,
        token: &str,
    ) -> Result<reqwest::RequestBuilder, PerformanceError> {
        let mut authorization = HeaderValue::from_str(&Zeroizing::new(format!("Bearer {token}")))
            .map_err(|_| PerformanceError::InvalidToken)?;
        authorization.set_sensitive(true);
        let mut request = self
            .http
            .request(method.clone(), self.origin.url(path))
            .header(AUTHORIZATION, authorization);
        if !query.is_empty() {
            request = request.query(query);
        }
        if let Some(body) = body {
            request = request.json(body);
        }
        Ok(request)
    }
}

#[derive(Deserialize)]
struct TokenResponse {
    access_token: SecretToken,
    token_type: String,
    expires_in: u64,
}

fn classify_transport(error: &reqwest::Error) -> PerformanceError {
    if error.is_timeout() {
        PerformanceError::Timeout
    } else {
        PerformanceError::Network
    }
}

fn classify_status(
    status: StatusCode,
    request_id: Option<String>,
    retry_after: Option<Duration>,
) -> PerformanceError {
    match status {
        StatusCode::UNAUTHORIZED => PerformanceError::Unauthorized { request_id },
        StatusCode::FORBIDDEN => PerformanceError::Forbidden { request_id },
        StatusCode::TOO_MANY_REQUESTS => PerformanceError::RateLimited {
            request_id,
            retry_after,
        },
        _ => PerformanceError::Api {
            status,
            request_id,
            retry_after,
        },
    }
}

async fn decode_json(response: Response, limit: usize) -> Result<Value, PerformanceError> {
    let request_id = safe_request_id(response.headers());
    let status = response.status();
    if !status.is_success() {
        return Err(classify_status(
            status,
            request_id,
            crate::ozon::retry_after_duration(response.headers()),
        ));
    }
    let bytes = read_body(response, limit, request_id.clone()).await?;
    serde_json::from_slice(&bytes)
        .map_err(|source| PerformanceError::InvalidJson { request_id, source })
}

async fn read_body(
    mut response: Response,
    limit: usize,
    request_id: Option<String>,
) -> Result<Vec<u8>, PerformanceError> {
    read_bounded(&mut response, limit)
        .await
        .map_err(|error| match error {
            BoundedBodyError::Transport(error) => classify_transport(&error),
            BoundedBodyError::DeclaredTooLarge(bytes) => PerformanceError::ResponseTooLarge {
                limit_bytes: limit,
                actual_bytes: Some(bytes),
                request_id,
            },
            BoundedBodyError::ReceivedTooLarge(_) => PerformanceError::ResponseTooLarge {
                limit_bytes: limit,
                actual_bytes: None,
                request_id,
            },
        })
}

fn safe_request_id(headers: &HeaderMap) -> Option<String> {
    ["x-o3-trace-id", "x-request-id"]
        .iter()
        .filter_map(|name| headers.get(*name))
        .find_map(|value| {
            let value = value.to_str().ok()?.trim();
            (!value.is_empty()
                && value.len() <= MAX_REQUEST_ID_BYTES
                && value.bytes().all(|byte| {
                    byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.' | b':' | b'/')
                }))
            .then(|| value.to_owned())
        })
}

#[cfg(test)]
mod tests;
