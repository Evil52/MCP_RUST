use crate::origin::Origin;
pub use crate::origin::SELLER_API_BASE_URL;
use crate::seller_oauth::{OAuthError, SellerGrant};
mod policy;
pub use policy::{
    ANALYTICS_DATA_PATH, PREVIEW_READ_ONLY_ENDPOINT_ALLOWLIST, READ_ONLY_ENDPOINT_ALLOWLIST,
    READ_ONLY_GET_ENDPOINT_ALLOWLIST, is_read_only_endpoint_allowed,
    is_read_only_get_endpoint_allowed,
};
mod analytics_cache;
mod attempt;
mod checkpoint;
mod quota;
use analytics_cache::AnalyticsCache;

use std::{
    collections::BTreeMap,
    sync::Arc,
    time::{Duration, Instant},
};

use chrono::{DateTime, Utc};
use reqwest::{
    Client, Proxy, Response, StatusCode,
    header::{HeaderMap, RETRY_AFTER},
};
use serde_json::Value;
use tokio::{
    sync::{Mutex, Semaphore, SemaphorePermit},
    time::{Instant as TokioInstant, sleep, timeout_at},
};

use mcp_marketplace_types::{StoreCredentials, StoreId};
use mcp_transport::{
    bounded_body::{BoundedBodyError, read_bounded},
    marketplace_quota::SharedQuota,
    retry::RetryPolicy,
};

const USER_AGENT: &str = concat!("mcp-ozon/", env!("CARGO_PKG_VERSION"));
const MAX_RESPONSE_BODY_BYTES: usize = 2 * 1_048_576;
const MAX_ERROR_BODY_BYTES: usize = 4_096;
const MAX_ATTEMPTS: usize = 3;
const MAX_CONNECT_TIMEOUT: Duration = Duration::from_secs(5);
const MAX_IN_FLIGHT_REQUESTS_PER_CLIENT: usize = 16;
const MAX_GLOBAL_IN_FLIGHT_REQUESTS: usize = 32;
const MIN_REQUEST_INTERVAL: Duration = Duration::from_millis(20);
const SHARED_REQUEST_INTERVAL: Duration = Duration::from_millis(100);
// Ozon documents one Analytics request per minute. A five-second guard keeps
// rolling-window and clock-boundary implementations from seeing two departures
// inside the same vendor minute.
const ANALYTICS_REQUEST_INTERVAL: Duration = Duration::from_secs(65);
const ANALYTICS_RATE_LIMIT_BASE_COOLDOWN: Duration = Duration::from_secs(120);
const ANALYTICS_RATE_LIMIT_MAX_COOLDOWN: Duration = Duration::from_secs(3_600);
// A bounded report call may retry missing-header 429s after 2m and 4m. Longer
// vendor delays remain installed in the shared gate but are returned to the
// caller instead of holding one collection attempt for an hour.
const ANALYTICS_QUEUED_RETRY_BUDGET: Duration = Duration::from_secs(600);
// Ozon can return a one-minute Retry-After for the read-only accrual ledger.
// Reserve that bounded wait in the request deadline so the existing retry
// policy can honor the upstream cooldown instead of failing a complete daily
// report immediately.
const FINANCE_ACCRUAL_RETRY_ALLOWANCE: Duration = Duration::from_secs(60);
const BASE_RETRY_DELAY: Duration = Duration::from_millis(100);
const MAX_RETRY_DELAY: Duration = Duration::from_secs(5);
const MAX_TOTAL_RETRY_OVERHEAD: Duration = Duration::from_secs(5);
// Ozon retries inside a five-second total overhead budget, so its ceiling is
// far below the Wildberries one. The shared policy keeps that difference
// explicit instead of implying it through module constants.
const RETRY_POLICY: RetryPolicy = RetryPolicy::new(MAX_ATTEMPTS, BASE_RETRY_DELAY, MAX_RETRY_DELAY);
const MAX_REQUEST_ID_BYTES: usize = 128;
const POOL_IDLE_TIMEOUT: Duration = Duration::from_secs(90);
const TCP_KEEPALIVE: Duration = Duration::from_secs(60);
const HTTP2_KEEP_ALIVE_INTERVAL: Duration = Duration::from_secs(30);

mod error;
pub use error::{OzonError, OzonErrorKind};

#[derive(Debug)]
struct RateLimiter {
    next_allowed: Mutex<Instant>,
    analytics_next_allowed: Mutex<Instant>,
    search_next_allowed: Mutex<Instant>,
    analytics_rate_limit_strikes: Mutex<u8>,
    in_flight: Semaphore,
    #[cfg(test)]
    before_claim: Mutex<
        Option<(
            tokio::sync::oneshot::Sender<()>,
            tokio::sync::oneshot::Receiver<()>,
        )>,
    >,
}

impl RateLimiter {
    fn new() -> Self {
        Self {
            next_allowed: Mutex::new(Instant::now()),
            analytics_next_allowed: Mutex::new(Instant::now()),
            search_next_allowed: Mutex::new(Instant::now()),
            analytics_rate_limit_strikes: Mutex::new(0),
            in_flight: Semaphore::new(MAX_IN_FLIGHT_REQUESTS_PER_CLIENT),
            #[cfg(test)]
            before_claim: Mutex::new(None),
        }
    }

    /// Waits until a departure could be claimed without consuming it.
    ///
    /// Network permits are acquired only after this returns, so a paced caller
    /// cannot reserve scarce HTTP capacity while it sleeps.
    #[cfg(test)]
    async fn wait_until_ready_for(&self, path: &str) {
        loop {
            let wait = self.ready_in_for(path).await;
            if wait.is_zero() {
                return;
            }
            sleep(wait).await;
        }
    }

    async fn ready_in_for(&self, path: &str) -> Duration {
        let now = Instant::now();
        let general_wait = self
            .next_allowed
            .lock()
            .await
            .saturating_duration_since(now);
        let analytics_wait = if path == ANALYTICS_DATA_PATH {
            self.analytics_next_allowed
                .lock()
                .await
                .saturating_duration_since(now)
        } else if policy::is_search_path(path) {
            self.search_next_allowed
                .lock()
                .await
                .saturating_duration_since(now)
        } else {
            Duration::ZERO
        };
        general_wait.max(analytics_wait)
    }

    #[cfg(test)]
    async fn wait_until_ready(&self) {
        self.wait_until_ready_for("").await;
    }

    /// Atomically consumes a departure after network permits are available.
    /// A competing ready caller may win the race; the loser releases its
    /// permits and returns to the readiness phase.
    async fn try_claim_for(&self, path: &str) -> Result<(), Duration> {
        let now = Instant::now();
        let mut next_allowed = self.next_allowed.lock().await;
        let mut analytics_next_allowed = if path == ANALYTICS_DATA_PATH {
            Some(self.analytics_next_allowed.lock().await)
        } else if policy::is_search_path(path) {
            Some(self.search_next_allowed.lock().await)
        } else {
            None
        };
        let general_wait = next_allowed.saturating_duration_since(now);
        let analytics_wait = analytics_next_allowed
            .as_deref()
            .map_or(Duration::ZERO, |next| next.saturating_duration_since(now));
        let wait = general_wait.max(analytics_wait);
        if !wait.is_zero() {
            return Err(wait);
        }
        *next_allowed = now + MIN_REQUEST_INTERVAL;
        if let Some(next_allowed) = analytics_next_allowed.as_deref_mut() {
            *next_allowed = now + ANALYTICS_REQUEST_INTERVAL;
        }
        drop(analytics_next_allowed);
        drop(next_allowed);
        Ok(())
    }

    #[cfg(test)]
    async fn try_claim(&self) -> Result<(), Duration> {
        self.try_claim_for("").await
    }

    /// Extends the shared Client-Id cooldown without shortening an existing
    /// pacing slot or a longer delay installed by another upstream response.
    async fn extend_cooldown(&self, delay: Duration) {
        let cooldown_until = Instant::now() + delay;
        let mut next_allowed = self.next_allowed.lock().await;
        if *next_allowed < cooldown_until {
            *next_allowed = cooldown_until;
        }
    }

    /// Installs an endpoint-specific exponential cooldown when Analytics omits
    /// `Retry-After`. The state is shared by every store alias with the same
    /// Client-Id and is reset only after a complete successful response.
    async fn record_analytics_rate_limit(&self, retry_after: Option<Duration>) -> Duration {
        let mut strikes = self.analytics_rate_limit_strikes.lock().await;
        let exponent = u32::from((*strikes).min(5));
        let fallback = ANALYTICS_RATE_LIMIT_BASE_COOLDOWN
            .saturating_mul(1_u32 << exponent)
            .min(ANALYTICS_RATE_LIMIT_MAX_COOLDOWN);
        let delay = retry_after
            .unwrap_or(fallback)
            .max(ANALYTICS_REQUEST_INTERVAL)
            .min(ANALYTICS_RATE_LIMIT_MAX_COOLDOWN);
        *strikes = strikes.saturating_add(1).min(6);
        drop(strikes);

        let cooldown_until = Instant::now() + delay;
        let mut next_allowed = self.analytics_next_allowed.lock().await;
        if *next_allowed < cooldown_until {
            *next_allowed = cooldown_until;
        }
        delay
    }

    async fn clear_analytics_rate_limit(&self) {
        *self.analytics_rate_limit_strikes.lock().await = 0;
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum AnalyticsPacingMode {
    FailFast,
    Queue,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RetryOwner {
    Client,
    Checkpoint,
}

struct AttemptFailure {
    error: OzonError,
    retry_delay: Option<Duration>,
}

impl AttemptFailure {
    const fn terminal(error: OzonError) -> Self {
        Self {
            error,
            retry_delay: None,
        }
    }
}

struct AttemptInput<'a> {
    limiter: &'a RateLimiter,
    credentials: &'a StoreCredentials,
    store: &'a StoreId,
    path: &'static str,
    payload: Option<&'a Value>,
    attempt: usize,
    pacing_mode: AnalyticsPacingMode,
    retry_owner: RetryOwner,
}

#[derive(Debug, thiserror::Error)]
pub enum OzonClientBuildError {
    #[error("Ozon Seller requires its official HTTPS origin")]
    InvalidOrigin,
    #[error("failed to build Ozon Seller client")]
    Http(#[from] reqwest::Error),
}

#[derive(Debug, Clone)]
pub struct OzonClient {
    http: Client,
    origin: Origin,
    request_deadline: Duration,
    stores: Arc<BTreeMap<StoreId, StoreCredentials>>,
    grants: Arc<BTreeMap<StoreId, SellerGrant>>,
    rate_limiters: Arc<BTreeMap<StoreId, Arc<RateLimiter>>>,
    global_in_flight: Arc<Semaphore>,
    analytics_cache: Arc<AnalyticsCache>,
    shared_quota: SharedQuota,
    budget: mcp_transport::meter::Budget,
}

impl OzonClient {
    /// Share the tenant's request budget across this client's attempts.
    #[must_use]
    pub fn with_budget(mut self, budget: mcp_transport::meter::Budget) -> Self {
        self.budget = budget;
        self
    }

    /// OAuth-only transport with a fixed origin. The public seller ID still
    /// provides the shared rate-limit key. Never accept a fallback API key.
    pub fn new_oauth(
        timeout: Duration,
        grants: BTreeMap<StoreId, SellerGrant>,
    ) -> Result<Self, OAuthError> {
        Self::oauth_at(Origin::Seller, timeout, grants)
    }

    pub(crate) fn oauth_at(
        origin: Origin,
        timeout: Duration,
        grants: BTreeMap<StoreId, SellerGrant>,
    ) -> Result<Self, OAuthError> {
        SellerGrant::validate_map(&grants)?;
        let stores = grants
            .iter()
            .map(|(store, grant)| {
                (
                    store.clone(),
                    StoreCredentials {
                        client_id: grant.seller_id().to_owned(),
                        api_key: String::new(),
                    },
                )
            })
            .collect();
        let mut client = Self::build(origin, timeout, stores, USER_AGENT, None)
            .map_err(|_| OAuthError::Configuration)?;
        client.grants = Arc::new(grants);
        Ok(client)
    }

    /// Connects only to the official HTTPS Seller API, including in test builds.
    pub fn new(
        base_url: impl AsRef<str>,
        timeout: Duration,
        stores: BTreeMap<StoreId, StoreCredentials>,
    ) -> Result<Self, OzonClientBuildError> {
        let origin =
            Origin::seller(base_url.as_ref()).ok_or(OzonClientBuildError::InvalidOrigin)?;
        Ok(Self::build(origin, timeout, stores, USER_AGENT, None)?)
    }

    /// Uses an isolated IPv4 loopback fixture with synthetic credentials.
    #[cfg(any(test, feature = "test-support"))]
    #[doc(hidden)]
    pub fn new_for_test(
        base_url: impl AsRef<str>,
        timeout: Duration,
        stores: BTreeMap<StoreId, StoreCredentials>,
    ) -> Result<Self, OzonClientBuildError> {
        let origin =
            Origin::fixture(base_url.as_ref()).ok_or(OzonClientBuildError::InvalidOrigin)?;
        Ok(Self::build(origin, timeout, stores, USER_AGENT, None)?)
    }

    /// Builds a client which uses one explicitly supplied HTTPS forward proxy.
    ///
    /// This is for a deployment-owned egress gateway, not a user-configurable
    /// proxy setting. The regular constructor remains immune to ambient proxy
    /// variables. Callers must validate and pin the proxy address themselves.
    pub fn new_with_https_proxy(
        base_url: impl AsRef<str>,
        timeout: Duration,
        stores: BTreeMap<StoreId, StoreCredentials>,
        proxy_url: &str,
    ) -> Result<Self, OzonClientBuildError> {
        let origin =
            Origin::seller(base_url.as_ref()).ok_or(OzonClientBuildError::InvalidOrigin)?;
        Ok(Self::build(
            origin,
            timeout,
            stores,
            USER_AGENT,
            Some(proxy_url),
        )?)
    }

    fn build(
        origin: Origin,
        timeout: Duration,
        stores: BTreeMap<StoreId, StoreCredentials>,
        user_agent: &str,
        explicit_https_proxy: Option<&str>,
    ) -> Result<Self, reqwest::Error> {
        let http = origin
            .client_builder()
            .timeout(timeout)
            .connect_timeout(timeout.min(MAX_CONNECT_TIMEOUT))
            .user_agent(user_agent)
            // Keep pooled TLS connections warm so bursts of tool calls reuse an
            // established session instead of paying a handshake each time, and
            // let HTTP/2 multiplex them over a single connection.
            .pool_idle_timeout(POOL_IDLE_TIMEOUT)
            .pool_max_idle_per_host(MAX_IN_FLIGHT_REQUESTS_PER_CLIENT)
            .tcp_keepalive(TCP_KEEPALIVE)
            .http2_adaptive_window(true)
            .http2_keep_alive_interval(HTTP2_KEEP_ALIVE_INTERVAL)
            .http2_keep_alive_while_idle(true);
        let http = match explicit_https_proxy {
            Some(proxy_url) => http.proxy(Proxy::https(proxy_url)?),
            None => http,
        }
        .build()?;
        let mut limiters_by_client_id = BTreeMap::new();
        let rate_limiters = stores
            .iter()
            .map(|(store, credentials)| {
                let limiter = limiters_by_client_id
                    .entry(credentials.client_id.clone())
                    .or_insert_with(|| Arc::new(RateLimiter::new()));
                (store.clone(), Arc::clone(limiter))
            })
            .collect();
        Ok(Self {
            http,
            origin,
            request_deadline: timeout.saturating_add(MAX_TOTAL_RETRY_OVERHEAD),
            stores: Arc::new(stores),
            grants: Arc::default(),
            rate_limiters: Arc::new(rate_limiters),
            global_in_flight: Arc::new(Semaphore::new(MAX_GLOBAL_IN_FLIGHT_REQUESTS)),
            analytics_cache: Arc::new(AnalyticsCache::default()),
            shared_quota: SharedQuota::from_env(),
            budget: mcp_transport::meter::Budget::default(),
        })
    }

    #[must_use]
    pub fn is_configured(&self, store: &StoreId) -> bool {
        self.stores.contains_key(store)
    }

    #[must_use]
    pub fn is_endpoint_allowed(&self, endpoint: &str) -> bool {
        is_read_only_endpoint_allowed(endpoint)
    }

    pub async fn post(
        &self,
        store: &StoreId,
        path: &'static str,
        payload: Value,
    ) -> Result<Value, OzonError> {
        self.post_with_analytics_pacing(store, path, &payload, AnalyticsPacingMode::FailFast)
            .await
    }

    /// Queues an Analytics page behind the per-account departure gate.
    ///
    /// This is reserved for bounded background/report pagination. Interactive
    /// MCP calls use [`Self::post`] and receive the remaining local cooldown
    /// immediately instead of holding a tool slot for a minute-scale wait.
    pub async fn post_queued(
        &self,
        store: &StoreId,
        path: &'static str,
        payload: impl std::borrow::Borrow<Value>,
    ) -> Result<Value, OzonError> {
        self.post_with_analytics_pacing(store, path, payload.borrow(), AnalyticsPacingMode::Queue)
            .await
    }

    async fn post_with_analytics_pacing(
        &self,
        store: &StoreId,
        path: &'static str,
        payload: &Value,
        pacing_mode: AnalyticsPacingMode,
    ) -> Result<Value, OzonError> {
        // Enforced here, at the only point where a request can leave the
        // process, so the read-only guarantee does not depend on callers.
        if !self.is_endpoint_allowed(path) {
            return Err(OzonError::EndpointNotAllowed(path.to_owned()));
        }
        // Waiting for another caller's result spends this caller's budget,
        // even when a queued report and an interactive request share a key.
        let pacing_allowance = match (path, pacing_mode) {
            (ANALYTICS_DATA_PATH, AnalyticsPacingMode::FailFast) => ANALYTICS_REQUEST_INTERVAL,
            (ANALYTICS_DATA_PATH, AnalyticsPacingMode::Queue) => ANALYTICS_QUEUED_RETRY_BUDGET,
            ("/v1/finance/accrual/types" | "/v1/finance/accrual/by-day", _) => {
                FINANCE_ACCRUAL_RETRY_ALLOWANCE
            }
            _ => Duration::ZERO,
        };
        let deadline = TokioInstant::now() + self.request_deadline.saturating_add(pacing_allowance);
        let pending = if path == ANALYTICS_DATA_PATH && !self.grants.contains_key(store) {
            let key = analytics_cache::key(store, payload);
            let lookup = timeout_at(deadline, self.analytics_cache.lookup(&key))
                .await
                .map_err(|_| OzonError::DeadlineExceeded)?;
            match lookup {
                analytics_cache::Lookup::Hit(value) => return Ok(value.as_ref().clone()),
                analytics_cache::Lookup::Miss(guard) => Some((key, guard)),
            }
        } else {
            None
        };
        let value = self
            .request_within_deadline(store, path, Some(payload), deadline, pacing_mode)
            .await?;
        if let Some((key, _guard)) = pending {
            // A delayed cache write must not turn a successful response into a timeout.
            let _ = timeout_at(deadline, self.analytics_cache.insert(key, &value)).await;
        }
        Ok(value)
    }

    async fn request_within_deadline(
        &self,
        store: &StoreId,
        path: &'static str,
        payload: Option<&Value>,
        deadline: TokioInstant,
        pacing_mode: AnalyticsPacingMode,
    ) -> Result<Value, OzonError> {
        let credentials = self
            .stores
            .get(store)
            .ok_or_else(|| OzonError::MissingCredentials(store.clone()))?;
        let limiter = self
            .rate_limiters
            .get(store)
            .expect("configured stores always have a rate limiter");

        let mut attempt = 1;
        let mut previous_retry_error = None;
        loop {
            // One absolute deadline covers admission, transport, response body,
            // and every retry wait. Returning from this block releases both
            // network permits before the outer loop sleeps.
            let outcome = timeout_at(
                deadline,
                self.send_attempt(AttemptInput {
                    limiter,
                    credentials,
                    store,
                    path,
                    payload,
                    attempt,
                    pacing_mode,
                    retry_owner: RetryOwner::Client,
                }),
            )
            .await;

            let failure = match outcome {
                Err(_) => {
                    return Err(previous_retry_error
                        .take()
                        .unwrap_or(OzonError::DeadlineExceeded));
                }
                Ok(Ok(value)) => return Ok(value),
                Ok(Err(failure)) => failure,
            };
            let AttemptFailure { error, retry_delay } = failure;
            let Some(delay) = retry_delay else {
                // Preserve the upstream diagnostic if a subsequent admission
                // or connection failure prevents its recovery attempt.
                if error.kind() == OzonErrorKind::Overloaded {
                    return Err(previous_retry_error.take().unwrap_or(error));
                }
                if is_retriable_transport(error.kind())
                    && let Some(previous) = previous_retry_error.take()
                {
                    return Err(previous);
                }
                return Err(error);
            };
            // Prefer the newest upstream diagnostic, but do not erase a known
            // request-id when a later attempt fails before response headers.
            if previous_retry_error.is_none() || error.request_id().is_some() {
                previous_retry_error = Some(error);
            }
            if timeout_at(deadline, sleep(delay)).await.is_err() {
                return Err(previous_retry_error
                    .take()
                    .expect("a retry wait always has a preceding upstream error"));
            }
            attempt += 1;
        }
    }

    async fn acquire_request_permits<'a>(
        &'a self,
        limiter: &'a RateLimiter,
        path: &str,
        queue_analytics: bool,
    ) -> Result<(SemaphorePermit<'a>, SemaphorePermit<'a>), OzonError> {
        loop {
            let wait = limiter.ready_in_for(path).await;
            if !wait.is_zero() {
                if (path == ANALYTICS_DATA_PATH || policy::is_search_path(path)) && !queue_analytics
                {
                    return Err(OzonError::LocalRateLimited { retry_after: wait });
                }
                sleep(wait).await;
                continue;
            }
            let global_permit = self
                .global_in_flight
                .try_acquire()
                .map_err(|_| OzonError::Overloaded)?;
            let Ok(client_permit) = limiter.in_flight.try_acquire() else {
                drop(global_permit);
                return Err(OzonError::Overloaded);
            };
            #[cfg(test)]
            let before_claim = limiter.before_claim.lock().await.take();
            #[cfg(test)]
            if let Some((reached, resume)) = before_claim {
                let _ = reached.send(());
                let _ = resume.await;
            }
            if limiter.try_claim_for(path).await.is_ok() {
                return Ok((global_permit, client_permit));
            }

            drop(client_permit);
            drop(global_permit);
        }
    }
}

fn retry_plan(
    path: &str,
    status: StatusCode,
    attempt: usize,
    retry_after: ParsedRetryAfter,
) -> Option<(Duration, OzonErrorKind)> {
    // A missing Retry-After is common on this endpoint. Retrying an
    // interactive call inside its deadline used to produce a second 429 at
    // +60s and then expire before attempt three. The shared adaptive gate now
    // owns the cooldown; callers retry as a new operation at the reported time.
    if path == ANALYTICS_DATA_PATH && status == StatusCode::TOO_MANY_REQUESTS {
        return None;
    }
    if !is_retriable(status) || !RETRY_POLICY.allows_attempt(attempt) {
        return None;
    }

    let retry_after = match retry_after {
        ParsedRetryAfter::Absent => None,
        ParsedRetryAfter::Valid(delay) if delay <= RETRY_POLICY.max_delay() => Some(delay),
        ParsedRetryAfter::Valid(_) | ParsedRetryAfter::Invalid => return None,
    };
    let kind = if status == StatusCode::TOO_MANY_REQUESTS {
        OzonErrorKind::RateLimited
    } else {
        OzonErrorKind::Server
    };
    Some((retry_delay(attempt, retry_after), kind))
}

fn analytics_queued_retry_plan(
    path: &str,
    status: StatusCode,
    pacing_mode: AnalyticsPacingMode,
    attempt: usize,
    retry_after: Option<Duration>,
) -> Option<(Duration, OzonErrorKind)> {
    if path != ANALYTICS_DATA_PATH
        || status != StatusCode::TOO_MANY_REQUESTS
        || pacing_mode != AnalyticsPacingMode::Queue
        || !RETRY_POLICY.allows_attempt(attempt)
    {
        return None;
    }
    retry_after
        .filter(|delay| *delay <= ANALYTICS_QUEUED_RETRY_BUDGET)
        .map(|delay| (delay, OzonErrorKind::RateLimited))
}

/// A valid bounded Retry-After is a shared Client-Id quota signal even when
/// the current operation has exhausted its own retry budget. Missing, invalid,
/// and deliberately over-limit values keep the existing local retry policy.
fn shared_retry_cooldown(status: StatusCode, retry_after: ParsedRetryAfter) -> Option<Duration> {
    match retry_after {
        ParsedRetryAfter::Valid(delay)
            if is_retriable(status) && delay <= RETRY_POLICY.max_delay() =>
        {
            Some(delay)
        }
        ParsedRetryAfter::Absent | ParsedRetryAfter::Valid(_) | ParsedRetryAfter::Invalid => None,
    }
}

async fn decode_response(
    response: &mut Response,
    status: StatusCode,
    request_id: Option<String>,
    retry_after: Option<Duration>,
    local_cooldown: Option<Duration>,
) -> Result<Value, OzonError> {
    if !status.is_success() {
        let diagnostic = read_bounded_diagnostic_body(response).await;
        return Err(classify_http_error(
            status,
            request_id,
            retry_after,
            local_cooldown,
            diagnostic,
        ));
    }

    let body = read_bounded_body(response, request_id.clone()).await?;
    serde_json::from_slice(&body).map_err(|source| OzonError::InvalidJson { request_id, source })
}

async fn read_bounded_diagnostic_body(response: &mut Response) -> String {
    let declared_length = response.content_length();
    let declared_truncated =
        declared_length.is_some_and(|length| length > MAX_ERROR_BODY_BYTES as u64);
    let length_is_unknown = declared_length.is_none();
    let mut body = Vec::with_capacity(
        declared_length
            .and_then(|length| usize::try_from(length).ok())
            .unwrap_or(0)
            .min(MAX_ERROR_BODY_BYTES),
    );
    let mut truncated = declared_truncated;

    while body.len() < MAX_ERROR_BODY_BYTES {
        let chunk = match response.chunk().await {
            Ok(Some(chunk)) => chunk,
            Ok(None) => break,
            Err(_) => {
                truncated = true;
                break;
            }
        };
        let remaining = MAX_ERROR_BODY_BYTES - body.len();
        if chunk.len() > remaining {
            body.extend_from_slice(&chunk[..remaining]);
            truncated = true;
            break;
        }
        body.extend_from_slice(&chunk);
    }

    let mut diagnostic = String::from_utf8_lossy(&body).into_owned();
    if truncated || (length_is_unknown && body.len() == MAX_ERROR_BODY_BYTES) {
        diagnostic.push('…');
    }
    diagnostic
}

async fn read_bounded_body(
    response: &mut Response,
    request_id: Option<String>,
) -> Result<Vec<u8>, OzonError> {
    read_bounded(response, MAX_RESPONSE_BODY_BYTES)
        .await
        .map_err(|error| match error {
            BoundedBodyError::Transport(source) => classify_transport_error(source, request_id),
            too_large => OzonError::ResponseTooLarge {
                limit_bytes: MAX_RESPONSE_BODY_BYTES,
                actual_bytes: too_large.exceeded_bytes(),
                request_id,
            },
        })
}

fn classify_transport_error(source: reqwest::Error, request_id: Option<String>) -> OzonError {
    if source.is_timeout() {
        OzonError::Timeout { request_id, source }
    } else {
        OzonError::Network { request_id, source }
    }
}

fn classify_http_error(
    status: StatusCode,
    request_id: Option<String>,
    retry_after: Option<Duration>,
    local_cooldown: Option<Duration>,
    body: String,
) -> OzonError {
    match status {
        StatusCode::UNAUTHORIZED => OzonError::Unauthorized { request_id },
        StatusCode::FORBIDDEN => OzonError::Forbidden { request_id },
        StatusCode::NOT_FOUND => OzonError::NotFound { request_id },
        StatusCode::TOO_MANY_REQUESTS => OzonError::RateLimited {
            request_id,
            retry_after,
            local_cooldown,
        },
        status if status.is_server_error() => OzonError::Server {
            status,
            request_id,
            body,
        },
        status => OzonError::Api {
            status,
            request_id,
            body,
        },
    }
}

fn is_retriable(status: StatusCode) -> bool {
    matches!(
        status,
        StatusCode::TOO_MANY_REQUESTS
            | StatusCode::BAD_GATEWAY
            | StatusCode::SERVICE_UNAVAILABLE
            | StatusCode::GATEWAY_TIMEOUT
    )
}

const fn is_retriable_transport(kind: OzonErrorKind) -> bool {
    matches!(kind, OzonErrorKind::Timeout | OzonErrorKind::Network)
}

fn retry_delay(attempt: usize, retry_after: Option<Duration>) -> Duration {
    RETRY_POLICY.delay(attempt, retry_after)
}

fn safe_request_id(headers: &HeaderMap) -> Option<String> {
    [
        "x-o3-trace-id",
        "x-request-id",
        "x-ozon-request-id",
        "request-id",
    ]
    .iter()
    .filter_map(|name| headers.get(*name))
    .find_map(|value| {
        let value = value.to_str().ok()?.trim();
        if value.is_empty()
            || value.len() > MAX_REQUEST_ID_BYTES
            || !value.bytes().all(|byte| {
                byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.' | b':' | b'/')
            })
        {
            None
        } else {
            Some(value.to_owned())
        }
    })
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ParsedRetryAfter {
    Absent,
    Valid(Duration),
    Invalid,
}

impl ParsedRetryAfter {
    const fn duration(self) -> Option<Duration> {
        match self {
            Self::Valid(duration) => Some(duration),
            Self::Absent | Self::Invalid => None,
        }
    }
}

fn parse_retry_after(headers: &HeaderMap, now: DateTime<Utc>) -> ParsedRetryAfter {
    let Some(value) = headers.get(RETRY_AFTER) else {
        return ParsedRetryAfter::Absent;
    };
    let Ok(value) = value.to_str() else {
        return ParsedRetryAfter::Invalid;
    };
    let value = value.trim();
    if value.is_empty() || value.len() > MAX_REQUEST_ID_BYTES {
        return ParsedRetryAfter::Invalid;
    }

    if value.bytes().all(|byte| byte.is_ascii_digit()) {
        return value
            .parse::<u64>()
            .map(Duration::from_secs)
            .map_or(ParsedRetryAfter::Invalid, ParsedRetryAfter::Valid);
    }

    let Ok(retry_at) = DateTime::parse_from_rfc2822(value) else {
        return ParsedRetryAfter::Invalid;
    };
    ParsedRetryAfter::Valid(
        retry_at
            .with_timezone(&Utc)
            .signed_duration_since(now)
            .to_std()
            .unwrap_or(Duration::ZERO),
    )
}

struct RequestTrace<'a> {
    store: &'a StoreId,
    endpoint: &'static str,
    started_at: Instant,
    attempt: usize,
}

fn trace_transport_failure(request: &RequestTrace<'_>, kind: OzonErrorKind, will_retry: bool) {
    let latency_ms = elapsed_millis(request.started_at);
    tracing::warn!(
        store = %request.store,
        endpoint = request.endpoint,
        status = "transport_error",
        latency_ms,
        request_id = "-",
        attempt = request.attempt,
        will_retry,
        error_kind = ?kind,
        "Ozon API request failed"
    );
}

fn trace_response(
    request: &RequestTrace<'_>,
    status: StatusCode,
    request_id: Option<&str>,
    will_retry: bool,
    kind: OzonErrorKind,
) {
    let latency_ms = elapsed_millis(request.started_at);
    let request_id = request_id.unwrap_or("-");
    let status_code = status.as_u16();
    if status.is_success() {
        tracing::info!(
            store = %request.store,
            endpoint = request.endpoint,
            status = status_code,
            latency_ms,
            request_id,
            attempt = request.attempt,
            "Ozon API request completed"
        );
    } else {
        tracing::warn!(
            store = %request.store,
            endpoint = request.endpoint,
            status = status_code,
            latency_ms,
            request_id,
            attempt = request.attempt,
            will_retry,
            error_kind = ?kind,
            "Ozon API request completed with an error"
        );
    }
}

fn elapsed_millis(started_at: Instant) -> u64 {
    u64::try_from(started_at.elapsed().as_millis()).unwrap_or(u64::MAX)
}

/// Parse the vendor retry delay for both read and guarded write requests.
#[must_use]
pub fn retry_after_duration(headers: &HeaderMap) -> Option<Duration> {
    parse_retry_after(headers, Utc::now()).duration()
}

#[cfg(test)]
mod tests;
