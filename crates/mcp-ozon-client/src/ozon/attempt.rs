//! One Ozon Seller API attempt: permits, shared quota, response cooldowns and
//! the retry decision for that single request.

use super::{
    ANALYTICS_DATA_PATH, AnalyticsPacingMode, AttemptFailure, AttemptInput, Duration, Instant,
    OzonClient, OzonError, OzonErrorKind, RETRY_POLICY, RateLimiter, RequestTrace, RetryOwner,
    StatusCode, StoreCredentials, StoreId, Utc, Value, analytics_queued_retry_plan,
    classify_http_error, classify_transport_error, decode_response,
    is_read_only_get_endpoint_allowed, is_retriable_transport, parse_retry_after, policy, quota,
    read_bounded_diagnostic_body, retry_delay, retry_plan, safe_request_id, trace_response,
    trace_transport_failure,
};

impl OzonClient {
    /// Backwards-compatible no-op retained for one release after finance
    /// accrual methods moved into the stable read-only allowlist.
    #[must_use]
    pub const fn with_finance_accruals_preview(self, _enabled: bool) -> Self {
        self
    }

    #[must_use]
    pub fn is_get_endpoint_allowed(&self, endpoint: &str) -> bool {
        is_read_only_get_endpoint_allowed(endpoint)
    }

    pub async fn get(&self, store: &StoreId, path: &'static str) -> Result<Value, OzonError> {
        if !self.is_get_endpoint_allowed(path) {
            return Err(OzonError::EndpointNotAllowed(path.to_owned()));
        }
        let deadline = Instant::now() + self.request_deadline;
        self.request_within_deadline(store, path, None, deadline, AnalyticsPacingMode::FailFast)
            .await
    }

    pub(super) async fn send_attempt(
        &self,
        input: AttemptInput<'_>,
    ) -> Result<Value, AttemptFailure> {
        let AttemptInput {
            limiter,
            credentials,
            store,
            path,
            payload,
            attempt,
            pacing_mode,
            retry_owner,
        } = input;
        let can_retry = retry_owner == RetryOwner::Client
            && RETRY_POLICY.allows_attempt(attempt)
            && !policy::is_search_path(path);
        let queue_analytics = pacing_mode == AnalyticsPacingMode::Queue || attempt > 1;
        let request_trace = RequestTrace {
            store,
            endpoint: path,
            started_at: Instant::now(),
            attempt,
        };
        let url = self.origin.url(path);
        let request = match payload {
            Some(payload) => self.http.post(url).json(payload),
            None => self.http.get(url),
        };
        let (request, bearer) = if let Some(grant) = self.grants.get(store) {
            let token = grant
                .access_token()
                .await
                .map_err(|_| AttemptFailure::terminal(OzonError::ConsentUnavailable))?;
            (request.bearer_auth(token.as_str()), Some((grant, token)))
        } else {
            (
                request
                    .header("Client-Id", &credentials.client_id)
                    .header("Api-Key", &credentials.api_key),
                None,
            )
        };
        let (_permits, slot) = self
            .acquire_request_permits(limiter, path, queue_analytics, retry_owner)
            .await
            .map_err(AttemptFailure::terminal)?;
        let charge = self.budget.charge("ozon", store.0.as_str(), path);
        self.admit_shared_request(&credentials.client_id, path, charge)
            .await
            .map_err(AttemptFailure::terminal)?;
        slot.commit();
        let response = request.send().await;

        let mut response = match response {
            Ok(response) => response,
            Err(source) => {
                return Err(transport_attempt_failure(
                    source,
                    &request_trace,
                    attempt,
                    can_retry,
                ));
            }
        };
        let status = response.status();
        if status == StatusCode::UNAUTHORIZED
            && let Some((grant, used)) = bearer
        {
            grant
                .invalidate(used.as_str())
                .await
                .map_err(|_| AttemptFailure::terminal(OzonError::ConsentUnavailable))?;
        }
        let request_id = safe_request_id(response.headers());
        let retry_after = parse_retry_after(response.headers(), Utc::now());
        let vendor_retry_after = retry_after.duration();
        let local_cooldown = self
            .record_response_cooldowns(limiter, credentials, path, status, vendor_retry_after)
            .await?;
        let enforced_retry_after = local_cooldown.max(vendor_retry_after);
        let planned_retry = if can_retry {
            analytics_queued_retry_plan(path, status, pacing_mode, attempt, enforced_retry_after)
                .or_else(|| retry_plan(path, status, attempt, retry_after))
        } else {
            None
        };

        if let Some((delay, kind)) = planned_retry {
            trace_response(&request_trace, status, request_id.as_deref(), true, kind);
            let diagnostic = read_bounded_diagnostic_body(&mut response).await;
            let error = classify_http_error(
                status,
                request_id,
                vendor_retry_after,
                local_cooldown,
                diagnostic,
            );
            return Err(AttemptFailure {
                error: Box::new(error),
                retry_delay: Some(delay),
            });
        }

        let result = decode_response(
            &mut response,
            status,
            request_id.clone(),
            vendor_retry_after,
            local_cooldown,
        )
        .await;
        // Use the documented expiry only when the caller already requested
        // roles. A separate polling request would consume quota and budget.
        if path == "/v1/roles"
            && !self.grants.contains_key(store)
            && let Ok(body) = &result
            && let Some(days_left) = key_renewal_warning(body, Utc::now())
        {
            tracing::warn!(store = %store, days_left, "Ozon Seller API key requires renewal");
        }
        if path == ANALYTICS_DATA_PATH && result.is_ok() {
            limiter.clear_analytics_rate_limit().await;
        }
        let kind = result
            .as_ref()
            .err()
            .map_or(OzonErrorKind::Http, OzonError::kind);
        // Receiving a successful status does not mean the complete JSON body
        // reached us. A proxy or upstream can close the stream between chunks;
        // all Ozon routes exposed by this client are read-only, so replaying
        // that interrupted attempt is safe and prevents partial analytics from
        // surfacing to browser clients.
        let will_retry = result
            .as_ref()
            .is_err_and(|error| is_retriable_transport(error.kind()) && can_retry);
        trace_response(
            &request_trace,
            status,
            request_id.as_deref(),
            will_retry,
            kind,
        );
        result.map_err(|error| AttemptFailure {
            error: Box::new(error),
            retry_delay: will_retry.then(|| retry_delay(attempt, None)),
        })
    }

    /// Records every cooldown a response imposes before its permits are
    /// released: the local analytics rate limit, the search window and the
    /// shared quota deferral. Returns the local analytics cooldown, if any.
    async fn record_response_cooldowns(
        &self,
        limiter: &RateLimiter,
        credentials: &StoreCredentials,
        path: &'static str,
        status: StatusCode,
        vendor_retry_after: Option<Duration>,
    ) -> Result<Option<Duration>, AttemptFailure> {
        let local_cooldown =
            if path == ANALYTICS_DATA_PATH && status == StatusCode::TOO_MANY_REQUESTS {
                Some(
                    limiter
                        .record_analytics_rate_limit(vendor_retry_after)
                        .await,
                )
            } else {
                None
            };
        if policy::is_search_path(path)
            && let Some(delay) = quota::response_cooldown(status, vendor_retry_after, None)
        {
            let mut next = limiter.search_next_allowed.lock().await;
            // Bound untrusted header arithmetic, as the WB client does. The
            // uncapped vendor delay is still returned and passed to shared quota.
            *next = (*next).max(Instant::now() + delay.min(Duration::from_hours(24)));
        }
        let cooldown = quota::response_cooldown(status, vendor_retry_after, local_cooldown);
        // A vendor embargo applies to aliases even when the current request
        // cannot retry it. Publish locally before fallible database work.
        if path != ANALYTICS_DATA_PATH
            && !policy::is_search_path(path)
            && super::is_retriable(status)
            && let Some(delay) = cooldown.or(vendor_retry_after)
        {
            limiter
                .extend_cooldown(delay.min(Duration::from_hours(24)))
                .await;
        }
        if let Some(delay) = cooldown {
            self.defer_shared_request(&credentials.client_id, path, delay)
                .await
                .map_err(AttemptFailure::terminal)?;
        }
        Ok(local_cooldown)
    }
}

/// A request that failed before response headers: classify, trace, and plan a
/// retry only for a retriable transport failure the client owns.
fn transport_attempt_failure(
    source: reqwest::Error,
    request_trace: &RequestTrace<'_>,
    attempt: usize,
    can_retry: bool,
) -> AttemptFailure {
    let error = classify_transport_error(source, None);
    let kind = error.kind();
    let will_retry = is_retriable_transport(kind) && can_retry;
    trace_transport_failure(request_trace, kind, will_retry);
    AttemptFailure {
        error: Box::new(error),
        retry_delay: will_retry.then(|| retry_delay(attempt, None)),
    }
}

fn key_renewal_warning(body: &Value, now: chrono::DateTime<Utc>) -> Option<i64> {
    let expires = chrono::DateTime::parse_from_rfc3339(body.get("expires_at")?.as_str()?).ok()?;
    let remaining = expires.with_timezone(&Utc).signed_duration_since(now);
    (remaining <= chrono::TimeDelta::days(7)).then_some(remaining.num_days().max(0))
}

#[cfg(test)]
#[test]
fn legacy_key_renewal_uses_provider_expiry_only() {
    let now = "2026-09-10T00:00:00Z".parse().unwrap();
    let days = |value| key_renewal_warning(&serde_json::json!({"expires_at":value}), now);
    assert_eq!(days("2026-09-16T00:00:00Z"), Some(6));
    assert_eq!(days("2026-09-02T00:00:00Z"), Some(0));
    assert_eq!(days("2026-09-18T00:00:00Z"), None);
    assert_eq!(days("unknown"), None);
    assert_eq!(key_renewal_warning(&Value::Null, now), None);
}
