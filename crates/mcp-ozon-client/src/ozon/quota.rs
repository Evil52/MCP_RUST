use mcp_transport::meter::Charge;
use std::time::Duration;
use tokio::sync::MutexGuard;
use tokio::time::Instant;

use reqwest::StatusCode;

use super::{
    ANALYTICS_DATA_PATH, ANALYTICS_REQUEST_INTERVAL, OzonClient, OzonError, SHARED_REQUEST_INTERVAL,
};
use mcp_transport::marketplace_quota::{QuotaKey, SharedQuota};

pub(super) fn response_cooldown(
    status: StatusCode,
    vendor: Option<Duration>,
    local: Option<Duration>,
) -> Option<Duration> {
    match status {
        StatusCode::TOO_MANY_REQUESTS => Some(vendor.max(local).unwrap_or(Duration::from_secs(1))),
        StatusCode::SERVICE_UNAVAILABLE => vendor,
        _ => None,
    }
}

/// Keep the local gates provisional while the shared quota and budget are
/// checked. Cancellation and a refused charge drop both guards unchanged.
pub(super) struct Departure<'a> {
    general: MutexGuard<'a, Instant>,
    specific: Option<MutexGuard<'a, Instant>>,
}

impl Departure<'_> {
    pub(super) fn commit(mut self) {
        let now = Instant::now();
        *self.general = now + super::MIN_REQUEST_INTERVAL;
        if let Some(deadline) = self.specific.as_deref_mut() {
            *deadline = now + ANALYTICS_REQUEST_INTERVAL;
        }
    }
}

impl super::RateLimiter {
    pub(super) async fn try_reserve_for(&self, path: &str) -> Result<Departure<'_>, Duration> {
        let general = self.next_allowed.lock().await;
        let specific = if path == ANALYTICS_DATA_PATH {
            Some(self.analytics_next_allowed.lock().await)
        } else if super::policy::is_search_path(path) {
            Some(self.search_next_allowed.lock().await)
        } else {
            None
        };
        let latest = specific
            .as_deref()
            .map_or(*general, |next| (*next).max(*general));
        let wait = latest.saturating_duration_since(Instant::now());
        if !wait.is_zero() {
            return Err(wait);
        }
        Ok(Departure { general, specific })
    }
}

impl OzonClient {
    /// Probe the worker's shared budget and quota without spending either.
    /// No seller credentials or marketplace traffic are involved.
    pub async fn check_departure_dependencies(&self) -> Result<(), OzonError> {
        if !self.budget.preflight().await {
            return Err(OzonError::BudgetDenied);
        }
        self.shared_quota.preflight().await?;
        Ok(())
    }

    #[must_use]
    pub fn with_shared_quota(mut self, quota: SharedQuota) -> Self {
        self.shared_quota = quota;
        self
    }

    pub(super) async fn admit_shared_request(
        &self,
        client_id: &str,
        path: &str,
        charge: Charge<'_>,
    ) -> Result<(), OzonError> {
        let accepted = if self.shared_quota.is_enabled() {
            let key = QuotaKey::ozon_seller(client_id, "api")?;
            let general = (&key, SHARED_REQUEST_INTERVAL);
            let bucket = seller_bucket(path);
            if bucket == "api" {
                self.shared_quota.admit_metered(&[general], charge).await?
            } else {
                let scoped = QuotaKey::ozon_seller(client_id, bucket)?;
                self.shared_quota
                    .admit_metered(&[(&scoped, ANALYTICS_REQUEST_INTERVAL), general], charge)
                    .await?
            }
        } else {
            charge.reserve().await
        };
        if !accepted {
            return Err(OzonError::BudgetDenied);
        }
        Ok(())
    }

    pub(super) async fn defer_shared_request(
        &self,
        client_id: &str,
        path: &str,
        delay: Duration,
    ) -> Result<(), OzonError> {
        if self.shared_quota.is_enabled() {
            let bucket = seller_bucket(path);
            self.shared_quota
                .defer(&QuotaKey::ozon_seller(client_id, bucket)?, delay)
                .await?;
        }
        Ok(())
    }
}

fn seller_bucket(path: &str) -> &'static str {
    if path == ANALYTICS_DATA_PATH {
        "analytics"
    } else if super::policy::is_search_path(path) {
        "search_analytics"
    } else {
        "api"
    }
}

#[cfg(test)]
mod tests {
    use super::{Duration, StatusCode, response_cooldown};

    #[test]
    fn cooldown_preserves_zero_and_vendor_delays_beyond_local_ceiling() {
        assert_eq!(
            response_cooldown(StatusCode::TOO_MANY_REQUESTS, Some(Duration::ZERO), None),
            Some(Duration::ZERO)
        );
        for delay in [Duration::from_hours(2), Duration::from_hours(48)] {
            assert_eq!(
                response_cooldown(
                    StatusCode::TOO_MANY_REQUESTS,
                    Some(delay),
                    Some(Duration::from_hours(1))
                ),
                Some(delay)
            );
            assert_eq!(
                response_cooldown(StatusCode::SERVICE_UNAVAILABLE, Some(delay), None),
                Some(delay)
            );
        }
        assert_eq!(
            response_cooldown(StatusCode::SERVICE_UNAVAILABLE, None, None),
            None
        );
        assert_eq!(
            response_cooldown(StatusCode::OK, Some(Duration::from_hours(2)), None),
            None
        );
    }
}
