//! A single business-data egress policy per worker, installed before it accepts
//! requests. No request parameter or task-local state can select another tenant.

use std::sync::{Arc, OnceLock};

pub trait Admission: Send + Sync + 'static {
    /// Persist the reservation before returning true. Failure never grants access.
    fn admit(&self, market: &str, account: &str, endpoint: &str) -> bool;
}

static POLICY: OnceLock<Arc<dyn Admission>> = OnceLock::new();

/// Reject replacement, including an attempt to switch the live tenant.
pub fn install(policy: Arc<dyn Admission>) -> Result<(), &'static str> {
    POLICY
        .set(policy)
        .map_err(|_| "egress policy already installed")
}

/// Legacy, owner-operated processes run without a meter. Commercial workers
/// must install their policy at startup. Never send tokens or query strings.
pub async fn reserve(market: &'static str, account: &str, endpoint: &str) -> bool {
    let Some(policy) = POLICY.get() else {
        return true;
    };
    let account = account.to_owned();
    let endpoint = endpoint.to_owned();
    tokio::task::spawn_blocking(move || policy.admit(market, &account, &endpoint))
        .await
        .unwrap_or(false)
}
