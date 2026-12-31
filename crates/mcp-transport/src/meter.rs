//! Ownership follows the marketplace clients. All clients for one tenant share
//! one ledger. Dropping the last handle releases its state and the vault lease.
use std::{fmt, sync::Arc};

pub trait Admission: Send + Sync + 'static {
    /// Persist the reservation before returning true. Failure never grants access.
    fn admit(&self, market: &str, account: &str, endpoint: &str) -> bool;
}

/// Owner-operated processes may run without a meter. Commercial workers attach
/// their policy to each transport during construction, before accepting calls.
#[derive(Clone, Default)]
pub struct Budget(Option<Arc<dyn Admission>>);

impl fmt::Debug for Budget {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Budget")
            .field("configured", &self.0.is_some())
            .finish()
    }
}

impl Budget {
    #[must_use]
    pub fn new(policy: Arc<dyn Admission>) -> Self {
        Self(Some(policy))
    }

    /// The blocking storage job can outlive a cancelled request. It owns its
    /// handle and account identifier. Routes must be static and free of user data.
    pub async fn reserve(
        &self,
        market: &'static str,
        account: &str,
        endpoint: &'static str,
    ) -> bool {
        let Some(policy) = &self.0 else {
            return true;
        };
        let policy = Arc::clone(policy);
        let account = Box::<str>::from(account);
        tokio::task::spawn_blocking(move || policy.admit(market, &account, endpoint))
            .await
            .unwrap_or(false)
    }
}
