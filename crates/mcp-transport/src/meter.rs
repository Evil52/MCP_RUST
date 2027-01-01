//! Ownership follows the marketplace clients. All clients for one tenant share
//! one ledger. Dropping the last handle releases its state and the vault lease.
use std::{fmt, sync::Arc};

pub trait Admission: Send + Sync + 'static {
    /// False only for a failed dependency, never for a normal policy denial.
    fn is_available(&self) -> bool {
        true
    }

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

/// A borrowed, single-use charge. Constructing it performs no I/O.
pub struct Charge<'a> {
    budget: &'a Budget,
    market: &'static str,
    account: &'a str,
    endpoint: &'static str,
}

impl Charge<'_> {
    pub(crate) const fn is_metered(&self) -> bool {
        self.budget.0.is_some()
    }

    pub async fn reserve(self) -> bool {
        self.budget
            .reserve(self.market, self.account, self.endpoint)
            .await
    }
}

impl Budget {
    #[must_use]
    pub const fn charge<'a>(
        &'a self,
        market: &'static str,
        account: &'a str,
        endpoint: &'static str,
    ) -> Charge<'a> {
        Charge {
            budget: self,
            market,
            account,
            endpoint,
        }
    }

    #[must_use]
    pub fn new(policy: Arc<dyn Admission>) -> Self {
        Self(Some(policy))
    }

    #[must_use]
    pub fn is_available(&self) -> bool {
        self.0.as_deref().is_none_or(Admission::is_available)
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
