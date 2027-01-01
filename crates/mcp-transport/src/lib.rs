//! Shared mechanics for outbound marketplace requests.
//!
//! Clients choose allowed endpoints, credentials, retry budgets and body limits.
//! This crate applies those budgets and coordinates quotas across processes.

pub mod bounded_body;
pub mod marketplace_quota;
pub mod meter;
pub mod retry;

#[cfg(any(test, feature = "test-support"))]
#[doc(hidden)]
pub mod test_support;
