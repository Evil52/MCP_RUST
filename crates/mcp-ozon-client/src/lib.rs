//! Read-only Ozon Seller and Performance clients with vendor-specific pacing.
//! Reporting and Control supply their own business rules and storage.

pub mod ozon;
pub mod ozon_performance;

#[cfg(test)]
use mcp_transport::test_support;

pub mod seller_oauth;
