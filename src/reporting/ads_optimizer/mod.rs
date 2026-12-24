//! Offline advertising analysis, adapters and compatibility exports.
//! The deterministic recommendation engine lives in mcp-ads-optimizer.

pub mod campaign_history;
pub mod daily_analysis;
#[cfg(unix)]
pub mod journal;
pub mod prepare;
pub mod published;
pub mod reconciliation;
pub mod wb_baseline;
pub mod wb_recommendations;
pub mod wb_review;

pub use mcp_ads_optimizer::*;
