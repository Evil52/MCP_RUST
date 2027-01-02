#![forbid(unsafe_code)]

/// Every runtime image is built on Alpine, and musl's allocator serializes
/// allocation across threads. Tool calls build and drop `serde_json::Value`
/// trees of up to ~150,000 nodes, so under 16 concurrent calls musl fell to
/// half its two-thread throughput. The images set `MIMALLOC_PURGE_DELAY=0`,
/// otherwise mimalloc keeps freed pages for a second and a burst of large
/// responses stays resident near the container memory limit.
#[cfg(not(feature = "allocation-profiling"))]
#[global_allocator]
static GLOBAL: mimalloc::MiMalloc = mimalloc::MiMalloc;
#[cfg(feature = "allocation-profiling")]
use mimalloc as _;

pub mod auth;
#[cfg(unix)]
pub mod commercial;
pub mod config;
#[cfg(unix)]
pub mod control;
pub mod http;
pub mod position_collector;
pub mod postgres;
pub mod reporting;
pub mod runtime;
pub mod server;
pub mod tool_groups;
pub mod tool_telemetry;

use mcp_marketplace_types::identifiers;
use mcp_transport::bounded_body;

// Keep the application paths used by existing callers.
pub use mcp_ozon_client::{ozon, ozon_performance};
pub use mcp_reporting::{business_calendar, ozon_posting_sales};
pub use mcp_transport::marketplace_quota;
pub use mcp_wb_client::wb;

#[cfg(test)]
pub(crate) mod test_support;
