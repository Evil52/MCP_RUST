//! Durable WB advertising history, independent of report cutoffs and mail delivery.
//! Only the collector resolves marketplace credentials. MCP schedules local work.

mod repository;
pub mod worker;

pub use mcp_reporting::advertising_history::*;
pub use repository::HistoryRepository;
