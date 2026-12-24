//! Report planning, collection, publication, read models and delivery.
//! The application supplies the registry projection and resolves credentials.

pub mod business_calendar;
pub mod ozon_posting_sales;
mod reporting;

pub use reporting::*;

use mcp_marketplace_types::identifiers;
use mcp_ozon_client::{ozon, ozon_performance};
use mcp_storage as postgres;
use mcp_transport::{bounded_body, marketplace_quota};
use mcp_wb_client::wb;

#[cfg(test)]
mod test_support;
