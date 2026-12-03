//! Composition of the fixed domain-specific MCP tool registries.

pub(super) mod ads_analysis;
pub(super) mod advertising_history;
mod directory;
pub(super) mod finance;
mod operational_reads;
pub(super) mod orders;
mod ozon_actions;
mod ozon_advertising;
mod ozon_catalog;
mod ozon_replenishment;
mod ozon_search;
pub(super) mod recent_reads;
mod reporting;
pub(super) mod wb_ads_recommendations;
mod wb_advertising;
mod wb_catalog;
mod wb_read_coverage;
mod wb_report;
mod wb_stock_report;

use super::{OzonMcp, ToolRouter};

impl OzonMcp {
    pub(super) fn build_tool_router() -> ToolRouter<Self> {
        Self::ads_analysis_router()
            + Self::wb_ads_recommendations_router()
            + Self::reporting_router()
            + Self::advertising_history_router()
            + Self::operational_reads_router()
            + Self::recent_reads_router()
            + Self::wb_stock_report_router()
            + Self::wb_report_router()
            + Self::wb_read_coverage_router()
            + Self::ozon_search_router()
            + Self::directory_router()
            + Self::wb_catalog_router()
            + Self::wb_advertising_router()
            + Self::ozon_catalog_router()
            + Self::ozon_actions_router()
            + Self::ozon_replenishment_router()
            + Self::orders_router()
            + Self::finance_router()
            + Self::ozon_advertising_router()
    }
}
