//! Composition of the fixed domain-specific MCP tool registries.

pub(super) mod ads_analysis;
pub(super) mod advertising_history;
mod directory;
pub(super) mod finance;
pub(super) mod operational_reads;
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
pub(super) mod wb_stock_report;

use std::collections::BTreeSet;

use crate::tool_groups::{McpToolGroups, ToolGroup};

use super::{OzonMcp, ToolRouter};

impl OzonMcp {
    pub(super) fn build_tool_router() -> ToolRouter<Self> {
        Self::ads_analysis_router()
            + Self::wb_ads_recommendations_router()
            + Self::reporting_router()
            + Self::advertising_history_router()
            + Self::operational_reads_router()
            + Self::recent_reads_router()
            + Self::order_feed_router()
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

    fn router_for_group(group: ToolGroup) -> ToolRouter<Self> {
        match group {
            ToolGroup::Directory => Self::directory_router(),
            ToolGroup::OzonOrders => Self::orders_router(),
            ToolGroup::OzonFinance => Self::finance_router(),
            ToolGroup::OzonCatalog => Self::ozon_catalog_router(),
            ToolGroup::OzonActions => Self::ozon_actions_router(),
            ToolGroup::OzonAds => Self::ozon_advertising_router() + Self::ads_analysis_router(),
            ToolGroup::OzonReplenishment => Self::ozon_replenishment_router(),
            ToolGroup::OzonSearch => Self::ozon_search_router(),
            ToolGroup::WbCatalog => {
                Self::wb_catalog_router()
                    + Self::wb_stock_report_router()
                    + Self::order_feed_router()
            }
            ToolGroup::WbAds => {
                Self::wb_advertising_router()
                    + Self::wb_ads_recommendations_router()
                    + Self::advertising_history_router()
            }
            ToolGroup::WbOperational => {
                Self::operational_reads_router()
                    + Self::recent_reads_router()
                    + Self::order_feed_router()
            }
            ToolGroup::WbCoverage => Self::wb_read_coverage_router(),
            ToolGroup::Reporting => {
                Self::reporting_router()
                    + Self::wb_report_router()
                    + Self::advertising_history_router()
            }
        }
    }

    /// Narrows the active MCP tool router to the configured domain groups.
    ///
    /// Filtering always retains a subset of the already-built router, so
    /// `MCP_DATA_MODE=reporting_only` can never be widened by `MCP_TOOL_GROUPS`.
    #[must_use]
    pub fn with_tool_groups(mut self, groups: &McpToolGroups) -> Self {
        if groups.is_all() {
            return self;
        }
        let allowed_names: BTreeSet<String> = groups
            .iter()
            .flat_map(|group| {
                Self::router_for_group(group)
                    .map
                    .into_keys()
                    .map(std::borrow::Cow::into_owned)
            })
            .collect();
        self.tool_router
            .map
            .retain(|name, _| allowed_names.contains(name.as_ref()));
        self
    }
}

#[cfg(test)]
mod tool_group_tests {
    use std::collections::BTreeSet;

    use crate::tool_groups::{McpToolGroups, ToolGroup};

    use super::OzonMcp;

    #[test]
    fn order_feed_replaces_removed_statistics_tools_in_both_groups() {
        for group in [ToolGroup::WbCatalog, ToolGroup::WbOperational] {
            assert!(
                OzonMcp::router_for_group(group)
                    .map
                    .contains_key("wb_order_feed")
            );
        }
        let router = OzonMcp::build_tool_router();
        for removed in ["wb_orders", "wb_sales"] {
            assert!(!router.map.contains_key(removed));
        }
    }

    #[test]
    fn every_registered_tool_belongs_to_at_least_one_group() {
        let all_registered: BTreeSet<String> = OzonMcp::build_tool_router()
            .map
            .into_keys()
            .map(std::borrow::Cow::into_owned)
            .collect();
        let grouped: BTreeSet<String> = ToolGroup::ALL
            .iter()
            .flat_map(|group| {
                OzonMcp::router_for_group(*group)
                    .map
                    .into_keys()
                    .map(std::borrow::Cow::into_owned)
            })
            .collect();
        assert_eq!(grouped, all_registered);
    }

    #[test]
    fn ozon_orders_slice_significantly_reduces_exposed_tools() {
        let all_count = OzonMcp::build_tool_router().map.len();
        let groups: McpToolGroups = "directory,ozon_orders,ozon_finance".parse().unwrap();
        let selected: BTreeSet<String> = groups
            .iter()
            .flat_map(|group| {
                OzonMcp::router_for_group(group)
                    .map
                    .into_keys()
                    .map(std::borrow::Cow::into_owned)
            })
            .collect();
        assert!(selected.contains("ozon_fbo_postings"));
        assert!(selected.contains("ozon_fbs_postings"));
        assert!(selected.contains("ozon_finance_accrual_by_day"));
        assert!(selected.contains("ozon_finance_balance"));
        for retired in [
            "ozon_finance_transactions",
            "ozon_finance_totals",
            "ozon_finance_cash_flow",
        ] {
            assert!(!OzonMcp::build_tool_router().map.contains_key(retired));
        }
        assert!(selected.contains("ozon_stores_status"));
        assert!(!selected.contains("wb_order_feed"));
        assert!(selected.len() < all_count / 4);
    }

    #[test]
    fn with_tool_groups_narrows_router_and_never_widens_reporting_only() {
        use std::{collections::BTreeMap, time::Duration};

        use crate::{
            config::{DEFAULT_OZON_API_BASE_URL, RegistrySource},
            ozon::OzonClient,
        };

        let make_server = || {
            let client = OzonClient::new(
                DEFAULT_OZON_API_BASE_URL.to_owned(),
                Duration::from_secs(5),
                BTreeMap::new(),
            )
            .unwrap();
            let registry = RegistrySource::new("config/access.example.json").unwrap();
            OzonMcp::new(client, "admin".to_owned(), registry)
        };

        let full = make_server().with_tool_groups(&McpToolGroups::all());
        assert_eq!(
            full.tool_router.map.len(),
            OzonMcp::build_tool_router().map.len()
        );

        let orders_only: McpToolGroups = "directory,ozon_orders,ozon_finance".parse().unwrap();
        let narrowed = make_server().with_tool_groups(&orders_only);
        assert!(narrowed.tool_router.map.contains_key("ozon_fbo_postings"));
        assert!(
            narrowed
                .tool_router
                .map
                .contains_key("ozon_finance_accrual_by_day")
        );
        assert!(!narrowed.tool_router.map.contains_key("wb_order_feed"));

        let reporting_filtered = make_server()
            .into_reporting_only()
            .unwrap()
            .with_tool_groups(&"ozon_orders,reporting".parse().unwrap());
        assert!(
            !reporting_filtered
                .tool_router
                .map
                .contains_key("ozon_fbo_postings")
        );
        assert!(
            reporting_filtered
                .tool_router
                .map
                .contains_key("ofk_ozon_sales_analytics")
        );
    }
}
