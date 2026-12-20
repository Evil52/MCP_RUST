//! Opt-in filtering of MCP tool groups exposed in `tools/list`.

use std::{collections::BTreeSet, str::FromStr};

use anyhow::{Result, bail};

/// Logical domain group of read-only MCP tools.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum ToolGroup {
    Directory,
    OzonOrders,
    OzonFinance,
    OzonCatalog,
    OzonActions,
    OzonAds,
    OzonReplenishment,
    OzonSearch,
    WbCatalog,
    WbAds,
    WbOperational,
    WbCoverage,
    Reporting,
}

impl ToolGroup {
    /// Every atomic tool group supported by the server.
    pub const ALL: &'static [Self] = &[
        Self::Directory,
        Self::OzonOrders,
        Self::OzonFinance,
        Self::OzonCatalog,
        Self::OzonActions,
        Self::OzonAds,
        Self::OzonReplenishment,
        Self::OzonSearch,
        Self::WbCatalog,
        Self::WbAds,
        Self::WbOperational,
        Self::WbCoverage,
        Self::Reporting,
    ];

    const OZON_ALL: &'static [Self] = &[
        Self::Directory,
        Self::OzonOrders,
        Self::OzonFinance,
        Self::OzonCatalog,
        Self::OzonActions,
        Self::OzonAds,
        Self::OzonReplenishment,
        Self::OzonSearch,
    ];

    const WB_ALL: &'static [Self] = &[
        Self::Directory,
        Self::WbCatalog,
        Self::WbAds,
        Self::WbOperational,
        Self::WbCoverage,
    ];
}

/// Set of enabled MCP tool groups parsed from `MCP_TOOL_GROUPS`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct McpToolGroups {
    groups: BTreeSet<ToolGroup>,
}

impl Default for McpToolGroups {
    fn default() -> Self {
        Self::all()
    }
}

impl McpToolGroups {
    /// Enables every tool group (default backwards-compatible behavior).
    #[must_use]
    pub fn all() -> Self {
        Self {
            groups: ToolGroup::ALL.iter().copied().collect(),
        }
    }

    /// Returns `true` when every tool group is enabled.
    #[must_use]
    pub fn is_all(&self) -> bool {
        self.groups.len() == ToolGroup::ALL.len()
    }

    /// Returns `true` when the given atomic group is enabled.
    #[must_use]
    pub fn contains(&self, group: ToolGroup) -> bool {
        self.groups.contains(&group)
    }

    /// Iterates over enabled atomic tool groups in deterministic order.
    pub fn iter(&self) -> impl Iterator<Item = ToolGroup> + '_ {
        self.groups.iter().copied()
    }
}

const VALID_GROUPS_HELP: &str = "all, directory, ozon, ozon_orders, ozon_finance, ozon_catalog, \
    ozon_actions, ozon_ads, ozon_replenishment, ozon_search, wb, wb_catalog, wb_ads, \
    wb_operational, wb_coverage, reporting";

impl FromStr for McpToolGroups {
    type Err = anyhow::Error;

    fn from_str(value: &str) -> Result<Self> {
        let trimmed = value.trim();
        if trimmed.is_empty() {
            bail!("MCP_TOOL_GROUPS не может быть пустым; допустимые значения: {VALID_GROUPS_HELP}");
        }

        let mut groups = BTreeSet::new();
        for raw_token in trimmed.split(',') {
            let token = raw_token.trim().to_ascii_lowercase();
            match token.as_str() {
                "all" => groups.extend(ToolGroup::ALL.iter().copied()),
                "directory" => {
                    groups.insert(ToolGroup::Directory);
                }
                "ozon" => groups.extend(ToolGroup::OZON_ALL.iter().copied()),
                "ozon_orders" => {
                    groups.insert(ToolGroup::OzonOrders);
                }
                "ozon_finance" => {
                    groups.insert(ToolGroup::OzonFinance);
                }
                "ozon_catalog" => {
                    groups.insert(ToolGroup::OzonCatalog);
                }
                "ozon_actions" => {
                    groups.insert(ToolGroup::OzonActions);
                }
                "ozon_ads" => {
                    groups.insert(ToolGroup::OzonAds);
                }
                "ozon_replenishment" => {
                    groups.insert(ToolGroup::OzonReplenishment);
                }
                "ozon_search" => {
                    groups.insert(ToolGroup::OzonSearch);
                }
                "wb" => groups.extend(ToolGroup::WB_ALL.iter().copied()),
                "wb_catalog" => {
                    groups.insert(ToolGroup::WbCatalog);
                }
                "wb_ads" => {
                    groups.insert(ToolGroup::WbAds);
                }
                "wb_operational" => {
                    groups.insert(ToolGroup::WbOperational);
                }
                "wb_coverage" => {
                    groups.insert(ToolGroup::WbCoverage);
                }
                "reporting" => {
                    groups.insert(ToolGroup::Reporting);
                }
                "" => {
                    bail!(
                        "MCP_TOOL_GROUPS содержит пустой элемент; допустимые значения: {VALID_GROUPS_HELP}"
                    );
                }
                other => {
                    bail!(
                        "неизвестная группа MCP_TOOL_GROUPS={other:?}; допустимые значения: {VALID_GROUPS_HELP}"
                    );
                }
            }
        }

        Ok(Self { groups })
    }
}

#[cfg(test)]
mod tests {
    use super::{McpToolGroups, ToolGroup};

    #[test]
    fn parses_all_and_default_equivalently() {
        let parsed: McpToolGroups = "all".parse().unwrap();
        assert!(parsed.is_all());
        assert_eq!(parsed, McpToolGroups::default());
    }

    #[test]
    fn parses_ozon_orders_slice_and_composite_aliases() {
        let orders: McpToolGroups = "directory, ozon_orders, ozon_finance".parse().unwrap();
        assert!(!orders.is_all());
        assert!(orders.contains(ToolGroup::Directory));
        assert!(orders.contains(ToolGroup::OzonOrders));
        assert!(orders.contains(ToolGroup::OzonFinance));
        assert!(!orders.contains(ToolGroup::WbCatalog));
        assert!(!orders.contains(ToolGroup::Reporting));

        let ozon: McpToolGroups = "OZON".parse().unwrap();
        assert!(ozon.contains(ToolGroup::Directory));
        assert!(ozon.contains(ToolGroup::OzonOrders));
        assert!(ozon.contains(ToolGroup::OzonSearch));
        assert!(!ozon.contains(ToolGroup::WbCatalog));

        let wb: McpToolGroups = "wb".parse().unwrap();
        assert!(wb.contains(ToolGroup::Directory));
        assert!(wb.contains(ToolGroup::WbCatalog));
        assert!(wb.contains(ToolGroup::WbCoverage));
        assert!(!wb.contains(ToolGroup::OzonOrders));
    }

    #[test]
    fn parses_every_individual_group_name() {
        let cases = [
            ("directory", ToolGroup::Directory),
            ("ozon_orders", ToolGroup::OzonOrders),
            ("ozon_finance", ToolGroup::OzonFinance),
            ("ozon_catalog", ToolGroup::OzonCatalog),
            ("ozon_actions", ToolGroup::OzonActions),
            ("ozon_ads", ToolGroup::OzonAds),
            ("ozon_replenishment", ToolGroup::OzonReplenishment),
            ("ozon_search", ToolGroup::OzonSearch),
            ("wb_catalog", ToolGroup::WbCatalog),
            ("wb_ads", ToolGroup::WbAds),
            ("wb_operational", ToolGroup::WbOperational),
            ("wb_coverage", ToolGroup::WbCoverage),
            ("reporting", ToolGroup::Reporting),
        ];
        for (name, expected) in cases {
            let parsed: McpToolGroups = name.parse().unwrap();
            assert!(parsed.contains(expected), "{name}");
            assert_eq!(parsed.iter().collect::<Vec<_>>(), vec![expected]);
        }
    }

    #[test]
    fn rejects_empty_trailing_comma_and_unknown_groups() {
        assert!("".parse::<McpToolGroups>().is_err());
        assert!("   ".parse::<McpToolGroups>().is_err());
        assert!("ozon_orders,".parse::<McpToolGroups>().is_err());
        assert!(
            "ozon_orders,unknown_group"
                .parse::<McpToolGroups>()
                .is_err()
        );
    }
}
