//! Bounded read-only contracts verified with the current Ozon Seller API.
use super::{Deserialize, JsonSchema, StoreId};

#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ClusterListInput {
    #[serde(default)]
    pub store: Option<StoreId>,
    #[serde(default)]
    #[schemars(length(max = 100), inner(length(min = 1, max = 20)), extend("uniqueItems" = true))]
    pub cluster_ids: Vec<String>,
}

#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ClusterStockAnalyticsInput {
    #[serde(default)]
    pub store: Option<StoreId>,
    #[schemars(length(min = 1, max = 100), inner(length(min = 1, max = 20)), extend("uniqueItems" = true))]
    pub skus: Vec<String>,
    #[serde(default)]
    #[schemars(length(max = 100), inner(length(min = 1, max = 20)), extend("uniqueItems" = true))]
    pub warehouse_ids: Vec<String>,
    #[serde(default)]
    #[schemars(length(max = 100), inner(length(min = 1, max = 20)), extend("uniqueItems" = true))]
    pub cluster_ids: Vec<String>,
}

#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct SupplyBundleInput {
    #[serde(default)]
    pub store: Option<StoreId>,
    #[schemars(length(min = 1, max = 100), inner(length(min = 1, max = 128)), extend("uniqueItems" = true))]
    pub bundle_ids: Vec<String>,
    #[serde(default = "default_limit")]
    #[schemars(range(min = 1, max = 1000))]
    pub limit: u32,
    #[serde(default)]
    #[schemars(length(max = 256))]
    pub query: String,
    #[serde(default)]
    #[schemars(length(max = 128))]
    pub last_id: Option<String>,
}

#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct SupplyOrderActSummaryInput {
    #[serde(default)]
    #[schemars(
        description = "Канонический store_id или account_id из marketplace_accounts",
        length(min = 1, max = 128)
    )]
    pub store: Option<StoreId>,
    #[schemars(
        description = "Положительный ID заявки на поставку FBO из ozon_supply_order_list",
        range(min = 1, max = 9_223_372_036_854_775_807_u64)
    )]
    pub order_id: u64,
}

#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct SupplyOrderActProductsInput {
    #[serde(default)]
    #[schemars(
        description = "Канонический store_id или account_id из marketplace_accounts",
        length(min = 1, max = 128)
    )]
    pub store: Option<StoreId>,
    #[schemars(
        description = "Положительный ID поставки FBO",
        range(min = 1, max = 9_223_372_036_854_775_807_u64)
    )]
    pub supply_id: u64,
    #[schemars(
        description = "Положительный ID акта из ozon_supply_order_act_summary",
        range(min = 1, max = 9_223_372_036_854_775_807_u64)
    )]
    pub act_id: u64,
    #[serde(default = "default_limit")]
    #[schemars(
        description = "Количество позиций на странице (1–1000)",
        range(min = 1, max = 1_000)
    )]
    pub limit: u32,
    #[serde(default)]
    #[schemars(
        description = "Идентификатор последнего элемента с предыдущей страницы (0 для первой страницы)",
        range(min = 0, max = 9_223_372_036_854_775_807_u64)
    )]
    pub last_id: u64,
}

const fn default_limit() -> u32 {
    100
}
