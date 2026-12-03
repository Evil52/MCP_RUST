//! Bounded read-only input contracts for Ozon Seller API promotion methods.

use super::{Deserialize, JsonSchema, StoreId};

#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct OzonActionProductsInput {
    #[serde(default)]
    #[schemars(
        description = "Канонический store_id или account_id из marketplace_accounts",
        length(min = 1, max = 128)
    )]
    pub store: Option<StoreId>,
    #[schemars(
        description = "Положительный ID акции Ozon из ozon_actions",
        range(min = 1, max = 9_223_372_036_854_775_807_u64)
    )]
    pub action_id: u64,
    #[serde(default = "default_action_limit")]
    #[schemars(
        description = "Количество товаров на странице (1–100)",
        range(min = 1, max = 100)
    )]
    pub limit: u32,
    #[serde(default)]
    #[schemars(
        description = "Идентификатор последнего значения с предыдущей страницы (last_id). Для первой страницы оставьте пустым",
        length(max = 4_096)
    )]
    pub last_id: String,
}

const fn default_action_limit() -> u32 {
    100
}
