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

#[derive(Debug, Clone, Copy, Default, Deserialize, JsonSchema)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum OzonDiscountRequestStatus {
    #[default]
    All,
    New,
    Approved,
    Declined,
}

impl OzonDiscountRequestStatus {
    pub(crate) const fn as_str(self) -> &'static str {
        match self {
            Self::All => "ALL",
            Self::New => "NEW",
            Self::Approved => "APPROVED",
            Self::Declined => "DECLINED",
        }
    }
}

#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct OzonDiscountRequestsInput {
    #[serde(default)]
    #[schemars(
        description = "Канонический store_id или account_id из marketplace_accounts",
        length(min = 1, max = 128)
    )]
    pub store: Option<StoreId>,
    #[serde(default)]
    #[schemars(description = "Статус заявок на скидку: ALL, NEW, APPROVED или DECLINED")]
    pub status: OzonDiscountRequestStatus,
    #[serde(default = "default_discount_limit")]
    #[schemars(
        description = "Количество заявок на странице (1–50)",
        range(min = 1, max = 50)
    )]
    pub limit: u32,
    #[serde(default)]
    #[schemars(
        description = "Идентификатор последней заявки с предыдущей страницы (0 для первой страницы)",
        range(min = 0, max = 9_223_372_036_854_775_807_u64)
    )]
    pub last_id: u64,
}

const fn default_discount_limit() -> u32 {
    50
}

#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct OzonProductRatingBySkuInput {
    #[serde(default)]
    #[schemars(
        description = "Канонический store_id или account_id из marketplace_accounts",
        length(min = 1, max = 128)
    )]
    pub store: Option<StoreId>,
    #[schemars(
        description = "От 1 до 100 уникальных положительных SKU Ozon",
        length(min = 1, max = 100),
        inner(length(min = 1, max = 20)),
        extend("uniqueItems" = true)
    )]
    pub skus: Vec<String>,
}

#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct OzonProductDescriptionInput {
    #[serde(default)]
    #[schemars(
        description = "Канонический store_id или account_id из marketplace_accounts",
        length(min = 1, max = 128)
    )]
    pub store: Option<StoreId>,
    #[serde(default)]
    #[schemars(
        description = "Артикул товара продавца (offer_id); укажите offer_id или product_id",
        length(max = 256)
    )]
    pub offer_id: String,
    #[serde(default)]
    #[schemars(
        description = "Положительный product_id товара Ozon; укажите product_id или offer_id",
        range(min = 1, max = 9_223_372_036_854_775_807_u64)
    )]
    pub product_id: Option<u64>,
}

#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct OzonFinanceBalanceInput {
    #[serde(default)]
    #[schemars(
        description = "Канонический store_id или account_id из marketplace_accounts",
        length(min = 1, max = 128)
    )]
    pub store: Option<StoreId>,
    #[schemars(
        description = "Начало периода в формате YYYY-MM-DD",
        length(equal = 10)
    )]
    pub date_from: String,
    #[schemars(
        description = "Конец периода в формате YYYY-MM-DD (не более 30 дней от date_from)",
        length(equal = 10)
    )]
    pub date_to: String,
}
