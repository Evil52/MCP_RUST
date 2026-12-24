//! Read-only Ozon Seller API promotion (actions) MCP tools.
//!
//! These tools only read available promotions, eligible candidates, and
//! participating products. Mutating endpoints (`/v1/actions/products/update`,
//! `/v2/actions/products/deactivate`) are excluded from the allowlist.

use super::super::OzonMcp;
use super::super::inputs_actions::{
    OzonActionProductsInput, OzonDiscountRequestsInput, OzonFinanceBalanceInput,
    OzonProductDescriptionInput, OzonProductRatingBySkuInput,
};
use super::super::{
    Json, MAX_FINANCE_TRANSACTIONS_PERIOD_DAYS, MAX_IDENTIFIER_CHARS, MAX_OPAQUE_TOKEN_CHARS,
    MAX_STORE_SELECTOR_CHARS, OzonResult, Parameters, READ_ONLY_ENDPOINT_DENIED, RequestIdentity,
    StoreId, StoreOnlyInput, UNTRUSTED_DATA_CLASSIFICATION, Utc, json, redact_marketplace_pii,
    tool, validate_count, validate_date_range, validate_limit, validate_max_chars,
    validate_non_blank, validate_ozon_id,
};
use rmcp::tool_router;
use std::collections::BTreeSet;

impl OzonMcp {
    async fn get_request(
        &self,
        identity: &RequestIdentity,
        store: Option<StoreId>,
        endpoint: &'static str,
    ) -> Result<Json<OzonResult>, String> {
        if !self.client.is_get_endpoint_allowed(endpoint) {
            return Err(format!(
                "{READ_ONLY_ENDPOINT_DENIED}: endpoint={endpoint} отсутствует в явном read-only GET allowlist"
            ));
        }
        if let Some(store) = store.as_ref() {
            validate_non_blank("store", &store.0)?;
            validate_max_chars("store", &store.0, MAX_STORE_SELECTOR_CHARS)?;
        }
        let registry = self.access_registry(identity)?;
        let actor = self.request_actor(identity, &registry)?;
        Self::authorize_endpoint_for_role(actor.role, endpoint)?;
        let store = Self::resolve_store_for_actor(&registry, actor, store.as_ref())?;
        let mut data = self
            .client
            .get(&store, endpoint)
            .await
            .map_err(|error| self.ozon_error(&store, endpoint, &error))?;
        redact_marketplace_pii(&mut data);
        Ok(Json(OzonResult {
            store,
            endpoint,
            fetched_at: Utc::now().to_rfc3339(),
            data_classification: UNTRUSTED_DATA_CLASSIFICATION,
            data,
        }))
    }
}

#[tool_router(router = ozon_actions_router, vis = "pub(in crate::server)")]
impl OzonMcp {
    /// Возвращает список доступных акций Ozon через read-only `GET /v1/actions`.
    /// Инструмент не добавляет и не исключает товары из акций.
    #[tool(
        name = "ozon_actions",
        annotations(title = "Акции Ozon", read_only_hint = true)
    )]
    pub(in crate::server) async fn actions(
        &self,
        identity: RequestIdentity,
        Parameters(input): Parameters<StoreOnlyInput>,
    ) -> Result<Json<OzonResult>, String> {
        self.get_request(&identity, input.store, "/v1/actions")
            .await
    }

    /// Возвращает список товаров-кандидатов для участия в акции Ozon по актуальному
    /// cursor-контракту `POST /v2/actions/candidates` (пагинация через `last_id`).
    #[tool(
        name = "ozon_action_candidates",
        annotations(title = "Кандидаты в акцию Ozon", read_only_hint = true)
    )]
    pub(in crate::server) async fn action_candidates(
        &self,
        identity: RequestIdentity,
        Parameters(input): Parameters<OzonActionProductsInput>,
    ) -> Result<Json<OzonResult>, String> {
        validate_ozon_id("action_id", input.action_id)?;
        validate_limit(input.limit, 100)?;
        validate_max_chars("last_id", &input.last_id, MAX_OPAQUE_TOKEN_CHARS)?;
        self.request(
            &identity,
            input.store,
            "/v2/actions/candidates",
            json!({
                "action_id": input.action_id,
                "limit": input.limit,
                "last_id": input.last_id,
            }),
        )
        .await
    }

    /// Возвращает список товаров, участвующих в акции Ozon, по актуальному
    /// cursor-контракту `POST /v2/actions/products` (пагинация через `last_id`).
    #[tool(
        name = "ozon_action_products",
        annotations(title = "Товары в акции Ozon", read_only_hint = true)
    )]
    pub(in crate::server) async fn action_products(
        &self,
        identity: RequestIdentity,
        Parameters(input): Parameters<OzonActionProductsInput>,
    ) -> Result<Json<OzonResult>, String> {
        validate_ozon_id("action_id", input.action_id)?;
        validate_limit(input.limit, 100)?;
        validate_max_chars("last_id", &input.last_id, MAX_OPAQUE_TOKEN_CHARS)?;
        self.request(
            &identity,
            input.store,
            "/v2/actions/products",
            json!({
                "action_id": input.action_id,
                "limit": input.limit,
                "last_id": input.last_id,
            }),
        )
        .await
    }

    /// Возвращает список заявок покупателей на скидку Ozon по актуальному
    /// контракту `POST /v2/actions/discounts-task/list`. Только чтение, без одобрения и отклонения заявок.
    #[tool(
        name = "ozon_discount_requests",
        annotations(title = "Заявки покупателей на скидку Ozon", read_only_hint = true)
    )]
    pub(in crate::server) async fn discount_requests(
        &self,
        identity: RequestIdentity,
        Parameters(input): Parameters<OzonDiscountRequestsInput>,
    ) -> Result<Json<OzonResult>, String> {
        validate_limit(input.limit, 50)?;
        if input.last_id > i64::MAX as u64 {
            return Err("last_id превышает допустимый предел int64".to_owned());
        }
        self.request(
            &identity,
            input.store,
            "/v2/actions/discounts-task/list",
            json!({
                "last_id": input.last_id,
                "limit": input.limit,
                "status": input.status.as_str(),
            }),
        )
        .await
    }

    /// Возвращает контент-рейтинг карточек товаров Ozon (0–100) и рекомендации по
    /// заполнению групп атрибутов через read-only `POST /v1/product/rating-by-sku`.
    #[tool(
        name = "ozon_product_rating_by_sku",
        annotations(title = "Контент-рейтинг карточек Ozon", read_only_hint = true)
    )]
    pub(in crate::server) async fn product_rating_by_sku(
        &self,
        identity: RequestIdentity,
        Parameters(input): Parameters<OzonProductRatingBySkuInput>,
    ) -> Result<Json<OzonResult>, String> {
        validate_count("skus", input.skus.len(), 1, 100)?;
        let mut seen = BTreeSet::new();
        for sku in &input.skus {
            if sku.len() > 20
                || sku.starts_with('0')
                || !sku.bytes().all(|byte| byte.is_ascii_digit())
                || !sku.parse::<i64>().is_ok_and(|id| id > 0)
                || !seen.insert(sku)
            {
                return Err(
                    "INVALID_ARGUMENT: skus must contain unique positive int64 strings".to_owned(),
                );
            }
        }
        self.request(
            &identity,
            input.store,
            "/v1/product/rating-by-sku",
            json!({ "skus": input.skus }),
        )
        .await
    }

    /// Возвращает текстовое описание товара Ozon через read-only
    /// `POST /v1/product/info/description`. Укажите `offer_id` или `product_id`.
    #[tool(
        name = "ozon_product_description",
        annotations(title = "Описание товара Ozon", read_only_hint = true)
    )]
    pub(in crate::server) async fn product_description(
        &self,
        identity: RequestIdentity,
        Parameters(input): Parameters<OzonProductDescriptionInput>,
    ) -> Result<Json<OzonResult>, String> {
        validate_max_chars("offer_id", &input.offer_id, MAX_IDENTIFIER_CHARS)?;
        let has_offer_id = !input.offer_id.trim().is_empty();
        if let Some(product_id) = input.product_id {
            validate_ozon_id("product_id", product_id)?;
        }
        if !has_offer_id && input.product_id.is_none() {
            return Err("offer_id или product_id должен быть указан".to_owned());
        }
        let mut payload = serde_json::Map::new();
        if has_offer_id {
            payload.insert("offer_id".to_owned(), json!(input.offer_id));
        }
        if let Some(product_id) = input.product_id {
            payload.insert("product_id".to_owned(), json!(product_id));
        }
        self.request(
            &identity,
            input.store,
            "/v1/product/info/description",
            serde_json::Value::Object(payload),
        )
        .await
    }

    /// Возвращает сводный баланс кабинета Ozon за период до 30 дней через
    /// `POST /v1/finance/balance`. Доступно только ролям `finance` и `admin`.
    #[tool(
        name = "ozon_finance_balance",
        annotations(title = "Баланс кабинета Ozon", read_only_hint = true)
    )]
    pub(in crate::server) async fn finance_balance(
        &self,
        identity: RequestIdentity,
        Parameters(input): Parameters<OzonFinanceBalanceInput>,
    ) -> Result<Json<OzonResult>, String> {
        validate_date_range(
            &input.date_from,
            &input.date_to,
            MAX_FINANCE_TRANSACTIONS_PERIOD_DAYS,
        )?;
        self.request(
            &identity,
            input.store,
            "/v1/finance/balance",
            json!({
                "date_from": input.date_from,
                "date_to": input.date_to,
            }),
        )
        .await
    }

    /// Возвращает счётчики отзывов покупателей Ozon по статусам (`POST /v1/review/count`).
    /// Требует подписку Premium Plus или Premium Pro в кабинете Ozon.
    #[tool(
        name = "ozon_review_count",
        annotations(title = "Счётчики отзывов Ozon", read_only_hint = true)
    )]
    pub(in crate::server) async fn review_count(
        &self,
        identity: RequestIdentity,
        Parameters(input): Parameters<StoreOnlyInput>,
    ) -> Result<Json<OzonResult>, String> {
        self.request(&identity, input.store, "/v1/review/count", json!({}))
            .await
    }

    /// Возвращает счётчики вопросов покупателей Ozon по статусам (`POST /v1/question/count`).
    /// Требует подписку Premium Plus в кабинете Ozon.
    #[tool(
        name = "ozon_question_count",
        annotations(title = "Счётчики вопросов Ozon", read_only_hint = true)
    )]
    pub(in crate::server) async fn question_count(
        &self,
        identity: RequestIdentity,
        Parameters(input): Parameters<StoreOnlyInput>,
    ) -> Result<Json<OzonResult>, String> {
        self.request(&identity, input.store, "/v1/question/count", json!({}))
            .await
    }
}
