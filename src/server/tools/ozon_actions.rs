//! Read-only Ozon Seller API promotion (actions) MCP tools.
//!
//! These tools only read available promotions, eligible candidates, and
//! participating products. Mutating endpoints (`/v1/actions/products/update`,
//! `/v2/actions/products/deactivate`) are excluded from the allowlist.

use super::super::OzonMcp;
use super::super::inputs_actions::OzonActionProductsInput;
use super::super::{
    Json, MAX_OPAQUE_TOKEN_CHARS, MAX_STORE_SELECTOR_CHARS, OzonResult, Parameters,
    READ_ONLY_ENDPOINT_DENIED, RequestIdentity, StoreId, StoreOnlyInput,
    UNTRUSTED_DATA_CLASSIFICATION, Utc, json, redact_marketplace_pii, tool, validate_limit,
    validate_max_chars, validate_non_blank, validate_ozon_id,
};
use rmcp::tool_router;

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
        let (registry, actor) = self.access_context(identity)?;
        Self::authorize_endpoint_for_role(actor.role, endpoint)?;
        let store = Self::resolve_store_for_actor(&registry, &actor, store.as_ref())?;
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
}
