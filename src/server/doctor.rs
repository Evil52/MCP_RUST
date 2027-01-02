//! Restricted account diagnostics. Never forward provider payloads or credentials.
use super::{
    AccountScope, DateTime, Deserialize, JsonSchema, Marketplace, OzonMcp, Parameters,
    ReportingMarketplace, RequestIdentity, Role, Serialize, StoreOnlyInput, Utc, Value,
    inputs_read_coverage::WbCardErrorsInput,
};
use crate::{
    config::MarketplaceAccount,
    reporting::mcp_read::{CollectionState, DataState, ReportingSource, SourceCompleteness},
    wb::read_coverage::CardErrorsQuery,
};

#[derive(Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub(super) struct DoctorInput {
    /// Выполнить один разрешённый запрос на настроенный кабинет. Недоступно в `reporting_only`.
    #[serde(default)]
    pub probe_live: bool,
}

#[derive(Serialize, JsonSchema)]
pub(super) struct DoctorResult {
    actor_role: Role,
    checked_at: String,
    reporting_enabled: bool,
    accounts: Vec<Diagnosis>,
}

#[derive(Serialize, JsonSchema)]
struct Diagnosis {
    account_id: String,
    marketplace: ReportingMarketplace,
    credentials_configured: Option<bool>,
    performance_configured: Option<bool>,
    expires_at: Option<String>,
    days_until_expiry: Option<i64>,
    wb_missing_categories: Option<Vec<&'static str>>,
    probe_status: ProbeStatus,
    ozon_role_count: Option<usize>,
    ozon_missing_methods: Option<Vec<&'static str>>,
    wb_error_batches_on_page: Option<usize>,
    wb_more_pages: Option<bool>,
    snapshots: Option<SnapshotHealth>,
    /// Latest attempt per source among the last 20 attempts. None means unavailable.
    collectors: Option<Vec<CollectorHealth>>,
}

#[derive(Serialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
enum ProbeStatus {
    NotRequested,
    NotConfigured,
    NotAvailable,
    Failed,
    UnknownResponse,
    Succeeded,
}

#[derive(Serialize, JsonSchema)]
struct SnapshotHealth {
    state: DataState,
    cutoff_at: Option<String>,
    age_minutes: Option<i64>,
    sources: Vec<SourceCompleteness>,
}

#[derive(Serialize, JsonSchema)]
struct CollectorHealth {
    source: ReportingSource,
    status: CollectionState,
    cutoff_at: String,
    finished_at: Option<String>,
    error_class: Option<String>,
    http_status: Option<u16>,
    last_published_at: Option<String>,
}

impl Diagnosis {
    fn expiry(&mut self, now: DateTime<Utc>, expiry: DateTime<Utc>) {
        self.expires_at = Some(expiry.to_rfc3339());
        self.days_until_expiry = Some((expiry - now).num_seconds().div_euclid(86_400));
    }

    fn ozon_roles(&mut self, data: &Value, now: DateTime<Utc>) -> ProbeStatus {
        if let Some(expiry) = data["expires_at"].as_str().and_then(|s| s.parse().ok()) {
            self.expiry(now, expiry);
        }
        let Some(roles) = data["roles"].as_array() else {
            return ProbeStatus::UnknownResponse;
        };
        self.ozon_role_count = Some(roles.len());
        let mut methods = std::collections::BTreeSet::new();
        for role in roles {
            let Some(paths) = role["methods"].as_array() else {
                return ProbeStatus::UnknownResponse;
            };
            for path in paths {
                let Some(path) = path.as_str() else {
                    return ProbeStatus::UnknownResponse;
                };
                methods.insert(path);
            }
        }
        self.ozon_missing_methods = Some(
            [
                "/v3/product/list",
                "/v4/product/info/stocks",
                "/v1/analytics/data",
            ]
            .into_iter()
            .filter(|path| !methods.contains(path))
            .collect(),
        );
        ProbeStatus::Succeeded
    }

    fn wb_cards(&mut self, data: &Value) -> ProbeStatus {
        let Some(items) = data.pointer("/data/items").and_then(Value::as_array) else {
            return ProbeStatus::UnknownResponse;
        };
        self.wb_error_batches_on_page = Some(items.len());
        self.wb_more_pages = data
            .pointer("/data/cursor/next")
            .or_else(|| data.pointer("/data/next"))
            .and_then(Value::as_bool);
        ProbeStatus::Succeeded
    }
}

impl OzonMcp {
    async fn probe_account(
        &self,
        identity: &RequestIdentity,
        account: &MarketplaceAccount,
        row: &mut Diagnosis,
        now: DateTime<Utc>,
    ) -> ProbeStatus {
        if let Some(ozon) = &account.ozon {
            if !self.tool_router.map.contains_key("ozon_api_key_roles") {
                return ProbeStatus::NotAvailable;
            }
            let input = StoreOnlyInput {
                store: Some(ozon.store_id.clone()),
            };
            match self
                .ozon_api_key_roles(identity.clone(), Parameters(input))
                .await
            {
                Ok(result) => row.ozon_roles(&result.0.data, now),
                Err(_) => ProbeStatus::Failed,
            }
        } else {
            if !self.tool_router.map.contains_key("wb_product_card_errors") {
                return ProbeStatus::NotAvailable;
            }
            let input = WbCardErrorsInput {
                account: Some(account.id.clone()),
                query: CardErrorsQuery {
                    limit: 20,
                    updated_at: None,
                    batch_uuid: None,
                    ascending: false,
                },
            };
            match self
                .wb_product_card_errors(identity.clone(), Parameters(input))
                .await
            {
                Ok(result) => row.wb_cards(&result.0.data),
                Err(_) => ProbeStatus::Failed,
            }
        }
    }

    async fn reporting_health(
        &self,
        scope: &AccountScope,
        row: &mut Diagnosis,
        now: DateTime<Utc>,
    ) {
        if !self.reporting_reader.is_enabled()
            || !self.tool_router.map.contains_key("ofk_data_completeness")
        {
            return;
        }
        if let Ok(meta) = self.reporting_reader.data_completeness(scope, None).await
            && meta.account_id == scope.account_id()
            && meta.marketplace == scope.marketplace().into()
        {
            let age_minutes = meta
                .cutoff_at
                .as_deref()
                .and_then(|s| s.parse::<DateTime<Utc>>().ok())
                .map(|t| (now - t).num_minutes());
            row.snapshots = Some(SnapshotHealth {
                state: meta.state,
                cutoff_at: meta.cutoff_at,
                age_minutes,
                sources: meta.sources,
            });
        }
        if self.tool_router.map.contains_key("ofk_collection_status")
            && let Ok(status) = self.reporting_reader.collection_status(scope, 20).await
            && status.account_id == scope.account_id()
            && status.marketplace == scope.marketplace().into()
        {
            let mut seen = std::collections::BTreeSet::new();
            row.collectors = Some(
                status
                    .items
                    .into_iter()
                    .filter(|item| seen.insert(item.source))
                    .map(|item| CollectorHealth {
                        source: item.source,
                        status: item.status,
                        cutoff_at: item.cutoff_at,
                        finished_at: item.finished_at,
                        error_class: item.error_class,
                        http_status: item.http_status,
                        last_published_at: item.last_published.map(|p| p.cutoff_at),
                    })
                    .collect(),
            );
        }
    }

    pub(super) async fn diagnose(
        &self,
        identity: &RequestIdentity,
        live: bool,
    ) -> Result<DoctorResult, String> {
        let registry = self.access_registry(identity)?;
        let actor = self.request_actor(identity, &registry)?;
        if self.reporting_only && live {
            return Err(
                "REPORTING_INVALID_REQUEST: probe_live недоступен в reporting_only".to_owned(),
            );
        }
        let now = Utc::now();
        let mut accounts = vec![];
        for account in registry
            .accounts
            .iter()
            .filter(|a| actor.can_access_account(a))
        {
            let scope = Self::reporting_scope(account)?;
            let mut row = Diagnosis {
                account_id: account.id.clone(),
                marketplace: scope.marketplace(),
                credentials_configured: None,
                performance_configured: None,
                expires_at: None,
                days_until_expiry: None,
                wb_missing_categories: None,
                probe_status: ProbeStatus::NotAvailable,
                ozon_role_count: None,
                ozon_missing_methods: None,
                wb_error_batches_on_page: None,
                wb_more_pages: None,
                snapshots: None,
                collectors: None,
            };
            self.reporting_health(&scope, &mut row, now).await;
            if !self.reporting_only {
                let configured = if let Some(ozon) = &account.ozon {
                    row.performance_configured =
                        Some(self.performance_client.is_configured(&ozon.store_id));
                    self.client.is_configured(&ozon.store_id)
                } else {
                    if account.marketplace == Marketplace::Wildberries
                        && let Some((expiry, missing)) =
                            self.wb_client.token_diagnostics(&account.id)
                    {
                        row.expiry(now, expiry);
                        row.wb_missing_categories = Some(missing);
                    }
                    self.wb_client.is_configured(&account.id)
                };
                row.credentials_configured = Some(configured);
                row.probe_status = if !configured {
                    ProbeStatus::NotConfigured
                } else if live {
                    self.probe_account(identity, account, &mut row, now).await
                } else {
                    ProbeStatus::NotRequested
                };
            }
            accounts.push(row);
        }
        Ok(DoctorResult {
            actor_role: actor.role,
            checked_at: now.to_rfc3339(),
            reporting_enabled: self.reporting_reader.is_enabled(),
            accounts,
        })
    }
}
