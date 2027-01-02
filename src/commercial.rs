//! One commercial worker owns exactly one immutable tenant and one ledger.
//! No request can choose a tenant, an upstream URL, a secret or a data policy.
mod billing;
mod operator;
#[cfg(test)]
mod tests;
mod vault;

use crate::{
    auth::JwtAuthenticator,
    config::{AccessRegistry, AppConfig, AuthConfig, Marketplace, McpDataMode, StoreId},
    server::OzonMcp,
};
use anyhow::{Context as _, Result, ensure};
use billing::{Accounts, Meter, Policy};
use mcp_ozon_client::{
    ozon::OzonClient,
    ozon_performance::PerformanceClient,
    seller_oauth::{OAuthApp, SellerGrant},
};
use mcp_transport::{marketplace_quota::SharedQuota, meter};
use mcp_wb_client::wb::{WbAccess, WbClient};
pub use operator::operate;
use serde::Deserialize;
use std::{
    collections::{BTreeMap, BTreeSet},
    fs::File,
    io::Read as _,
    net::SocketAddr,
    path::{Path, PathBuf},
    sync::Arc,
};
use vault::Vault;
use zeroize::Zeroizing;

#[derive(Default, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
enum DataPolicy {
    LocalOnly,
    #[default]
    ExternalRestricted,
    SyntheticDemo,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Profile {
    tenant: String,
    #[serde(default)]
    enabled: bool,
    #[serde(default)]
    data_policy: DataPolicy,
    bind: SocketAddr,
    issuer: String,
    audience: String,
    registry: PathBuf,
    state_dir: PathBuf,
    key_file: PathBuf,
    ozon: Option<Ozon>,
    wb_service_id: Option<String>,
    billing: Policy,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Ozon {
    client_id: String,
    redirect_uri: String,
    scopes: Vec<String>,
}

fn running(flag: &Path) -> bool {
    matches!(std::fs::symlink_metadata(flag),Err(e) if e.kind()==std::io::ErrorKind::NotFound)
}

fn read_profile() -> Result<Profile> {
    let path = std::env::var("MCP_TENANT_CONFIG").context("set MCP_TENANT_CONFIG")?;
    ensure!(
        Path::new(&path).is_absolute(),
        "MCP_TENANT_CONFIG must be absolute"
    );
    let mut bytes = Vec::new();
    File::open(path)?.take(262_145).read_to_end(&mut bytes)?;
    ensure!(bytes.len() <= 262_144, "tenant config too large");
    serde_json::from_slice(&bytes)
        .map_err(|_| anyhow::anyhow!("invalid tenant config; check fields and types"))
}
fn secret(vault: &Vault, slot: &str) -> Result<String> {
    let bytes = vault.load_bytes(slot)?.context("missing tenant secret")?;
    vault::secret_string(bytes)
}

fn wb_service_secret(vault: &Vault) -> Result<Zeroizing<String>> {
    secret(vault, "wb-service-secret").map(Zeroizing::new)
}
impl Profile {
    fn validate(&self) -> Result<()> {
        ensure!(
            (1..=64).contains(&self.tenant.len())
                && self.tenant.bytes().all(|b| b.is_ascii_lowercase()
                    || b.is_ascii_digit()
                    || matches!(b, b'-' | b'_')),
            "invalid tenant"
        );
        ensure!(
            self.bind.ip().is_loopback() && self.bind.port() != 0,
            "tenant listener must use a fixed loopback address"
        );
        let audience = reqwest::Url::parse(&self.audience)?;
        ensure!(
            audience.path() == format!("/{}/mcp", self.tenant)
                && audience.query().is_none()
                && audience.fragment().is_none(),
            "audience must identify exactly this tenant"
        );
        ensure!(
            self.registry.is_absolute()
                && self.state_dir.is_absolute()
                && self.key_file.is_absolute()
                && self.state_dir.file_name().and_then(|n| n.to_str()) == Some(&self.tenant),
            "use absolute paths and tenant-specific state"
        );
        if let Some(id) = &self.wb_service_id {
            mcp_transport::marketplace_quota::QuotaKey::wb_service(id, "preflight")?;
        }
        self.billing.validate()
    }
    fn require_live(&self) -> Result<()> {
        ensure!(self.enabled, "tenant disabled by operator");
        ensure!(
            self.data_policy == DataPolicy::LocalOnly,
            "live tools require LOCAL_ONLY; use mcp-marketplace-demo for synthetic data"
        );
        ensure!(running(&self.state_dir.join("DISABLED")), "tenant disabled");
        Ok(())
    }
    fn runtime(&self) -> Result<(AppConfig, Arc<AccessRegistry>)> {
        self.validate()?;
        // Bootstrap auth and the registry without touching any env or legacy keys.
        let mut cfg = AppConfig::from_lookup(|k| {
            Some(match k {
                "MCP_ACCESS_CONFIG" => self.registry.to_str()?.to_owned(),
                "MCP_BIND" => self.bind.to_string(),
                "MCP_AUTH_MODE" => "jwt".into(),
                "MCP_JWT_ISSUER" => self.issuer.clone(),
                "MCP_JWT_AUDIENCE" | "MCP_PUBLIC_URL" => self.audience.clone(),
                "MCP_JWT_REQUIRED_SCOPES" => "mcp:tools mcp:local-model".into(),
                "MCP_DATA_MODE" => "reporting_only".into(),
                _ => return None,
            })
        })?;
        cfg.data_mode = McpDataMode::LiveAnalytics;
        let registry = cfg.registry.load()?;
        ensure!(
            !registry.accounts.is_empty()
                && registry
                    .accounts
                    .iter()
                    .all(|a| a.organization == self.tenant),
            "every store must belong to this tenant"
        );
        let mut sellers = BTreeSet::new();
        let mut wb_sids = BTreeSet::new();
        for a in &registry.accounts {
            match a.marketplace {
                Marketplace::Ozon => ensure!(
                    a.ozon.is_some()
                        && a.seller_client_id
                            .parse::<u64>()
                            .is_ok_and(|n| n != 0 && n.to_string() == a.seller_client_id)
                        && sellers.insert(&a.seller_client_id),
                    "missing or duplicate Ozon seller"
                ),
                Marketplace::Wildberries => {
                    let sid = a
                        .wildberries
                        .as_ref()
                        .and_then(|w| w.seller_sid.as_deref())
                        .context("WB seller_sid is mandatory")?;
                    ensure!(wb_sids.insert(sid), "duplicate WB seller");
                }
            }
        }
        ensure!(
            sellers.is_empty() == self.ozon.is_none(),
            "configure OAuth exactly when using Ozon"
        );
        ensure!(
            !wb_sids.is_empty() || self.wb_service_id.is_none(),
            "WB service without sellers"
        );
        if let Some(o) = &self.ozon {
            OAuthApp::new(
                o.client_id.clone(),
                "placeholder".into(),
                o.redirect_uri.clone(),
                o.scopes.clone(),
            )?;
        }
        cfg.registry
            .set_tenant_stop(self.state_dir.join("DISABLED").into());
        Ok((cfg, registry))
    }
    fn location(&self) -> vault::Location<'_> {
        vault::Location {
            tenant: &self.tenant,
            dir: &self.state_dir,
            key_file: &self.key_file,
        }
    }
    fn vault(&self) -> Result<Arc<Vault>> {
        Vault::open(self.location()).map(Arc::new)
    }
    fn grants(
        &self,
        registry: &AccessRegistry,
        vault: &Arc<Vault>,
    ) -> Result<BTreeMap<StoreId, SellerGrant>> {
        let mut grants = BTreeMap::new();
        if let Some(o) = &self.ozon {
            let app = OAuthApp::new(
                o.client_id.clone(),
                secret(vault, "ozon-client-secret")?,
                o.redirect_uri.clone(),
                o.scopes.clone(),
            )?;
            for a in &registry.accounts {
                if let Some(o) = &a.ozon {
                    grants.insert(
                        o.store_id.clone(),
                        app.grant(
                            &self.tenant,
                            o.store_id.clone(),
                            &a.seller_client_id,
                            Arc::clone(vault) as Arc<dyn mcp_ozon_client::seller_oauth::TokenStore>,
                        )?,
                    );
                }
            }
        }
        Ok(grants)
    }
    fn wb_access(
        &self,
        registry: &AccessRegistry,
        vault: &Vault,
    ) -> Result<BTreeMap<String, WbAccess>> {
        let key = self
            .wb_service_id
            .as_ref()
            .map(|_| wb_service_secret(vault))
            .transpose()?;
        let mut accounts = BTreeMap::new();
        for a in &registry.accounts {
            if let Some(w) = &a.wildberries {
                let sid = w.seller_sid.as_deref().context("missing SID")?;
                let access = WbAccess::cloud(
                    secret(vault, &format!("wb-token/{}", a.id))?,
                    sid,
                    self.wb_service_id.as_deref(),
                    key.as_ref().map(|k| k.as_str()),
                )?;
                accounts.insert(a.id.clone(), access);
            }
        }
        Ok(accounts)
    }
}

fn allowed_accounts(registry: &AccessRegistry) -> Accounts {
    let mut accounts = Accounts::new();
    for a in &registry.accounts {
        if let Some(o) = &a.ozon {
            accounts
                .entry("ozon")
                .or_default()
                .insert(o.store_id.0.clone());
            if o.performance.is_some() {
                accounts
                    .entry("performance")
                    .or_default()
                    .insert(o.store_id.0.clone());
            }
        } else if a.wildberries.is_some() {
            accounts.entry("wb").or_default().insert(a.id.clone());
        }
    }
    accounts
}

/// Assemble only live read-only tools. No shared reports, write runtime or
/// reporting database can be selected by environment variables in this mode.
pub async fn start() -> Result<(AppConfig, OzonMcp)> {
    start_worker(read_profile()?, None).await
}

/// A standby shares the active worker's local state and listener address.
/// It opens no sockets and reads no credentials until it owns the writer lease.
pub async fn start_standby() -> Result<(AppConfig, OzonMcp)> {
    let target = read_profile()?;
    target.validate()?;
    target.require_live()?;
    target.billing.check_report_rates()?;
    let mut announced = false;
    loop {
        if let Some(vault) = Vault::try_open(target.location())? {
            // Read the latest policy and registry after handover. Never switch
            // tenants, sockets or state underneath an already waiting process.
            let profile = read_profile()?;
            ensure!(
                profile.location() == target.location() && profile.bind == target.bind,
                "standby target changed; restart with the new profile"
            );
            return start_worker(profile, Some(Arc::new(vault))).await;
        }
        if !announced {
            tracing::warn!("waiting for tenant lease");
            announced = true;
        }
        tokio::time::sleep(std::time::Duration::from_secs(1)).await;
        target.require_live()?;
    }
}

async fn start_worker(
    profile: Profile,
    acquired: Option<Arc<Vault>>,
) -> Result<(AppConfig, OzonMcp)> {
    let (cfg, registry) = profile.runtime()?;
    profile.require_live()?;
    profile.billing.check_report_rates()?;
    ensure!(
        [
            "MCP_REPORTING_DATABASE_URL",
            "MCP_REPORT_REFRESH_DATABASE_URL",
            "MCP_DEV_ACTOR_ID",
            "MCP_AUTH_MODE",
            "MCP_DATA_MODE",
            "MCP_ACCESS_CONFIG",
            "MCP_TRANSPORT",
            "OZON_API_BASE_URL"
        ]
        .iter()
        .all(|k| std::env::var_os(k).is_none()),
        "remove legacy MCP settings from the tenant worker"
    );
    let quota = SharedQuota::from_env();
    ensure!(
        profile.wb_service_id.is_none() || quota.is_enabled(),
        "registered WB service requires shared quota storage"
    );
    quota.preflight().await?;
    let vault = match acquired {
        Some(vault) => vault,
        None => profile.vault()?,
    };
    let grants = profile.grants(&registry, &vault)?;
    let access = profile.wb_access(&registry, &vault)?;
    let accounts = allowed_accounts(&registry);
    // Both clients share the same grant and refresh lock per store.
    let performance_grants = grants
        .iter()
        .filter(|(store, _)| {
            accounts
                .get("performance")
                .is_some_and(|ids| ids.contains(&store.0))
        })
        .map(|(store, grant)| (store.clone(), grant.clone()))
        .collect();
    let budget = meter::Budget::new(Arc::new(Meter::open(profile.billing, accounts, vault)?));
    let ozon = OzonClient::new_oauth(cfg.request_timeout, grants)?.with_budget(budget.clone());
    let performance = PerformanceClient::new_oauth(cfg.request_timeout, performance_grants)?
        .with_budget(budget.clone());
    let wb = WbClient::from_access(cfg.request_timeout, access)?.with_budget(budget);
    let AuthConfig::Jwt(jwt) = &cfg.auth else {
        anyhow::bail!("tenant requires JWT")
    };
    let auth = JwtAuthenticator::new(jwt.clone(), cfg.registry.clone())?;
    let server = OzonMcp::new_authenticated(ozon, cfg.registry.clone(), auth)
        .with_wildberries_client(wb)
        .with_performance_client(performance);
    Ok((cfg, server))
}
