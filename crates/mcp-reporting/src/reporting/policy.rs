use std::collections::BTreeSet;

use anyhow::{Context, Result, bail, ensure};
use serde::{Deserialize, Serialize};

use super::registry::ReportRegistry;

const POLICY_VERSION: u32 = 1;
const POLICY_MAX_BYTES: usize = 1024 * 1024;
const MAX_AUDIENCES: usize = 64;
const MAX_MANAGERS_PER_AUDIENCE: usize = 64;
const MAX_ACCOUNTS_PER_MANAGER: usize = 64;
const MAX_IDENTIFIER_BYTES: usize = 128;
const MAX_ENV_NAME_BYTES: usize = 128;

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DailyReportPolicy {
    pub version: u32,
    pub enabled: bool,
    pub timezone: String,
    pub sender_email_env: String,
    pub audiences: Vec<AudiencePolicy>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AudiencePolicy {
    pub id: String,
    pub email_env: String,
    pub managers: Vec<ManagerScope>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ManagerScope {
    pub actor_id: String,
    pub account_ids: BTreeSet<String>,
}

impl DailyReportPolicy {
    /// Parses a bounded, credential-free routing policy and validates every
    /// manager/account edge against the authoritative access registry.
    pub fn from_slice(bytes: &[u8], registry: &impl ReportRegistry) -> Result<Self> {
        ensure!(
            bytes.len() <= POLICY_MAX_BYTES,
            "daily report policy exceeds 1 MiB"
        );
        let policy: Self = serde_json::from_slice(bytes)
            .context("daily report policy must be valid strict JSON")?;
        policy.validate(registry)?;
        Ok(policy)
    }

    pub fn validate(&self, registry: &impl ReportRegistry) -> Result<()> {
        ensure!(
            self.version == POLICY_VERSION,
            "unsupported daily report policy version: {}",
            self.version
        );
        ensure!(
            self.timezone == "Asia/Yekaterinburg",
            "daily reports must use Asia/Yekaterinburg"
        );
        validate_env_name(&self.sender_email_env)?;
        ensure!(
            !self.audiences.is_empty() && self.audiences.len() <= MAX_AUDIENCES,
            "daily report audiences count is outside the supported range"
        );

        let mut audience_ids = BTreeSet::new();
        let mut email_envs = BTreeSet::new();
        let mut routed_accounts = BTreeSet::new();
        for audience in &self.audiences {
            validate_identifier(&audience.id, "audience id")?;
            ensure!(
                audience_ids.insert(audience.id.as_str()),
                "daily report audience ids must be unique"
            );
            validate_env_name(&audience.email_env)?;
            ensure!(
                audience.email_env != self.sender_email_env,
                "sender and recipient email env names must be different"
            );
            ensure!(
                email_envs.insert(audience.email_env.as_str()),
                "daily report recipient email env names must be unique"
            );
            ensure!(
                !audience.managers.is_empty()
                    && audience.managers.len() <= MAX_MANAGERS_PER_AUDIENCE,
                "manager scope count is outside the supported range"
            );

            let mut manager_ids = BTreeSet::new();
            for manager in &audience.managers {
                validate_identifier(&manager.actor_id, "manager actor id")?;
                ensure!(
                    manager_ids.insert(manager.actor_id.as_str()),
                    "manager actor ids must be unique inside an audience"
                );
                ensure!(
                    !manager.account_ids.is_empty()
                        && manager.account_ids.len() <= MAX_ACCOUNTS_PER_MANAGER,
                    "manager account count is outside the supported range"
                );
                let is_manager = registry
                    .is_manager(&manager.actor_id)
                    .with_context(|| format!("unknown report manager {}", manager.actor_id))?;
                ensure!(
                    is_manager,
                    "report manager {} must have the manager role",
                    manager.actor_id
                );

                for account_id in &manager.account_ids {
                    validate_identifier(account_id, "account id")?;
                    let account = registry
                        .account(account_id)
                        .with_context(|| format!("unknown report account {account_id}"))?;
                    ensure!(
                        account.manager_id == manager.actor_id,
                        "account {account_id} is not owned by manager {}",
                        manager.actor_id
                    );
                    ensure!(
                        routed_accounts.insert(account_id.as_str()),
                        "report accounts must not be routed more than once"
                    );
                }
            }
        }
        Ok(())
    }
}

fn validate_identifier(value: &str, label: &str) -> Result<()> {
    if value.is_empty()
        || value.len() > MAX_IDENTIFIER_BYTES
        || !value
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-'))
    {
        bail!("{label} must be a non-empty bounded identifier");
    }
    Ok(())
}

fn validate_env_name(value: &str) -> Result<()> {
    if value.is_empty()
        || value.len() > MAX_ENV_NAME_BYTES
        || !value
            .bytes()
            .all(|byte| byte.is_ascii_uppercase() || byte.is_ascii_digit() || byte == b'_')
        || value.as_bytes()[0].is_ascii_digit()
    {
        bail!("email environment variable name is invalid");
    }
    Ok(())
}
