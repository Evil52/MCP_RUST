//! Collection scope is independent of report recipients and mail credentials.

use std::collections::BTreeSet;

use anyhow::{Context, Result, ensure};
use serde::{Deserialize, Serialize};

use super::registry::ReportRegistry;

use super::{BUSINESS_TIMEZONE, policy::DailyReportPolicy};

const MAX_POLICY_BYTES: usize = 1024 * 1024;
const MAX_ACCOUNTS: usize = 64;

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CollectionPolicy {
    pub version: u32,
    pub enabled: bool,
    pub timezone: String,
    pub account_ids: Vec<String>,
}

impl CollectionPolicy {
    /// Accepts the standalone collection format or a fully validated legacy
    /// delivery policy. Never resolves email addresses or marketplace secrets.
    pub fn from_slice(bytes: &[u8], registry: &impl ReportRegistry) -> Result<Self> {
        #[derive(Deserialize)]
        #[serde(untagged)]
        enum Input {
            Collection(CollectionPolicy),
            Legacy(DailyReportPolicy),
        }
        ensure!(
            bytes.len() <= MAX_POLICY_BYTES,
            "collection policy exceeds 1 MiB"
        );
        let policy = match serde_json::from_slice(bytes)
            .context("collection policy must be valid strict JSON")?
        {
            Input::Collection(policy) => policy,
            Input::Legacy(policy) => {
                policy.validate(registry)?;
                Self {
                    version: policy.version,
                    enabled: policy.enabled,
                    timezone: policy.timezone,
                    account_ids: policy
                        .audiences
                        .into_iter()
                        .flat_map(|audience| audience.managers)
                        .flat_map(|manager| manager.account_ids)
                        .collect(),
                }
            }
        };
        policy.validate(registry)?;
        Ok(policy)
    }

    pub fn validate(&self, registry: &impl ReportRegistry) -> Result<()> {
        ensure!(self.version == 1, "unsupported collection policy version");
        ensure!(
            self.timezone == BUSINESS_TIMEZONE,
            "unsupported collection timezone"
        );
        ensure!(
            !self.account_ids.is_empty() && self.account_ids.len() <= MAX_ACCOUNTS,
            "collection account count is outside the supported range"
        );
        let mut seen = BTreeSet::new();
        for id in &self.account_ids {
            ensure!(
                !id.is_empty()
                    && id.len() <= 128
                    && id
                        .bytes()
                        .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-')),
                "invalid collection account identifier"
            );
            ensure!(seen.insert(id), "duplicate collection account");
            ensure!(registry.account(id).is_some(), "unknown collection account");
        }
        Ok(())
    }
}
