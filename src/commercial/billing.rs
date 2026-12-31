//! Durable, conservative reservations. A failed request can still be billable.
use super::vault::Vault;
use anyhow::{Context as _, Result, ensure};
use chrono::{Datelike as _, NaiveDate, Utc};
use mcp_transport::meter::Admission;
use serde::{Deserialize, Serialize};
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{Arc, Mutex},
};

const SLOT: &str = "reservations/v1";
pub(super) type Accounts = BTreeMap<&'static str, BTreeSet<String>>;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Policy {
    version: String,
    #[serde(default)]
    allow_paid: bool,
    max_daily_requests: u64,
    max_monthly_requests: u64,
    max_daily_kopecks: u64,
    max_monthly_kopecks: u64,
    rates: BTreeMap<String, Rate>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Rate {
    units_per_request: u64,
    kopecks_per_unit: Option<u64>,
}

#[derive(Deserialize, Serialize, Default, Clone, Copy)]
#[serde(deny_unknown_fields)]
struct Totals {
    requests: u64,
    units: u64,
    kopecks: u64,
}
impl Totals {
    fn add(&mut self, delta: Self) -> Option<()> {
        self.requests = self.requests.checked_add(delta.requests)?;
        self.units = self.units.checked_add(delta.units)?;
        self.kopecks = self.kopecks.checked_add(delta.kopecks)?;
        Some(())
    }
}
#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Bucket {
    day: NaiveDate,
    account: String,
    route: String,
    version: String,
    total: Totals,
}
#[derive(Deserialize, Serialize, Default)]
#[serde(deny_unknown_fields)]
struct Ledger {
    entries: Vec<Bucket>,
}
impl Ledger {
    fn totals(&self, date: NaiveDate) -> Option<(Totals, Totals)> {
        let mut daily = Totals::default();
        let mut monthly = Totals::default();
        for row in &self.entries {
            if row.day > date {
                return None;
            }
            if row.day == date {
                daily.add(row.total)?;
            }
            if row.day.year() == date.year() && row.day.month() == date.month() {
                monthly.add(row.total)?;
            }
        }
        Some((daily, monthly))
    }
}
pub(super) struct Meter<Lease = std::fs::File> {
    policy: Policy,
    accounts: Accounts,
    vault: Arc<Vault<Lease>>,
    ledger: Mutex<Option<Ledger>>,
}
impl Policy {
    pub(super) fn validate(&self) -> Result<()> {
        ensure!(
            !self.version.is_empty()
                && self.version.len() <= 80
                && self
                    .version
                    .bytes()
                    .all(|c| c.is_ascii_alphanumeric() || matches!(c, b'-' | b'_' | b'.')),
            "invalid tariff version"
        );
        ensure!(
            self.rates
                .iter()
                .all(|(name, rate)| rate.units_per_request > 0
                    && name.len() <= 256
                    && !name.contains(['?', '#', '*'])
                    && matches!(
                        name.split_once(':'),
                        Some(("ozon" | "performance" | "wb", _))
                    )),
            "invalid billing route or units"
        );
        Ok(())
    }
    fn charge(&self, route: &str) -> Option<Totals> {
        let rate = self.rates.get(route)?;
        let kopecks = rate.kopecks_per_unit?.checked_mul(rate.units_per_request)?;
        if kopecks > 0 && !self.allow_paid {
            return None;
        }
        Some(Totals {
            requests: 1,
            units: rate.units_per_request,
            kopecks,
        })
    }
    fn warning(&self, daily: Totals, monthly: Totals) -> bool {
        [
            (daily.requests, self.max_daily_requests),
            (daily.kopecks, self.max_daily_kopecks),
            (monthly.requests, self.max_monthly_requests),
            (monthly.kopecks, self.max_monthly_kopecks),
        ]
        .iter()
        .any(|&(n, max)| max > 0 && u128::from(n) * 5 >= u128::from(max) * 4)
    }
}
impl Meter {
    pub(super) fn initialize(vault: &Vault) -> Result<()> {
        ensure!(vault.load_bytes(SLOT)?.is_none(), "ledger already exists");
        vault.put(SLOT, &serde_json::to_vec(&Ledger::default())?)
    }
    fn reserve_at(
        &self,
        date: NaiveDate,
        market: &str,
        account: &str,
        endpoint: &str,
    ) -> Option<()> {
        if !self.accounts.get(market)?.contains(account) {
            return None;
        }
        let route = format!("{market}:{endpoint}");
        let delta = self.policy.charge(&route)?;
        let mut guard = self.ledger.lock().ok()?;
        if !super::running(&self.vault.dir().join("DISABLED")) {
            return None;
        }
        let ledger = guard.as_mut()?;
        let (mut daily, mut monthly) = ledger.totals(date)?;
        let already_warned = self.policy.warning(daily, monthly);
        daily.add(delta)?;
        monthly.add(delta)?;
        if daily.requests > self.policy.max_daily_requests
            || monthly.requests > self.policy.max_monthly_requests
            || daily.kopecks > self.policy.max_daily_kopecks
            || monthly.kopecks > self.policy.max_monthly_kopecks
        {
            return None;
        }
        // Retain current and previous month's aggregate counts, no raw responses.
        let month = date.with_day(1)?;
        let oldest = month.checked_sub_months(chrono::Months::new(1))?;
        ledger.entries.retain(|row| row.day >= oldest);
        if let Some(row) = ledger.entries.iter_mut().find(|r| {
            r.day == date
                && r.account == account
                && r.route == route
                && r.version == self.policy.version
        }) {
            row.total.add(delta)?;
        } else {
            ledger.entries.push(Bucket {
                day: date,
                account: account.to_owned(),
                route,
                version: self.policy.version.clone(),
                total: delta,
            });
        }
        if serde_json::to_vec(ledger)
            .ok()
            .and_then(|b| self.vault.put(SLOT, &b).ok())
            .is_none()
        {
            *guard = None;
            drop(guard);
            tracing::error!("billing ledger unavailable; outbound requests disabled");
            return None;
        }
        drop(guard);
        if !already_warned && self.policy.warning(daily, monthly) {
            tracing::warn!("marketplace budget reached 80%");
        }
        Some(())
    }
}
impl<Lease> Meter<Lease> {
    pub(super) fn open(
        policy: Policy,
        accounts: Accounts,
        vault: Arc<Vault<Lease>>,
    ) -> Result<Self> {
        policy.validate()?;
        let data = vault
            .load_bytes(SLOT)?
            .context("missing ledger; provision a new tenant with init")?;
        let ledger: Ledger = serde_json::from_slice(&data)?;
        Ok(Self {
            policy,
            accounts,
            vault,
            ledger: Mutex::new(Some(ledger)),
        })
    }
    pub(super) fn usage(&self) -> Result<serde_json::Value> {
        self.usage_at(Utc::now().date_naive())
    }
    fn usage_at(&self, now: NaiveDate) -> Result<serde_json::Value> {
        let guard = self.ledger.lock().ok().context("ledger unavailable")?;
        let ledger = guard.as_ref().context("ledger disabled")?;
        let (daily, monthly) = ledger
            .totals(now)
            .context("clock rollback or invalid totals")?;
        let days = now
            .with_day(1)
            .and_then(|d| d.checked_add_months(chrono::Months::new(1)))
            .and_then(|d| d.pred_opt())
            .context("invalid date")?
            .day();
        let projection =
            (u128::from(monthly.kopecks) * u128::from(days)).div_ceil(u128::from(now.day()));
        let report = serde_json::json!({"date_utc":now,"daily":daily,"monthly":monthly,
            "projected_month_kopecks":u64::try_from(projection)?,
            "at_least_80_percent":self.policy.warning(daily,monthly),"reservations":ledger.entries});
        drop(guard);
        Ok(report)
    }
}
impl Admission for Meter {
    fn admit(&self, market: &str, account: &str, endpoint: &str) -> bool {
        self.reserve_at(Utc::now().date_naive(), market, account, endpoint)
            .is_some()
    }
}

#[cfg(test)]
mod tests;
