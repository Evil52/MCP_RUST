//! Durable, conservative reservations. A failed request can still be billable.
use super::vault::{MAX_RECORD, Vault};
use anyhow::{Context as _, Result, ensure};
use chrono::{Datelike as _, NaiveDate, Utc};
use mcp_transport::meter::{Admission, Reservation};
use serde::{Deserialize, Serialize};
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{Arc, Mutex},
};

const SLOT: &str = "reservations/v1";
const POLICY_SLOT: &str = "billing-policy/v1";
pub(super) type Accounts = BTreeMap<&'static str, BTreeSet<String>>;

#[derive(Deserialize, Serialize, PartialEq, Eq)]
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

#[derive(Deserialize, Serialize, PartialEq, Eq)]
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
    /// Size of the last successful plaintext snapshot, excluding AEAD overhead.
    #[serde(skip)]
    persisted_bytes: usize,
}
impl Ledger {
    fn read<Lease>(vault: &Vault<Lease>) -> Result<Self> {
        let data = vault
            .load_bytes(SLOT)?
            .context("missing ledger; provision a new tenant with init")?;
        let mut ledger: Self = serde_json::from_slice(&data)?;
        ledger.persisted_bytes = data.len();
        Ok(ledger)
    }

    const fn near_capacity(&self) -> bool {
        self.persisted_bytes >= (MAX_RECORD * 4).div_ceil(5)
    }

    fn persist(&mut self, vault: &Vault) -> Result<()> {
        // Only initialization may create the first snapshot. Never silently
        // replace a missing or truncated ledger from stale in-memory state.
        ensure!(
            vault.record_size(SLOT)? == self.persisted_bytes,
            "billing snapshot size changed"
        );
        let bytes = serde_json::to_vec(&self)?;
        vault.put(SLOT, &bytes)?;
        self.persisted_bytes = bytes.len();
        Ok(())
    }

    fn retract(
        &mut self,
        date: NaiveDate,
        account: &str,
        route: &str,
        policy: &Policy,
    ) -> Option<()> {
        let delta = policy.charge(route)?;
        let index = self.entries.iter().position(|row| {
            row.day == date
                && row.account == account
                && row.route == route
                && row.version == policy.version
        })?;
        let previous = self.entries[index].total;
        let remaining = Totals {
            requests: previous.requests.checked_sub(delta.requests)?,
            units: previous.units.checked_sub(delta.units)?,
            kopecks: previous.kopecks.checked_sub(delta.kopecks)?,
        };
        if remaining.requests == 0 {
            if remaining.units != 0 || remaining.kopecks != 0 {
                return None;
            }
            self.entries.remove(index);
        } else {
            self.entries[index].total = remaining;
        }
        Some(())
    }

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
pub(super) struct Meter {
    // Drop the publication before the writer lease can pass to a new owner.
    _publication: std::fs::File,
    policy: Policy,
    accounts: Accounts,
    vault: Arc<Vault>,
    ledger: Mutex<Option<Ledger>>,
}
impl Policy {
    /// Keep historical tariffs readable for usage, key rotation and shutdown.
    pub(super) fn check_report_rates(&self) -> Result<()> {
        use mcp_wb_client::wb::recent_policy::{REPORT_CREATE_LABEL, REPORT_STATUS_LABEL};

        const LEGACY: &str = "wb:analytics:/api/v2/nm-report/downloads";
        ensure!(
            !self.rates.contains_key(LEGACY),
            "Remove obsolete billing rate {LEGACY}. Set wb:{REPORT_STATUS_LABEL} if you check \
             report status and wb:{REPORT_CREATE_LABEL} if you create reports."
        );
        Ok(())
    }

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
    fn retract(&self, date: NaiveDate, market: &str, account: &str, endpoint: &str) -> bool {
        let route = format!("{market}:{endpoint}");
        let Ok(mut guard) = self.ledger.lock() else {
            return false;
        };
        let Some(ledger) = guard.as_mut() else {
            return false;
        };
        if ledger
            .retract(date, account, &route, &self.policy)
            .is_none()
            || ledger.persist(&self.vault).is_err()
        {
            *guard = None;
            drop(guard);
            tracing::error!("billing reversal failed; outbound requests disabled");
            return false;
        }
        true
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
        let was_near_capacity = ledger.near_capacity();
        if ledger.persist(&self.vault).is_err() {
            *guard = None;
            drop(guard);
            tracing::error!("billing ledger unavailable; outbound requests disabled");
            return None;
        }
        let crossed_capacity = !was_near_capacity && ledger.near_capacity();
        let ledger_bytes = ledger.persisted_bytes;
        drop(guard);
        if crossed_capacity {
            tracing::warn!(
                ledger_bytes,
                limit_bytes = MAX_RECORD,
                "billing ledger reached 80% of record capacity"
            );
        }
        if !already_warned && self.policy.warning(daily, monthly) {
            tracing::warn!("marketplace budget reached 80%");
        }
        Some(())
    }
}
impl Meter {
    pub(super) fn open(policy: Policy, accounts: Accounts, vault: Arc<Vault>) -> Result<Self> {
        policy.validate()?;
        let ledger = Ledger::read(&vault)?;
        if ledger.near_capacity() {
            tracing::warn!(
                ledger_bytes = ledger.persisted_bytes,
                limit_bytes = MAX_RECORD,
                "billing ledger near capacity on startup"
            );
        }
        let publication = vault.publish(POLICY_SLOT, &serde_json::to_vec(&policy)?)?;
        Ok(Self {
            _publication: publication,
            policy,
            accounts,
            vault,
            ledger: Mutex::new(Some(ledger)),
        })
    }
    #[cfg(test)]
    fn usage(&self) -> Result<serde_json::Value> {
        self.usage_at(Utc::now().date_naive())
    }
    #[cfg(test)]
    fn usage_at(&self, now: NaiveDate) -> Result<serde_json::Value> {
        let guard = self.ledger.lock().ok().context("ledger unavailable")?;
        let ledger = guard.as_ref().context("ledger disabled")?;
        let result = ledger.report(now, &self.policy, Some(&self.policy));
        drop(guard);
        result
    }
}

pub(super) fn usage_at(
    vault: &Vault<()>,
    configured: &Policy,
    now: NaiveDate,
) -> Result<serde_json::Value> {
    let (ledger, policy) = vault.with_publication(POLICY_SLOT, || Ledger::read(vault))?;
    let active = policy
        .as_deref()
        .map(|bytes| serde_json::from_slice(bytes))
        .transpose()?;
    ledger.report(now, configured, active.as_ref())
}

impl Ledger {
    fn report(
        &self,
        now: NaiveDate,
        configured: &Policy,
        active: Option<&Policy>,
    ) -> Result<serde_json::Value> {
        let (daily, monthly) = self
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
        Ok(serde_json::json!({
            "date_utc": now,
            "daily": daily,
            "monthly": monthly,
            "ledger_bytes":self.persisted_bytes,
            "ledger_limit_bytes":MAX_RECORD,
            "ledger_at_least_80_percent":self.near_capacity(),
            "projected_month_kopecks": u64::try_from(projection)?,
            "active_policy": active.map(|p| serde_json::json!({
                "version": p.version,
                "max_daily_requests": p.max_daily_requests,
                "max_monthly_requests": p.max_monthly_requests,
                "max_daily_kopecks": p.max_daily_kopecks,
                "max_monthly_kopecks": p.max_monthly_kopecks,
            })),
            "policy_matches_profile": active.map(|p| p == configured),
            "at_least_80_percent": active.map(|p| p.warning(daily, monthly)),
            "reservations": self.entries,
        }))
    }
}
impl Admission for Meter {
    fn storage_available(&self) -> bool {
        // The atomic rename may publish a different size during the stat.
        // Compare lengths only for a stable snapshot. Never hold the ledger
        // lock across filesystem access or wait on an in-progress fsync.
        let expected = || {
            self.ledger
                .try_lock()
                .ok()?
                .as_ref()
                .map(|ledger| ledger.persisted_bytes)
        };
        let before = expected();
        self.vault
            .record_size(SLOT)
            .is_ok_and(|bytes| before.is_none_or(|size| bytes == size) || expected() != before)
    }

    fn is_available(&self) -> bool {
        // A reservation in progress is not a storage failure. Never block the
        // async probe on synchronous encryption or fsync.
        match self.ledger.try_lock() {
            Ok(ledger) => ledger.is_some(),
            Err(std::sync::TryLockError::WouldBlock) => true,
            Err(std::sync::TryLockError::Poisoned(_)) => false,
        }
    }

    fn prepare(
        self: Arc<Self>,
        market: &'static str,
        account: Box<str>,
        endpoint: &'static str,
    ) -> Option<Reservation> {
        // Keep the original day and immutable tariff even if the veto arrives
        // after midnight. Only this receipt can reverse this one reservation.
        let date = Utc::now().date_naive();
        self.reserve_at(date, market, &account, endpoint)?;
        Some(Reservation::reversible(move || {
            self.retract(date, market, &account, endpoint)
        }))
    }

    fn admit(&self, market: &str, account: &str, endpoint: &str) -> bool {
        self.reserve_at(Utc::now().date_naive(), market, account, endpoint)
            .is_some()
    }
}

#[cfg(test)]
mod tests;
