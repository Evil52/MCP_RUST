//! Durable, conservative reservations. A failed request can still be billable.
use super::vault::{MAX_RECORD, SlotSpec, Vault};
use anyhow::{Context as _, Result, ensure};
use chrono::{Datelike as _, NaiveDate, Utc};
use mcp_transport::meter::{Admission, Reservation};
use serde::{Deserialize, Serialize};
use std::{
    collections::{BTreeMap, BTreeSet, HashMap, hash_map::RandomState},
    hash::{BuildHasher as _, Hash as _, Hasher as _},
    path::PathBuf,
    sync::{Arc, Mutex},
};
use zeroize::Zeroizing;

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
enum IndexSlot {
    One(usize),
    Many(Vec<usize>),
}

/// O(1) lookup index over `Ledger::entries` without duplicating bucket strings.
#[derive(Default)]
struct BucketIndex {
    hasher: RandomState,
    by_hash: HashMap<u64, IndexSlot>,
}

impl BucketIndex {
    fn hash_key(&self, day: NaiveDate, account: &str, route: &str, version: &str) -> u64 {
        let mut state = self.hasher.build_hasher();
        day.hash(&mut state);
        account.hash(&mut state);
        0_u8.hash(&mut state);
        route.hash(&mut state);
        0_u8.hash(&mut state);
        version.hash(&mut state);
        state.finish()
    }

    fn clear_and_rebuild(&mut self, entries: &[Bucket]) {
        self.by_hash.clear();
        self.by_hash.reserve(entries.len());
        for (idx, row) in entries.iter().enumerate() {
            self.insert(row.day, &row.account, &row.route, &row.version, idx);
        }
    }

    fn insert(&mut self, day: NaiveDate, account: &str, route: &str, version: &str, idx: usize) {
        let hash = self.hash_key(day, account, route, version);
        if let Some(slot) = self.by_hash.get_mut(&hash) {
            match slot {
                IndexSlot::One(existing) => {
                    let first = *existing;
                    *slot = IndexSlot::Many(vec![first, idx]);
                }
                IndexSlot::Many(list) => list.push(idx),
            }
        } else {
            self.by_hash.insert(hash, IndexSlot::One(idx));
        }
    }

    fn remove_tail(&mut self, row: &Bucket, idx: usize) {
        let hash = self.hash_key(row.day, &row.account, &row.route, &row.version);
        let remove_key = match self.by_hash.get_mut(&hash) {
            Some(IndexSlot::One(existing)) if *existing == idx => true,
            Some(IndexSlot::Many(list)) => {
                if let Some(pos) = list.iter().position(|&item| item == idx) {
                    list.swap_remove(pos);
                }
                list.is_empty()
            }
            _ => false,
        };
        if remove_key {
            self.by_hash.remove(&hash);
        }
    }

    fn find(
        &self,
        entries: &[Bucket],
        day: NaiveDate,
        account: &str,
        route: &str,
        version: &str,
    ) -> Option<usize> {
        let hash = self.hash_key(day, account, route, version);
        let matches = |&idx: &usize| {
            entries.get(idx).is_some_and(|row| {
                row.day == day
                    && row.account == account
                    && row.route == route
                    && row.version == version
            })
        };
        match self.by_hash.get(&hash)? {
            IndexSlot::One(idx) => matches(idx).then_some(*idx),
            IndexSlot::Many(list) => list.iter().copied().find(matches),
        }
    }
}

#[derive(Deserialize, Serialize, Default)]
#[serde(deny_unknown_fields)]
struct Ledger {
    entries: Vec<Bucket>,
    /// Size of the last successful plaintext snapshot, excluding AEAD overhead.
    #[serde(skip)]
    persisted_bytes: usize,
    #[serde(skip)]
    index: BucketIndex,
    #[serde(skip)]
    max_day: Option<NaiveDate>,
    #[serde(skip)]
    totals_cache: Option<(NaiveDate, Totals, Totals)>,
    #[serde(skip)]
    last_pruned_month: Option<(i32, u32)>,
    /// Number of leading historical entries cached as UTF-8 JSON in `stable_prefix`.
    #[serde(skip)]
    stable_count: usize,
    #[serde(skip)]
    stable_prefix: Vec<u8>,
    /// Reusable serialization + in-place AEAD buffer, wiped when `Meter` drops.
    #[serde(skip)]
    scratch: Zeroizing<Vec<u8>>,
}
impl Ledger {
    fn read<Lease>(vault: &Vault<Lease>) -> Result<Self> {
        let data = vault
            .load_bytes(SLOT)?
            .context("missing ledger; provision a new tenant with init")?;
        let mut ledger: Self = serde_json::from_slice(&data)?;
        ledger.persisted_bytes = data.len();
        ledger.rebuild_metadata();
        Ok(ledger)
    }

    fn rebuild_metadata(&mut self) {
        self.index.clear_and_rebuild(&self.entries);
        self.max_day = self.entries.iter().map(|row| row.day).max();
        self.totals_cache = None;
        self.invalidate_prefix();
    }

    fn invalidate_prefix(&mut self) {
        self.stable_count = 0;
        self.stable_prefix.clear();
    }

    const fn near_capacity(&self) -> bool {
        self.persisted_bytes >= (MAX_RECORD * 4).div_ceil(5)
    }

    fn serialize_into_scratch(&mut self) -> Result<usize> {
        if self.stable_prefix.is_empty() {
            let active_day = self.max_day;
            let stable = active_day.map_or(0, |day| {
                self.entries.iter().take_while(|row| row.day < day).count()
            });
            self.stable_prefix
                .reserve(self.persisted_bytes.min(MAX_RECORD).saturating_add(16));
            self.stable_prefix.extend_from_slice(b"{\"entries\":[");
            for (idx, row) in self.entries[..stable].iter().enumerate() {
                if idx > 0 {
                    self.stable_prefix.push(b',');
                }
                serde_json::to_writer(&mut self.stable_prefix, row)?;
            }
            self.stable_count = stable;
        }
        self.scratch.clear();
        let target_cap = self.persisted_bytes.saturating_add(512).saturating_add(16);
        if self.scratch.capacity() < target_cap {
            self.scratch.reserve(target_cap);
        }
        self.scratch.extend_from_slice(&self.stable_prefix);
        for (offset, row) in self.entries[self.stable_count..].iter().enumerate() {
            if self.stable_count > 0 || offset > 0 {
                self.scratch.push(b',');
            }
            serde_json::to_writer(&mut *self.scratch, row)?;
        }
        self.scratch.extend_from_slice(b"]}");
        Ok(self.scratch.len())
    }

    fn persist_with_slot(&mut self, vault: &Vault, slot: &SlotSpec) -> Result<()> {
        // Only initialization may create the first snapshot. Never silently
        // replace a missing or truncated ledger from stale in-memory state.
        ensure!(
            Vault::record_size_spec(slot)? == self.persisted_bytes,
            "billing snapshot size changed"
        );
        let plaintext_len = self.serialize_into_scratch()?;
        vault.put_spec_in_place(slot, &mut self.scratch)?;
        self.persisted_bytes = plaintext_len;
        Ok(())
    }

    fn retract_with_delta(
        &mut self,
        date: NaiveDate,
        account: &str,
        route: &str,
        version: &str,
        delta: Totals,
    ) -> Option<()> {
        let index = self
            .index
            .find(&self.entries, date, account, route, version)?;
        let previous = self.entries[index].total;
        let remaining = Totals {
            requests: previous.requests.checked_sub(delta.requests)?,
            units: previous.units.checked_sub(delta.units)?,
            kopecks: previous.kopecks.checked_sub(delta.kopecks)?,
        };
        if index < self.stable_count {
            self.invalidate_prefix();
        }
        if remaining.requests == 0 {
            if remaining.units != 0 || remaining.kopecks != 0 {
                return None;
            }
            let removed_day = self.entries[index].day;
            if index + 1 == self.entries.len() {
                if let Some(removed) = self.entries.pop() {
                    self.index.remove_tail(&removed, index);
                }
            } else {
                self.entries.remove(index);
                self.index.clear_and_rebuild(&self.entries);
                self.invalidate_prefix();
            }
            if self.max_day == Some(removed_day) {
                self.max_day = self.entries.iter().map(|row| row.day).max();
            }
        } else {
            self.entries[index].total = remaining;
        }
        if let Some((cached_date, daily, monthly)) = &mut self.totals_cache {
            if *cached_date == date {
                daily.requests = daily.requests.saturating_sub(delta.requests);
                daily.units = daily.units.saturating_sub(delta.units);
                daily.kopecks = daily.kopecks.saturating_sub(delta.kopecks);
                monthly.requests = monthly.requests.saturating_sub(delta.requests);
                monthly.units = monthly.units.saturating_sub(delta.units);
                monthly.kopecks = monthly.kopecks.saturating_sub(delta.kopecks);
            } else if cached_date.year() == date.year() && cached_date.month() == date.month() {
                monthly.requests = monthly.requests.saturating_sub(delta.requests);
                monthly.units = monthly.units.saturating_sub(delta.units);
                monthly.kopecks = monthly.kopecks.saturating_sub(delta.kopecks);
            }
        }
        Some(())
    }

    fn totals_cached(&mut self, date: NaiveDate) -> Option<(Totals, Totals)> {
        if self.max_day.is_some_and(|max| max > date) {
            return None;
        }
        if let Some((cached_date, daily, monthly)) = self.totals_cache
            && cached_date == date
        {
            return Some((daily, monthly));
        }
        let (daily, monthly) = self.totals(date)?;
        self.totals_cache = Some((date, daily, monthly));
        Some((daily, monthly))
    }

    fn totals(&self, date: NaiveDate) -> Option<(Totals, Totals)> {
        if self.max_day.is_some_and(|max| max > date) {
            return None;
        }
        if let Some((cached_date, daily, monthly)) = self.totals_cache
            && cached_date == date
        {
            return Some((daily, monthly));
        }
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

struct RouteRate {
    route: Box<str>,
    delta: Totals,
}

pub(super) struct Meter {
    // Drop the publication before the writer lease can pass to a new owner.
    _publication: std::fs::File,
    policy: Policy,
    /// Pre-split permitted `(market -> endpoint -> (route, delta))` lookup.
    route_charges: HashMap<&'static str, HashMap<Box<str>, RouteRate>>,
    accounts: Accounts,
    vault: Arc<Vault>,
    ledger_slot: SlotSpec,
    disabled_path: PathBuf,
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
        let Some(rate) = self.route_charges.get(market).and_then(|m| m.get(endpoint)) else {
            return false;
        };
        let Ok(mut guard) = self.ledger.lock() else {
            return false;
        };
        let Some(ledger) = guard.as_mut() else {
            return false;
        };
        if ledger
            .retract_with_delta(date, account, &rate.route, &self.policy.version, rate.delta)
            .is_none()
            || ledger
                .persist_with_slot(&self.vault, &self.ledger_slot)
                .is_err()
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
        let rate = self.route_charges.get(market)?.get(endpoint)?;
        let delta = rate.delta;
        let mut guard = self.ledger.lock().ok()?;
        if !super::running(&self.disabled_path) {
            return None;
        }
        let ledger = guard.as_mut()?;
        let (mut daily, mut monthly) = ledger.totals_cached(date)?;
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
        let current_month = (date.year(), date.month());
        if ledger.last_pruned_month != Some(current_month) {
            let month = date.with_day(1)?;
            let oldest = month.checked_sub_months(chrono::Months::new(1))?;
            let before = ledger.entries.len();
            ledger.entries.retain(|row| row.day >= oldest);
            if ledger.entries.len() != before {
                ledger.rebuild_metadata();
            }
            ledger.last_pruned_month = Some(current_month);
        }
        if let Some(index) = ledger.index.find(
            &ledger.entries,
            date,
            account,
            &rate.route,
            &self.policy.version,
        ) {
            ledger.entries[index].total.add(delta)?;
            if index < ledger.stable_count {
                ledger.invalidate_prefix();
            }
        } else {
            if ledger.max_day.is_some_and(|max| date > max) {
                // Day advanced: promote previous active-day entries into the stable prefix on next persist.
                ledger.invalidate_prefix();
            }
            let new_index = ledger.entries.len();
            ledger.entries.push(Bucket {
                day: date,
                account: account.to_owned(),
                route: rate.route.as_ref().to_owned(),
                version: self.policy.version.clone(),
                total: delta,
            });
            ledger
                .index
                .insert(date, account, &rate.route, &self.policy.version, new_index);
        }
        ledger.max_day = Some(ledger.max_day.map_or(date, |max| max.max(date)));
        ledger.totals_cache = Some((date, daily, monthly));
        let was_near_capacity = ledger.near_capacity();
        if ledger
            .persist_with_slot(&self.vault, &self.ledger_slot)
            .is_err()
        {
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
        let mut route_charges: HashMap<&'static str, HashMap<Box<str>, RouteRate>> = HashMap::new();
        for key in policy.rates.keys() {
            if let Some(delta) = policy.charge(key)
                && let Some((market, endpoint)) = key.split_once(':')
            {
                let market: &'static str = match market {
                    "ozon" => "ozon",
                    "performance" => "performance",
                    "wb" => "wb",
                    _ => continue,
                };
                route_charges.entry(market).or_default().insert(
                    endpoint.into(),
                    RouteRate {
                        route: key.as_str().into(),
                        delta,
                    },
                );
            }
        }
        let ledger_slot = vault.slot_spec(SLOT);
        let disabled_path = vault.dir().join("DISABLED");
        Ok(Self {
            _publication: publication,
            policy,
            route_charges,
            accounts,
            vault,
            ledger_slot,
            disabled_path,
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
        Vault::record_size_spec(&self.ledger_slot)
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
