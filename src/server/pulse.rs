//! Read an exact morning per account. Never substitute the latest publication.
use std::cmp::Reverse;

use super::{
    AccountScope, DateTime, JsonSchema, NaiveDate, OzonMcp, ReportingMarketplace,
    ReportingReadError, RequestIdentity, Serialize, Utc,
};
use crate::reporting::{
    BUSINESS_TIMEZONE, ReportKey, ReportKind, business_date,
    mcp_read::{DataState, KpiValues, ManagerAction, MorningSnapshot, ReportingSource},
    report_cutoff,
};

#[derive(Serialize, JsonSchema)]
pub(super) struct MorningPulse {
    timezone: &'static str,
    yesterday: String,
    previous_day: String,
    accounts: Vec<AccountPulse>,
    actions: Vec<RankedAction>,
}

#[derive(Serialize, JsonSchema)]
struct AccountPulse {
    account_id: String,
    marketplace: ReportingMarketplace,
    yesterday: Day,
    previous_day: Day,
    delta: Option<Delta>,
}

#[derive(Serialize, JsonSchema)]
struct Day {
    cutoff_at: String,
    state: DataState,
    incomplete_sources: Vec<ReportingSource>,
    recommendations_allowed: bool,
    kpis: Option<KpiValues>,
    /// Published daily facts lack a matched cost basis and a reconciled profit ledger.
    net_profit_minor: Option<i64>,
}

#[derive(Serialize, JsonSchema)]
struct Delta {
    ordered_units: Option<i64>,
    operational_gmv_minor: Option<i64>,
    ad_spend_minor: Option<i64>,
    returned_units: Option<i64>,
    drr_bps: Option<i64>,
}

fn difference(now: u64, previous: u64) -> Option<i64> {
    i64::try_from(i128::from(now) - i128::from(previous)).ok()
}

#[cfg(test)]
#[path = "tests/pulse_projection.rs"]
mod tests;

impl Delta {
    fn between(current: &Day, previous: &Day) -> Option<Self> {
        let a = current.kpis.as_ref()?;
        let b = previous.kpis.as_ref()?;
        Some(Self {
            ordered_units: difference(a.ordered_units, b.ordered_units),
            operational_gmv_minor: difference(a.operational_gmv_minor, b.operational_gmv_minor),
            ad_spend_minor: difference(a.ad_spend_minor, b.ad_spend_minor),
            returned_units: a
                .returned_units
                .zip(b.returned_units)
                .and_then(|(a, b)| difference(a, b)),
            drr_bps: a.drr_bps.zip(b.drr_bps).and_then(|(a, b)| difference(a, b)),
        })
    }
}

#[derive(Serialize, JsonSchema)]
struct RankedAction {
    account_id: String,
    marketplace: ReportingMarketplace,
    #[serde(flatten)]
    action: ManagerAction,
}

fn rank(actions: &mut Vec<RankedAction>) {
    actions.sort_by_key(|row| {
        let a = &row.action;
        (
            Reverse(a.severity),
            Reverse(a.impact_minor),
            row.account_id.clone(),
            a.sku.parse::<u64>().unwrap_or(u64::MAX),
            a.kind,
        )
    });
    actions.truncate(5);
}

fn project_day(
    scope: &AccountScope,
    cutoff: DateTime<Utc>,
    snapshot: Option<MorningSnapshot>,
    actions: Option<&mut Vec<RankedAction>>,
) -> Result<Day, ReportingReadError> {
    let mut day = Day {
        cutoff_at: cutoff.to_rfc3339(),
        state: DataState::Unavailable,
        incomplete_sources: vec![],
        recommendations_allowed: false,
        kpis: None,
        net_profit_minor: None,
    };
    let Some(snapshot) = snapshot else {
        return Ok(day);
    };
    let meta = snapshot.completeness;
    if meta.account_id != scope.account_id() || meta.marketplace != scope.marketplace().into() {
        return Err(ReportingReadError::InvalidPublishedData);
    }
    if meta
        .cutoff_at
        .as_deref()
        .and_then(|s| s.parse::<DateTime<Utc>>().ok())
        != Some(cutoff)
    {
        return Ok(day);
    }
    day.state = meta.state;
    day.incomplete_sources = meta
        .sources
        .iter()
        .filter(|s| {
            !s.available
                || s.quality != Some(crate::reporting::mcp_read::DataQuality::Complete)
                || s.pagination_complete != Some(true)
        })
        .map(|s| s.source)
        .collect();
    if day.state == DataState::Complete && day.incomplete_sources.is_empty() {
        day.kpis = snapshot.kpis;
        day.recommendations_allowed = meta.recommendations_allowed && day.kpis.is_some();
        if day.recommendations_allowed
            && let Some(output) = actions
        {
            output.extend(snapshot.actions.into_iter().map(|action| RankedAction {
                account_id: meta.account_id.clone(),
                marketplace: scope.marketplace(),
                action,
            }));
        }
    }
    Ok(day)
}

impl OzonMcp {
    async fn pulse_day(
        &self,
        account: &AccountScope,
        day: NaiveDate,
        now: DateTime<Utc>,
        actions: Option<&mut Vec<RankedAction>>,
    ) -> Result<Day, ReportingReadError> {
        let cutoff = report_cutoff(&ReportKey {
            local_date: day.succ_opt().ok_or(ReportingReadError::InvalidRequest)?,
            kind: ReportKind::Morning,
            recipient_id: account.account_id().to_owned(),
            report_version: 1,
        })
        .map_err(|_| ReportingReadError::InvalidRequest)?;
        let snapshot = if cutoff <= now {
            Some(
                self.reporting_reader
                    .morning_snapshot(account, day, actions.is_some())
                    .await?,
            )
        } else {
            None
        };
        project_day(account, cutoff, snapshot, actions)
    }

    pub(super) async fn morning_pulse_at(
        &self,
        identity: &RequestIdentity,
        now: DateTime<Utc>,
    ) -> Result<MorningPulse, String> {
        let registry = self.access_registry(identity)?;
        let actor = self.request_actor(identity, &registry)?;
        Self::authorize_reporting_details_for_role(actor.role)?;
        if !self.reporting_reader.is_enabled() {
            return Err(Self::reporting_error(ReportingReadError::Disabled));
        }
        let invalid = || Self::reporting_error(ReportingReadError::InvalidRequest);
        let yesterday = business_date(now).pred_opt().ok_or_else(invalid)?;
        let previous = yesterday.pred_opt().ok_or_else(invalid)?;
        let mut accounts = vec![];
        let mut actions = vec![];
        for account in registry
            .accounts
            .iter()
            .filter(|a| actor.can_access_account(a))
        {
            let scope = Self::reporting_scope(account)?;
            let current = self
                .pulse_day(&scope, yesterday, now, Some(&mut actions))
                .await
                .map_err(Self::reporting_error)?;
            let prior = self
                .pulse_day(&scope, previous, now, None)
                .await
                .map_err(Self::reporting_error)?;
            accounts.push(AccountPulse {
                account_id: account.id.clone(),
                marketplace: scope.marketplace(),
                delta: Delta::between(&current, &prior),
                yesterday: current,
                previous_day: prior,
            });
        }
        rank(&mut actions);
        Ok(MorningPulse {
            timezone: BUSINESS_TIMEZONE,
            yesterday: yesterday.to_string(),
            previous_day: previous.to_string(),
            accounts,
            actions,
        })
    }
}
