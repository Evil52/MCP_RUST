mod explicit_decisions;
use explicit_decisions::{
    explicit_bid_cap_repair_decision, explicit_exposure_increase_decision,
    explicit_quota_override_decision, explicit_resume_after_daily_cap_decision,
};
mod dispatch;
mod feedback;
use feedback::{autonomous_exposure_pacing_decision, traffic_frontier_pacing_decision};
mod state;
mod write;
use state::{
    PendingAction, PendingActionKind, bid_change_is_visible, load_execution_state,
    pending_from_decision, reconcile_pending, save_execution_state, sha256_domain,
    validate_private_directory, verify_pending_permit,
};
use write::{PostgresWriteResult, classify_postgres_write};

use std::{
    fs::File,
    io::Write,
    path::{Path, PathBuf},
    time::Duration,
};

use anyhow::{Context, Result, ensure};
use chrono::{DateTime, Duration as ChronoDuration, NaiveDate, Utc};
use serde::{Deserialize, Serialize};
use sha2::Sha256;

use crate::{
    config::{Marketplace, RegistrySource},
    control::policy::WbBidPlacement,
};

use super::{
    automation::{
        WbAutomationAction, WbAutomationBidChange, WbAutomationDecision,
        wb_automation_business_date,
    },
    automation_observer::{
        WbAutomationObserver, WbAutomationSnapshot, WbAutomationStateView,
        persist_wb_automation_snapshot,
    },
    automation_postgres::{
        WbAutomationActionReservation, WbAutomationCampaignLease, WbAutomationDurableAction,
        WbAutomationDurableActionKind, WbAutomationDurableActionStatus,
        WbAutomationLegacyStateSeed, WbAutomationPostgresStore,
    },
    config::{read_control_token, validate_wb_writer_token},
    private_file::try_acquire_private_lease,
    wb::{WbBidWriteClient, WbGuardedWriteError, WbPreparedBidChange},
};

const STATE_SCHEMA_VERSION: u32 = 1;
const MAX_STATE_BYTES: u64 = 256 * 1024;
const READBACK_GRACE: ChronoDuration = ChronoDuration::minutes(5);
const EXECUTION_LEASE_FILE: &str = ".execution-state.lease";

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum WbAutomationExecutionOutcome {
    Observed,
    ReservationCancelled,
    WriteSentReconciliationRequired,
    AwaitingReadback,
    Reconciled,
    IncidentLocked,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct WbAutomationExecutionReceipt {
    pub observed_at: DateTime<Utc>,
    pub decision: WbAutomationDecision,
    pub outcome: WbAutomationExecutionOutcome,
    pub snapshot_path: PathBuf,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct WbAutomationPostgresExecutionReceipt {
    pub observed_at: DateTime<Utc>,
    pub decision: WbAutomationDecision,
    pub outcome: WbAutomationExecutionOutcome,
    pub cycle_id: String,
    pub cycle_inserted: bool,
    pub legacy_imported: bool,
    pub state_revision: u64,
}

pub struct WbAutomationExecutor {
    observer: WbAutomationObserver,
    writer: WbBidWriteClient,
    state_directory: PathBuf,
}

impl std::fmt::Debug for WbAutomationExecutor {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("WbAutomationExecutor")
            .field("observer", &self.observer)
            .field("writer", &self.writer)
            .field("state_directory", &self.state_directory)
            .finish()
    }
}

impl WbAutomationExecutor {
    #[allow(clippy::too_many_arguments)]
    pub fn from_files(
        policy_path: &Path,
        registry_path: &Path,
        reader_token_path: &Path,
        writer_token_path: &Path,
        state_directory: &Path,
        allow_broad_reader: bool,
        timeout: Duration,
        reader_proxy_url: Option<&str>,
        writer_proxy_url: &str,
    ) -> Result<Self> {
        ensure!(
            !timeout.is_zero() && timeout <= Duration::from_secs(30),
            "WB automation executor timeout должен быть от 1 до 30 секунд"
        );
        validate_private_directory(state_directory)?;
        let observer = WbAutomationObserver::from_files(
            policy_path,
            registry_path,
            reader_token_path,
            allow_broad_reader,
            timeout,
            reader_proxy_url,
        )?;
        let registry = RegistrySource::new(registry_path)
            .context("WB automation executor registry path неверен")?
            .load()
            .context("WB automation executor registry недоступен")?;
        let account = registry
            .accounts
            .iter()
            .find(|account| account.id == observer.policy().account_id)
            .context("WB automation executor account отсутствует")?;
        ensure!(
            account.marketplace == Marketplace::Wildberries,
            "WB automation executor account должен быть Wildberries"
        );
        let seller_sid = account
            .wildberries
            .as_ref()
            .and_then(|binding| binding.seller_sid.as_deref())
            .context("WB automation executor требует reviewed seller_sid")?;
        let writer_token = read_control_token(writer_token_path, "WB_AUTOMATION_WRITE_TOKEN_FILE")?;
        validate_wb_writer_token(&writer_token, seller_sid)?;
        let writer = WbBidWriteClient::new(timeout, &writer_token, writer_proxy_url)?
            .with_authorization_window(
                observer.policy().authorized_at,
                observer.policy().authorization_expires_at,
            );
        Ok(Self {
            observer,
            writer,
            state_directory: state_directory.to_owned(),
        })
    }

    pub async fn run_once(
        &self,
        observed_at: DateTime<Utc>,
    ) -> Result<WbAutomationExecutionReceipt> {
        // Held for the whole cycle: two runs reading the same pending-free
        // state could otherwise both reserve and send a write.
        let _lease = try_acquire_private_lease(
            &self.state_directory,
            EXECUTION_LEASE_FILE,
            "WB automation execution state",
        )?
        .context("WB automation execution state уже обслуживает другой процесс")?;
        let business_date = wb_automation_business_date(observed_at);
        let mut state = load_execution_state(
            &self.state_directory,
            self.observer.policy_sha256(),
            self.observer.policy().account_id.as_str(),
            self.observer.policy().campaign_id,
            business_date,
            !self.observer.policy().write_enabled,
        )?;
        if state.business_date != business_date {
            state.business_date = business_date;
            state.actions_today = 0;
        }
        let state_view = WbAutomationStateView {
            paused_by_automation: state
                .paused_for_daily_cap_on
                .is_some_and(|paused_on| paused_on < business_date),
            actions_today: state.actions_today,
            last_action_at: state.last_action_at,
        };
        let snapshot = self.observer.observe(observed_at, state_view).await?;
        let snapshot_path = persist_wb_automation_snapshot(&self.state_directory, &snapshot)?;
        let decision = snapshot.decision.clone();

        if state.incident_class.is_some() {
            save_execution_state(&self.state_directory, &state)?;
            return Ok(receipt(
                snapshot_path,
                decision,
                WbAutomationExecutionOutcome::IncidentLocked,
            ));
        }
        if let Some(pending) = state.pending.clone() {
            let outcome = reconcile_pending(&snapshot.observation, &mut state, &pending);
            save_execution_state(&self.state_directory, &state)?;
            return Ok(receipt(snapshot_path, decision, outcome));
        }
        // `daily_pause_threshold_minor` is validated to sit at or below
        // `daily_spend_cap_minor`, so an unpaused run that has already reached
        // the cap means the soft pause did not hold: it was never sent, WB did
        // not apply it, or spend outran the observe-write-reconcile cycle
        // (WB statistics arrive in batches and can cross both limits at once).
        // A still-active campaign keeps spending until someone stops it, so a
        // protective pause decided by this cycle is sent first through the
        // ordinary pending and read-back path. Every other breach, including
        // the next cycle that observes the paused campaign still above the cap,
        // stops automating and leaves the campaign for an operator.
        if daily_cap_breach_requires_lock(
            self.observer.policy(),
            &snapshot.observation,
            &decision,
            true,
        ) {
            state.incident_class = Some("daily_spend_cap_breached".to_owned());
            save_execution_state(&self.state_directory, &state)?;
            return Ok(receipt(
                snapshot_path,
                decision,
                WbAutomationExecutionOutcome::IncidentLocked,
            ));
        }

        let Some(pending) = pending_from_decision(
            &decision.action,
            &snapshot.observation,
            self.observer.policy().min_bid_kopecks,
            observed_at,
        ) else {
            save_execution_state(&self.state_directory, &state)?;
            return Ok(receipt(
                snapshot_path,
                decision,
                WbAutomationExecutionOutcome::Observed,
            ));
        };
        state.actions_today = state
            .actions_today
            .checked_add(1)
            .context("WB automation action counter overflow")?;
        state.last_action_at = Some(observed_at);
        state.pending = Some(pending.clone());
        save_execution_state(&self.state_directory, &state)?;
        if self.send_pending(&pending).await? == PostgresWriteResult::NotSent {
            state.pending = None;
            save_execution_state(&self.state_directory, &state)?;
            return Ok(receipt(
                snapshot_path,
                decision,
                WbAutomationExecutionOutcome::ReservationCancelled,
            ));
        }
        Ok(receipt(
            snapshot_path,
            decision,
            WbAutomationExecutionOutcome::WriteSentReconciliationRequired,
        ))
    }

    #[must_use]
    pub const fn policy(&self) -> &super::automation::WbAutomationPolicy {
        self.observer.policy()
    }

    #[must_use]
    pub fn policy_sha256(&self) -> &str {
        self.observer.policy_sha256()
    }

    /// Executes one write-capable cycle using PostgreSQL as the only mutable
    /// source of truth. `None` means the campaign advisory lock is owned by a
    /// different runtime or operator and no observation or write was attempted.
    pub async fn run_once_postgres(
        &self,
        store: &WbAutomationPostgresStore,
        legacy: &WbAutomationLegacyStateSeed,
        observed_at: DateTime<Utc>,
    ) -> Result<Option<WbAutomationPostgresExecutionReceipt>> {
        self.run_once_postgres_with_intent(
            store,
            legacy,
            observed_at,
            PostgresExecutionIntent::Automatic,
            None,
        )
        .await
    }

    /// Executes exactly one explicitly requested low-exposure increase through
    /// the same durable reservation, final permit and read-back protocol as an
    /// automatic action. It does not make aggregate campaign metrics look like
    /// per-SKU attribution and therefore cannot weaken later scheduled cycles.
    pub async fn run_explicit_exposure_increase_once_postgres(
        &self,
        store: &WbAutomationPostgresStore,
        legacy: &WbAutomationLegacyStateSeed,
        observed_at: DateTime<Utc>,
        target_impressions: u64,
    ) -> Result<Option<WbAutomationPostgresExecutionReceipt>> {
        self.run_once_postgres_with_intent(
            store,
            legacy,
            observed_at,
            PostgresExecutionIntent::ExplicitExposureTarget(target_impressions),
            None,
        )
        .await
    }

    /// Executes at most one explicitly authorized action after the reviewed
    /// daily quota has already been exhausted. The counter is incremented,
    /// never reset, and the authorization reference is consumed by the
    /// PostgreSQL audit transaction so it cannot authorize a second action.
    pub async fn run_explicit_quota_override_once_postgres(
        &self,
        store: &WbAutomationPostgresStore,
        legacy: &WbAutomationLegacyStateSeed,
        observed_at: DateTime<Utc>,
        authorization_reference: &str,
    ) -> Result<Option<WbAutomationPostgresExecutionReceipt>> {
        self.run_once_postgres_with_intent(
            store,
            legacy,
            observed_at,
            PostgresExecutionIntent::ExplicitQuotaOverride,
            Some(authorization_reference),
        )
        .await
    }

    /// Executes one explicitly authorized resume after a protective daily-cap
    /// pause. The action uses the same durable reservation, one-shot write and
    /// read-back reconciliation protocol as every other PostgreSQL-backed
    /// mutation; scheduled cycles still never resume a campaign automatically.
    pub async fn run_explicit_resume_after_daily_cap_once_postgres(
        &self,
        store: &WbAutomationPostgresStore,
        legacy: &WbAutomationLegacyStateSeed,
        observed_at: DateTime<Utc>,
    ) -> Result<Option<WbAutomationPostgresExecutionReceipt>> {
        self.run_once_postgres_with_intent(
            store,
            legacy,
            observed_at,
            PostgresExecutionIntent::ExplicitResumeAfterDailyCap,
            None,
        )
        .await
    }

    /// Lowers one externally drifted search bid to the authorized maximum.
    /// This maintenance action may run during cooldown or a protective pause,
    /// but never raises bids, resumes delivery, clears incidents or bypasses
    /// the durable quota, reservation, final permit and readback protocol.
    pub async fn run_explicit_bid_cap_repair_once_postgres(
        &self,
        store: &WbAutomationPostgresStore,
        legacy: &WbAutomationLegacyStateSeed,
        observed_at: DateTime<Utc>,
    ) -> Result<Option<WbAutomationPostgresExecutionReceipt>> {
        self.run_once_postgres_with_intent(
            store,
            legacy,
            observed_at,
            PostgresExecutionIntent::ExplicitBidCapRepair,
            None,
        )
        .await
    }

    async fn run_once_postgres_with_intent(
        &self,
        store: &WbAutomationPostgresStore,
        legacy: &WbAutomationLegacyStateSeed,
        observed_at: DateTime<Utc>,
        intent: PostgresExecutionIntent,
        quota_override_authorization: Option<&str>,
    ) -> Result<Option<WbAutomationPostgresExecutionReceipt>> {
        let policy = self.observer.policy();
        ensure!(
            policy.write_enabled,
            "PostgreSQL executor refuses a shadow-only policy"
        );
        let Some(mut lease) = store
            .try_acquire_campaign(&policy.account_id, policy.campaign_id)
            .await?
        else {
            return Ok(None);
        };
        let existing = lease.load_state().await?;
        let legacy_imported = if let Some(existing) = existing.as_ref() {
            ensure!(
                existing.policy_digest == self.observer.policy_sha256()
                    && existing.imported_legacy_digest.as_deref()
                        == Some(legacy.legacy_digest.as_str()),
                "WB automation PostgreSQL state does not match policy or legacy seed"
            );
            false
        } else {
            lease.initialize_from_legacy(legacy).await?
        };
        let state = match existing {
            Some(state) => state,
            None => lease
                .load_state()
                .await?
                .context("WB automation PostgreSQL state is unavailable")?,
        };
        let business_date = wb_automation_business_date(observed_at);
        if !matches!(intent, PostgresExecutionIntent::Automatic) {
            ensure!(
                state.pending_idempotency_key.is_none() && state.incident_class.is_none(),
                "WB explicit action requires clean durable state"
            );
        }
        if matches!(intent, PostgresExecutionIntent::ExplicitResumeAfterDailyCap) {
            ensure!(
                state
                    .paused_for_daily_cap_on
                    .is_some_and(|paused_on| paused_on < business_date),
                "WB explicit resume requires a durable prior-day automation pause"
            );
        }
        let state_actions_today = if state.business_date == business_date {
            state.actions_today
        } else {
            0
        };
        let state_view = WbAutomationStateView {
            paused_by_automation: state
                .paused_for_daily_cap_on
                .is_some_and(|paused_on| paused_on < business_date),
            actions_today: state_actions_today,
            last_action_at: state.last_action_at,
        };
        let last_applied_snapshot = load_traffic_feedback_baseline(policy, &mut lease).await?;
        let mut snapshot = self.observer.observe(observed_at, state_view).await?;
        apply_postgres_execution_intent(
            policy,
            &mut snapshot,
            intent,
            last_applied_snapshot.as_ref(),
        )?;
        let snapshot_json = serde_json::to_string(&snapshot)?;
        let decision_json = serde_json::to_string(&snapshot.decision)?;
        let cycle_id = sha256_domain("wb-automation-cycle-v1", snapshot_json.as_bytes());
        let cycle_inserted = lease
            .persist_shadow_cycle(
                &cycle_id,
                self.observer.policy_sha256(),
                snapshot.observation.observed_at,
                business_date,
                state.revision,
                &snapshot_json,
                &decision_json,
            )
            .await?;
        let decision = snapshot.decision.clone();

        if let Some(idempotency_key) = state.pending_idempotency_key.as_deref() {
            let action = lease
                .load_pending_action(idempotency_key, state.revision)
                .await?;
            let (outcome, state_revision) = reconcile_postgres_pending(
                &snapshot.observation,
                &mut lease,
                &action,
                state.revision,
                &cycle_id,
            )
            .await?;
            lease.release().await?;
            return Ok(Some(postgres_receipt(
                decision,
                outcome,
                cycle_id,
                cycle_inserted,
                legacy_imported,
                state_revision,
            )));
        }
        if state.incident_class.is_some() {
            lease.release().await?;
            return Ok(Some(postgres_receipt(
                decision,
                WbAutomationExecutionOutcome::IncidentLocked,
                cycle_id,
                cycle_inserted,
                legacy_imported,
                state.revision,
            )));
        }
        // Same breach contract as the file-backed executor. The durable
        // reservation enforces the daily action quota for every action kind,
        // so a pause that could not be reserved falls back to the lock.
        if intent != PostgresExecutionIntent::ExplicitBidCapRepair
            && daily_cap_breach_requires_lock(
                policy,
                &snapshot.observation,
                &decision,
                state_actions_today < policy.max_actions_per_day,
            )
        {
            let transition = lease
                .mark_incident_without_action(
                    &cycle_id,
                    state.revision,
                    business_date,
                    "daily_spend_cap_breached",
                )
                .await?;
            lease.release().await?;
            return Ok(Some(postgres_receipt(
                decision,
                WbAutomationExecutionOutcome::IncidentLocked,
                cycle_id,
                cycle_inserted,
                legacy_imported,
                transition.state_revision,
            )));
        }

        let Some(pending) = pending_from_decision(
            &decision.action,
            &snapshot.observation,
            policy.min_bid_kopecks,
            observed_at,
        ) else {
            lease.release().await?;
            return Ok(Some(postgres_receipt(
                decision,
                WbAutomationExecutionOutcome::Observed,
                cycle_id,
                cycle_inserted,
                legacy_imported,
                state.revision,
            )));
        };
        let request_json = serde_json::to_string(&pending.kind)?;
        let request_digest = sha256_domain("wb-automation-request-v1", request_json.as_bytes());
        let idempotency_material = quota_override_authorization.map_or_else(
            || format!("{cycle_id}:{request_digest}"),
            |authorization| format!("{cycle_id}:{request_digest}:{authorization}"),
        );
        let idempotency_key =
            sha256_domain("wb-automation-action-v1", idempotency_material.as_bytes());
        let reservation = WbAutomationActionReservation {
            idempotency_key: idempotency_key.clone(),
            cycle_id: cycle_id.clone(),
            policy_digest: self.observer.policy_sha256().to_owned(),
            request_digest,
            action_kind: durable_action_kind(&pending.kind),
            request_json,
            business_date,
            expected_state_revision: state.revision,
            max_actions_per_day: policy.max_actions_per_day,
        };
        let reservation = if let Some(authorization) = quota_override_authorization {
            lease
                .reserve_explicit_quota_override_action(&reservation, authorization)
                .await?
        } else {
            lease.reserve_action(&reservation).await?
        };
        let write_result = self
            .send_pending_postgres(
                &pending,
                &mut lease,
                &idempotency_key,
                reservation.state_revision,
            )
            .await;
        let (outcome, state_revision) = match classify_postgres_write(&write_result)? {
            PostgresWriteResult::Sent => {
                lease
                    .mark_awaiting_readback(&idempotency_key, reservation.state_revision)
                    .await?;
                (
                    WbAutomationExecutionOutcome::WriteSentReconciliationRequired,
                    reservation.state_revision,
                )
            }
            PostgresWriteResult::NotSent => {
                let transition = lease
                    .cancel_not_sent(&idempotency_key, reservation.state_revision)
                    .await?;
                (
                    WbAutomationExecutionOutcome::ReservationCancelled,
                    transition.state_revision,
                )
            }
            PostgresWriteResult::Ambiguous => {
                let transition = lease
                    .mark_reconciliation_required(
                        &idempotency_key,
                        reservation.state_revision,
                        "write_result_ambiguous",
                    )
                    .await?;
                (
                    WbAutomationExecutionOutcome::WriteSentReconciliationRequired,
                    transition.state_revision,
                )
            }
        };
        lease.release().await?;
        Ok(Some(postgres_receipt(
            decision,
            outcome,
            cycle_id,
            cycle_inserted,
            legacy_imported,
            state_revision,
        )))
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum PostgresExecutionIntent {
    Automatic,
    ExplicitExposureTarget(u64),
    ExplicitQuotaOverride,
    ExplicitResumeAfterDailyCap,
    ExplicitBidCapRepair,
}

async fn load_traffic_feedback_baseline(
    policy: &super::automation::WbAutomationPolicy,
    lease: &mut WbAutomationCampaignLease<'_>,
) -> Result<Option<WbAutomationSnapshot>> {
    if !policy.autonomous_pacing.uses_traffic_frontier() {
        return Ok(None);
    }
    lease
        .load_last_applied_snapshot_json()
        .await?
        .map(|snapshot| {
            serde_json::from_str::<WbAutomationSnapshot>(&snapshot)
                .context("WB traffic-frontier feedback baseline is invalid")
        })
        .transpose()
}

fn apply_postgres_execution_intent(
    policy: &super::automation::WbAutomationPolicy,
    snapshot: &mut WbAutomationSnapshot,
    intent: PostgresExecutionIntent,
    last_applied_snapshot: Option<&WbAutomationSnapshot>,
) -> Result<()> {
    let replacement = match intent {
        PostgresExecutionIntent::ExplicitExposureTarget(target_impressions) => Some(
            explicit_exposure_increase_decision(policy, snapshot, target_impressions)?,
        ),
        PostgresExecutionIntent::ExplicitQuotaOverride => {
            explicit_quota_override_decision(policy, snapshot, last_applied_snapshot)?
        }
        PostgresExecutionIntent::ExplicitResumeAfterDailyCap => {
            Some(explicit_resume_after_daily_cap_decision(policy, snapshot)?)
        }
        PostgresExecutionIntent::ExplicitBidCapRepair => {
            Some(explicit_bid_cap_repair_decision(policy, snapshot)?)
        }
        PostgresExecutionIntent::Automatic if policy.autonomous_pacing.uses_traffic_frontier() => {
            traffic_frontier_pacing_decision(policy, snapshot, last_applied_snapshot)?
        }
        PostgresExecutionIntent::Automatic if policy.autonomous_pacing.is_enabled() => {
            autonomous_exposure_pacing_decision(policy, snapshot)?
        }
        PostgresExecutionIntent::Automatic => None,
    };
    if let Some(decision) = replacement {
        snapshot.decision = decision;
    }
    Ok(())
}

/// Decides whether observed spend at or above the daily ceiling must lock the
/// campaign without a write.
///
/// Below the ceiling nothing locks. At or above it, the only write still
/// allowed is the protective pause the decision already chose for an active
/// campaign, and only when the executor can actually reserve it.
const fn daily_cap_breach_requires_lock(
    policy: &super::automation::WbAutomationPolicy,
    observation: &super::automation::WbAutomationObservation,
    decision: &WbAutomationDecision,
    pause_can_be_reserved: bool,
) -> bool {
    observation.daily_spend_minor >= policy.daily_spend_cap_minor
        && !(pause_can_be_reserved
            && matches!(
                decision.action,
                WbAutomationAction::PauseCampaignForDailyCap
            ))
}

const fn receipt(
    snapshot_path: PathBuf,
    decision: WbAutomationDecision,
    outcome: WbAutomationExecutionOutcome,
) -> WbAutomationExecutionReceipt {
    WbAutomationExecutionReceipt {
        observed_at: decision.observed_at,
        decision,
        outcome,
        snapshot_path,
    }
}

const fn postgres_receipt(
    decision: WbAutomationDecision,
    outcome: WbAutomationExecutionOutcome,
    cycle_id: String,
    cycle_inserted: bool,
    legacy_imported: bool,
    state_revision: u64,
) -> WbAutomationPostgresExecutionReceipt {
    WbAutomationPostgresExecutionReceipt {
        observed_at: decision.observed_at,
        decision,
        outcome,
        cycle_id,
        cycle_inserted,
        legacy_imported,
        state_revision,
    }
}

async fn reconcile_postgres_pending(
    observation: &super::automation::WbAutomationObservation,
    lease: &mut WbAutomationCampaignLease<'_>,
    action: &WbAutomationDurableAction,
    state_revision: u64,
    readback_cycle_id: &str,
) -> Result<(WbAutomationExecutionOutcome, u64)> {
    let pending = pending_from_durable_action(action)?;
    if action.status == WbAutomationDurableActionStatus::Reserved {
        let transition = lease
            .cancel_reserved(&action.idempotency_key, state_revision, "write_not_started")
            .await?;
        return Ok((
            WbAutomationExecutionOutcome::ReservationCancelled,
            transition.state_revision,
        ));
    }
    ensure!(
        !matches!(
            action.status,
            WbAutomationDurableActionStatus::Applied | WbAutomationDurableActionStatus::Cancelled
        ),
        "WB automation PostgreSQL pending action is already resolved"
    );
    if pending_is_visible(observation, &pending) {
        let paused_on = durable_pause_date(&pending);
        let transition = lease
            .mark_applied(
                &action.idempotency_key,
                state_revision,
                readback_cycle_id,
                paused_on,
            )
            .await?;
        return Ok((
            WbAutomationExecutionOutcome::Reconciled,
            transition.state_revision,
        ));
    }
    if action.status == WbAutomationDurableActionStatus::ReconciliationRequired {
        return Ok((WbAutomationExecutionOutcome::IncidentLocked, state_revision));
    }
    let write_started_at = action
        .write_started_at
        .context("WB automation PostgreSQL write timestamp is unavailable")?;
    if observation.observed_at < write_started_at + READBACK_GRACE {
        if action.status == WbAutomationDurableActionStatus::WriteStarted {
            lease
                .mark_awaiting_readback(&action.idempotency_key, state_revision)
                .await?;
        }
        return Ok((
            WbAutomationExecutionOutcome::AwaitingReadback,
            state_revision,
        ));
    }
    let transition = lease
        .mark_reconciliation_required(
            &action.idempotency_key,
            state_revision,
            "write_not_reconciled",
        )
        .await?;
    Ok((
        WbAutomationExecutionOutcome::IncidentLocked,
        transition.state_revision,
    ))
}

fn pending_from_durable_action(action: &WbAutomationDurableAction) -> Result<PendingAction> {
    let kind = serde_json::from_str::<PendingActionKind>(&action.request_json)
        .context("WB automation PostgreSQL action payload is invalid")?;
    ensure!(
        durable_action_kind(&kind) == action.action_kind,
        "WB automation PostgreSQL action payload does not match its kind"
    );
    Ok(PendingAction {
        reserved_at: action.reserved_at,
        kind,
    })
}

fn pending_is_visible(
    observation: &super::automation::WbAutomationObservation,
    pending: &PendingAction,
) -> bool {
    match &pending.kind {
        PendingActionKind::ChangeBids { changes } => changes
            .iter()
            .all(|change| bid_change_is_visible(observation, change)),
        PendingActionKind::PauseCampaignForDailyCap => observation.campaign_status == 11,
        PendingActionKind::ResumeCampaignAfterDailyCap => observation.campaign_status == 9,
    }
}

fn durable_pause_date(pending: &PendingAction) -> Option<NaiveDate> {
    match pending.kind {
        PendingActionKind::PauseCampaignForDailyCap => {
            Some(wb_automation_business_date(pending.reserved_at))
        }
        PendingActionKind::ChangeBids { .. } | PendingActionKind::ResumeCampaignAfterDailyCap => {
            None
        }
    }
}

const fn durable_action_kind(kind: &PendingActionKind) -> WbAutomationDurableActionKind {
    match kind {
        PendingActionKind::ChangeBids { .. } => WbAutomationDurableActionKind::ChangeBids,
        PendingActionKind::PauseCampaignForDailyCap => {
            WbAutomationDurableActionKind::PauseCampaignForDailyCap
        }
        PendingActionKind::ResumeCampaignAfterDailyCap => {
            WbAutomationDurableActionKind::ResumeCampaignAfterDailyCap
        }
    }
}

#[cfg(test)]
mod tests;
