//! Lease campaign stops and persist observations, readback and incidents.

use super::{
    DateTime, GUARD_STOP_LEASE_TTL, OzonCampaignGuard, OzonCampaignGuardStatus, OzonGuardStopLease,
    OzonGuardStopReadback, OzonPlanRepository, OzonPlanStoreError, Row, Transaction, Utc,
    database_now, digest_fields, insert_audit, postgres_unavailable, require_gates, require_policy,
    require_single_update, session_unavailable, validate_digest, validate_error_class,
    validate_identity,
};

#[derive(Clone, Copy)]
enum GuardStopOutcome<'a> {
    Stopped,
    Incident(&'a str),
}

impl OzonPlanRepository {
    /// Returns only active guards owned by the configured runtime account.
    pub async fn active_guards_for_account(
        &self,
        account_id: &str,
    ) -> Result<Vec<OzonCampaignGuard>, OzonPlanStoreError> {
        validate_identity(account_id)?;
        let client = self.client.acquire().await.map_err(session_unavailable)?;
        let rows = client
            .query(
                "SELECT plan_id,account_id,sku,campaign_id,date_from, \
                 spend_cap_microrubles,target_drr_percent \
                 FROM control.ozon_campaign_guards \
                 WHERE account_id=$1 AND status='active' ORDER BY campaign_id",
                &[&account_id],
            )
            .await
            .map_err(postgres_unavailable)?;
        drop(client);
        rows.iter().map(guard_from_row).collect()
    }

    /// Atomically changes an active guard to a fenced, recoverable stop.
    pub async fn claim_guard_stop_leased(
        &self,
        expected_guard: &OzonCampaignGuard,
        reason: &str,
        spend_minor: Option<u64>,
        revenue_minor: Option<u64>,
        worker_id: &str,
    ) -> Result<OzonGuardStopLease, OzonPlanStoreError> {
        validate_digest(&expected_guard.plan_id)?;
        validate_identity(&expected_guard.account_id)?;
        if expected_guard.status != OzonCampaignGuardStatus::Active
            || expected_guard.stop_reason.is_some()
            || expected_guard.incident_error_class.is_some()
        {
            return Err(OzonPlanStoreError::InvalidPlan);
        }
        validate_error_class(reason)?;
        validate_identity(worker_id)?;
        validate_guard_metrics_pair(spend_minor, revenue_minor)?;
        let mut client = self.client.acquire().await.map_err(session_unavailable)?;
        let tx = client.transaction().await.map_err(postgres_unavailable)?;
        let campaign_id_i64 = i64::try_from(expected_guard.campaign_id)
            .map_err(|_| OzonPlanStoreError::InvalidPlan)?;
        let row = tx
            .query_opt(
                "SELECT plan_id,account_id,sku,campaign_id,date_from, \
             spend_cap_microrubles,target_drr_percent \
             FROM control.ozon_campaign_guards \
             WHERE plan_id=$1 AND account_id=$2 AND campaign_id=$3 \
               AND status='active' FOR UPDATE",
                &[
                    &expected_guard.plan_id,
                    &expected_guard.account_id,
                    &campaign_id_i64,
                ],
            )
            .await
            .map_err(postgres_unavailable)?
            .ok_or(OzonPlanStoreError::InvalidState)?;
        let mut guard = guard_from_row(&row)?;
        if &guard != expected_guard {
            return Err(OzonPlanStoreError::InvalidState);
        }
        let now = database_now(&tx).await?;
        let lease_expires_at = now + GUARD_STOP_LEASE_TTL;
        let generation = 1_i64;
        let lease_token = digest_fields(&[
            b"mcp-ozon/guard-stop-lease/v1",
            expected_guard.plan_id.as_bytes(),
            worker_id.as_bytes(),
            &generation.to_be_bytes(),
            &now.timestamp_micros().to_be_bytes(),
        ]);
        let updated = tx
            .execute(
                "UPDATE control.ozon_campaign_guards SET status='stopping',stop_reason=$4, \
             last_spend_minor=$5,last_revenue_minor=$6,last_checked_at=$7, \
             stop_generation=$8,stop_lease_owner_id=$9,stop_lease_token=$10, \
             stop_lease_claimed_at=$7,stop_lease_expires_at=$11 \
             WHERE plan_id=$1 AND account_id=$2 AND campaign_id=$3 \
               AND status='active'",
                &[
                    &expected_guard.plan_id,
                    &expected_guard.account_id,
                    &campaign_id_i64,
                    &reason,
                    &optional_i64(spend_minor)?,
                    &optional_i64(revenue_minor)?,
                    &now,
                    &generation,
                    &worker_id,
                    &lease_token,
                    &lease_expires_at,
                ],
            )
            .await
            .map_err(postgres_unavailable)?;
        require_single_update(updated)?;
        guard.status = OzonCampaignGuardStatus::Stopping;
        guard.stop_reason = Some(reason.to_owned());
        insert_audit(
            &tx,
            &guard.plan_id,
            worker_id,
            "guard_stop_claimed",
            &serde_json::json!({
                "generation": generation,
                "reason": reason,
                "metrics_present": spend_minor.is_some(),
            }),
        )
        .await?;
        tx.commit().await.map_err(postgres_unavailable)?;
        drop(client);
        Ok(OzonGuardStopLease {
            guard,
            stop_reason: reason.to_owned(),
            spend_minor,
            revenue_minor,
            generation: 1,
            owner_id: worker_id.to_owned(),
            lease_token,
            lease_expires_at,
            write_started_at: None,
        })
    }

    /// Reclaims one expired `stopping` guard. The generation increment fences
    /// the crashed owner and the caller may perform readback/deactivation
    /// reconciliation without losing the campaign from the work set.
    pub async fn claim_guard_stop_recovery(
        &self,
        account_id: &str,
        worker_id: &str,
    ) -> Result<Option<OzonGuardStopLease>, OzonPlanStoreError> {
        validate_identity(account_id)?;
        validate_identity(worker_id)?;
        let mut client = self.client.acquire().await.map_err(session_unavailable)?;
        let tx = client.transaction().await.map_err(postgres_unavailable)?;
        let row = tx
            .query_opt(
                "SELECT plan_id,account_id,sku,campaign_id,date_from, \
             spend_cap_microrubles,target_drr_percent,stop_reason,stop_generation, \
             last_spend_minor,last_revenue_minor,stop_write_started_at \
             FROM control.ozon_campaign_guards WHERE account_id=$1 AND status='stopping' \
               AND stop_lease_expires_at<=clock_timestamp() \
             ORDER BY stop_lease_expires_at,plan_id LIMIT 1 \
             FOR UPDATE SKIP LOCKED",
                &[&account_id],
            )
            .await
            .map_err(postgres_unavailable)?;
        let Some(row) = row else {
            tx.commit().await.map_err(postgres_unavailable)?;
            return Ok(None);
        };
        let reason: String = row.get(7);
        let spend_minor = optional_u64(row.get::<_, Option<i64>>(9))?;
        let revenue_minor = optional_u64(row.get::<_, Option<i64>>(10))?;
        let write_started_at: Option<DateTime<Utc>> = row.get(11);
        validate_guard_metrics_pair(spend_minor, revenue_minor)
            .map_err(|_| OzonPlanStoreError::Unavailable)?;
        let mut guard = guard_from_row(&row)?;
        guard.status = OzonCampaignGuardStatus::Stopping;
        guard.stop_reason = Some(reason.clone());
        let old_generation: i64 = row.get(8);
        let generation = old_generation
            .checked_add(1)
            .ok_or(OzonPlanStoreError::InvalidState)?;
        let now = database_now(&tx).await?;
        let lease_expires_at = now + GUARD_STOP_LEASE_TTL;
        let lease_token = digest_fields(&[
            b"mcp-ozon/guard-stop-recovery/v1",
            guard.plan_id.as_bytes(),
            worker_id.as_bytes(),
            &generation.to_be_bytes(),
            &now.timestamp_micros().to_be_bytes(),
        ]);
        let updated = tx
            .execute(
                "UPDATE control.ozon_campaign_guards SET stop_generation=$2, \
             stop_lease_owner_id=$3,stop_lease_token=$4,stop_lease_claimed_at=$5, \
             stop_lease_expires_at=$6 WHERE plan_id=$1 AND account_id=$8 \
             AND campaign_id=$9 AND status='stopping' \
             AND stop_generation=$7 AND stop_lease_expires_at<=$5",
                &[
                    &guard.plan_id,
                    &generation,
                    &worker_id,
                    &lease_token,
                    &now,
                    &lease_expires_at,
                    &old_generation,
                    &guard.account_id,
                    &i64::try_from(guard.campaign_id)
                        .map_err(|_| OzonPlanStoreError::InvalidPlan)?,
                ],
            )
            .await
            .map_err(postgres_unavailable)?;
        require_single_update(updated)?;
        insert_audit(
            &tx,
            &guard.plan_id,
            worker_id,
            "guard_stop_reclaimed",
            &serde_json::json!({
                "previous_generation": old_generation,
                "generation": generation,
                "write_started": write_started_at.is_some(),
            }),
        )
        .await?;
        tx.commit().await.map_err(postgres_unavailable)?;
        drop(client);
        Ok(Some(OzonGuardStopLease {
            guard,
            stop_reason: reason,
            spend_minor,
            revenue_minor,
            generation: u64::try_from(generation).map_err(|_| OzonPlanStoreError::Unavailable)?,
            owner_id: worker_id.to_owned(),
            lease_token,
            lease_expires_at,
            write_started_at,
        }))
    }

    pub async fn finish_guard_leased(
        &self,
        lease: &OzonGuardStopLease,
        spend_minor: Option<u64>,
        revenue_minor: Option<u64>,
    ) -> Result<(), OzonPlanStoreError> {
        self.finish_guard_lease(lease, GuardStopOutcome::Stopped, spend_minor, revenue_minor)
            .await
    }

    /// Persists the irreversible guard mutation boundary under the full lease
    /// fence. Once this succeeds, every later owner is readback-only.
    pub async fn start_guard_stop_write(
        &self,
        lease: &OzonGuardStopLease,
    ) -> Result<(), OzonPlanStoreError> {
        validate_guard_stop_lease(lease)?;
        if lease.write_started_at.is_some() {
            return Err(OzonPlanStoreError::InvalidState);
        }
        let mut client = self.client.acquire().await.map_err(session_unavailable)?;
        let tx = client.transaction().await.map_err(postgres_unavailable)?;
        let plan_policy = tx
            .query_opt(
                "SELECT schema_version,policy_revision,policy_digest \
                 FROM control.ozon_campaign_plans \
                 WHERE plan_id=$1 AND account_id=$2 AND sku=$3 \
                   AND campaign_id=$4 AND status='applied'",
                &[
                    &lease.guard.plan_id,
                    &lease.guard.account_id,
                    &i64::try_from(lease.guard.sku).map_err(|_| OzonPlanStoreError::InvalidPlan)?,
                    &i64::try_from(lease.guard.campaign_id)
                        .map_err(|_| OzonPlanStoreError::InvalidPlan)?,
                ],
            )
            .await
            .map_err(postgres_unavailable)?
            .ok_or(OzonPlanStoreError::InvalidState)?;
        require_policy(
            &tx,
            plan_policy.get(0),
            plan_policy.get(1),
            plan_policy.get(2),
        )
        .await?;
        // `require_gates` takes row locks on every current permit.  Holding
        // those locks through the marker commit closes the revoke-before-send
        // race: after this transaction succeeds the caller's next fallible
        // operation is the provider mutation.
        require_gates(&tx, &lease.guard.account_id, lease.guard.sku).await?;
        let updated = tx
            .execute(
                "UPDATE control.ozon_campaign_guards \
                 SET stop_write_started_at=clock_timestamp() \
                 WHERE plan_id=$1 AND account_id=$2 AND sku=$3 AND campaign_id=$4 \
                   AND date_from=$5 AND spend_cap_microrubles=$6 \
                   AND target_drr_percent=$7 AND stop_reason=$8 \
                   AND status='stopping' AND stop_generation=$9 \
                   AND stop_lease_owner_id=$10 AND stop_lease_token=$11 \
                   AND stop_lease_expires_at>clock_timestamp() \
                   AND stop_write_started_at IS NULL",
                &[
                    &lease.guard.plan_id,
                    &lease.guard.account_id,
                    &i64::try_from(lease.guard.sku).map_err(|_| OzonPlanStoreError::InvalidPlan)?,
                    &i64::try_from(lease.guard.campaign_id)
                        .map_err(|_| OzonPlanStoreError::InvalidPlan)?,
                    &lease.guard.date_from,
                    &i64::try_from(lease.guard.spend_cap_microrubles)
                        .map_err(|_| OzonPlanStoreError::InvalidPlan)?,
                    &i16::from(lease.guard.target_drr_percent),
                    &lease.stop_reason,
                    &i64::try_from(lease.generation)
                        .map_err(|_| OzonPlanStoreError::InvalidPlan)?,
                    &lease.owner_id,
                    &lease.lease_token,
                ],
            )
            .await
            .map_err(postgres_unavailable)?;
        if updated != 1 {
            return Err(OzonPlanStoreError::LeaseLost);
        }
        insert_audit(
            &tx,
            &lease.guard.plan_id,
            &lease.owner_id,
            "guard_stop_write_started",
            &serde_json::json!({"generation": lease.generation}),
        )
        .await?;
        tx.commit().await.map_err(postgres_unavailable)?;
        drop(client);
        Ok(())
    }

    /// Persists one bounded readback result under the current stop lease. The
    /// audit row is append-only; unavailable evidence intentionally leaves the
    /// mutable guard in `stopping` for the next readback-only recovery owner.
    pub async fn record_guard_stop_readback(
        &self,
        lease: &OzonGuardStopLease,
        observation: OzonGuardStopReadback,
    ) -> Result<(), OzonPlanStoreError> {
        validate_guard_stop_lease(lease)?;
        let mut client = self.client.acquire().await.map_err(session_unavailable)?;
        let tx = client.transaction().await.map_err(postgres_unavailable)?;
        require_guard_stop_lease(&tx, lease).await?;
        insert_audit(
            &tx,
            &lease.guard.plan_id,
            &lease.owner_id,
            observation.event_type(),
            &serde_json::json!({"generation": lease.generation}),
        )
        .await?;
        tx.commit().await.map_err(postgres_unavailable)?;
        drop(client);
        Ok(())
    }

    pub async fn mark_guard_incident_leased(
        &self,
        lease: &OzonGuardStopLease,
        error_class: &str,
        spend_minor: Option<u64>,
        revenue_minor: Option<u64>,
    ) -> Result<(), OzonPlanStoreError> {
        validate_error_class(error_class)?;
        self.finish_guard_lease(
            lease,
            GuardStopOutcome::Incident(error_class),
            spend_minor,
            revenue_minor,
        )
        .await
    }

    async fn finish_guard_lease(
        &self,
        lease: &OzonGuardStopLease,
        outcome: GuardStopOutcome<'_>,
        spend_minor: Option<u64>,
        revenue_minor: Option<u64>,
    ) -> Result<(), OzonPlanStoreError> {
        validate_guard_stop_lease(lease)?;
        let (status, incident_error_class, event_type) = match outcome {
            GuardStopOutcome::Stopped => ("stopped", None, "guard_stop_stopped"),
            GuardStopOutcome::Incident(error_class) => {
                validate_error_class(error_class)?;
                ("incident", Some(error_class), "guard_stop_incident")
            }
        };
        validate_guard_metrics_pair(spend_minor, revenue_minor)?;
        if spend_minor != lease.spend_minor || revenue_minor != lease.revenue_minor {
            return Err(OzonPlanStoreError::InvalidState);
        }
        let mut client = self.client.acquire().await.map_err(session_unavailable)?;
        let tx = client.transaction().await.map_err(postgres_unavailable)?;
        let generation =
            i64::try_from(lease.generation).map_err(|_| OzonPlanStoreError::InvalidPlan)?;
        let campaign_id =
            i64::try_from(lease.guard.campaign_id).map_err(|_| OzonPlanStoreError::InvalidPlan)?;
        let sku = i64::try_from(lease.guard.sku).map_err(|_| OzonPlanStoreError::InvalidPlan)?;
        let spend_cap = i64::try_from(lease.guard.spend_cap_microrubles)
            .map_err(|_| OzonPlanStoreError::InvalidPlan)?;
        let target_drr = i16::from(lease.guard.target_drr_percent);
        let spend = optional_i64(spend_minor)?;
        let revenue = optional_i64(revenue_minor)?;
        let updated = tx
            .execute(
                "UPDATE control.ozon_campaign_guards \
             SET status=$11,incident_error_class=$12, \
                 stopped_at=CASE WHEN $11='stopped' THEN clock_timestamp() ELSE NULL END \
             WHERE plan_id=$1 AND account_id=$2 AND sku=$3 AND campaign_id=$4 \
               AND date_from=$5 AND spend_cap_microrubles=$6 \
               AND target_drr_percent=$7 AND status='stopping' \
               AND stop_generation=$8 AND stop_lease_owner_id=$9 \
               AND stop_lease_token=$10 AND stop_lease_expires_at>clock_timestamp() \
               AND stop_reason=$13 \
               AND last_spend_minor IS NOT DISTINCT FROM $14 \
               AND last_revenue_minor IS NOT DISTINCT FROM $15",
                &[
                    &lease.guard.plan_id,
                    &lease.guard.account_id,
                    &sku,
                    &campaign_id,
                    &lease.guard.date_from,
                    &spend_cap,
                    &target_drr,
                    &generation,
                    &lease.owner_id,
                    &lease.lease_token,
                    &status,
                    &incident_error_class,
                    &lease.stop_reason,
                    &spend,
                    &revenue,
                ],
            )
            .await
            .map_err(postgres_unavailable)?;
        if updated == 1 {
            insert_audit(
                &tx,
                &lease.guard.plan_id,
                &lease.owner_id,
                event_type,
                &serde_json::json!({
                    "generation": lease.generation,
                    "stop_reason": lease.stop_reason,
                    "incident_error_class": incident_error_class,
                    "metrics_present": spend_minor.is_some(),
                }),
            )
            .await?;
            tx.commit().await.map_err(postgres_unavailable)?;
            drop(client);
            return Ok(());
        }
        let exact: bool = tx
            .query_one(
                "SELECT EXISTS(SELECT 1 FROM control.ozon_campaign_guards \
             WHERE plan_id=$1 AND account_id=$2 AND sku=$3 AND campaign_id=$4 \
               AND date_from=$5 AND spend_cap_microrubles=$6 \
               AND target_drr_percent=$7 AND status=$11 \
               AND stop_generation=$8 AND stop_lease_owner_id=$9 \
               AND stop_lease_token=$10 AND stop_reason=$13 \
               AND incident_error_class IS NOT DISTINCT FROM $12 \
               AND last_spend_minor IS NOT DISTINCT FROM $14 \
               AND last_revenue_minor IS NOT DISTINCT FROM $15 \
               AND (($11='stopped' AND stopped_at IS NOT NULL) \
                    OR ($11='incident' AND stopped_at IS NULL)))",
                &[
                    &lease.guard.plan_id,
                    &lease.guard.account_id,
                    &sku,
                    &campaign_id,
                    &lease.guard.date_from,
                    &spend_cap,
                    &target_drr,
                    &generation,
                    &lease.owner_id,
                    &lease.lease_token,
                    &status,
                    &incident_error_class,
                    &lease.stop_reason,
                    &spend,
                    &revenue,
                ],
            )
            .await
            .map_err(postgres_unavailable)?
            .get(0);
        tx.commit().await.map_err(postgres_unavailable)?;
        drop(client);
        if exact {
            Ok(())
        } else {
            Err(OzonPlanStoreError::InvalidState)
        }
    }

    pub async fn record_guard_observation(
        &self,
        expected_guard: &OzonCampaignGuard,
        spend_minor: u64,
        revenue_minor: u64,
    ) -> Result<(), OzonPlanStoreError> {
        validate_digest(&expected_guard.plan_id)?;
        validate_identity(&expected_guard.account_id)?;
        if expected_guard.status != OzonCampaignGuardStatus::Active
            || expected_guard.stop_reason.is_some()
            || expected_guard.incident_error_class.is_some()
        {
            return Err(OzonPlanStoreError::InvalidPlan);
        }
        let client = self.client.acquire().await.map_err(session_unavailable)?;
        let updated = client
            .execute(
                "UPDATE control.ozon_campaign_guards \
                 SET last_spend_minor=$8,last_revenue_minor=$9, \
                     last_checked_at=clock_timestamp() \
                 WHERE plan_id=$1 AND account_id=$2 AND sku=$3 \
                   AND campaign_id=$4 AND date_from=$5 \
                   AND spend_cap_microrubles=$6 AND target_drr_percent=$7 \
                   AND status='active'",
                &[
                    &expected_guard.plan_id,
                    &expected_guard.account_id,
                    &i64::try_from(expected_guard.sku)
                        .map_err(|_| OzonPlanStoreError::InvalidPlan)?,
                    &i64::try_from(expected_guard.campaign_id)
                        .map_err(|_| OzonPlanStoreError::InvalidPlan)?,
                    &expected_guard.date_from,
                    &i64::try_from(expected_guard.spend_cap_microrubles)
                        .map_err(|_| OzonPlanStoreError::InvalidPlan)?,
                    &i16::from(expected_guard.target_drr_percent),
                    &i64::try_from(spend_minor).map_err(|_| OzonPlanStoreError::InvalidPlan)?,
                    &i64::try_from(revenue_minor).map_err(|_| OzonPlanStoreError::InvalidPlan)?,
                ],
            )
            .await
            .map_err(postgres_unavailable)?;
        drop(client);
        require_single_update(updated)
    }
}

fn validate_guard_stop_lease(lease: &OzonGuardStopLease) -> Result<(), OzonPlanStoreError> {
    validate_digest(&lease.guard.plan_id)?;
    validate_identity(&lease.guard.account_id)?;
    validate_identity(&lease.owner_id)?;
    validate_digest(&lease.lease_token)?;
    if lease.guard.campaign_id == 0
        || lease.generation == 0
        || lease.guard.status != OzonCampaignGuardStatus::Stopping
        || lease.guard.stop_reason.as_deref() != Some(lease.stop_reason.as_str())
        || lease.guard.incident_error_class.is_some()
    {
        return Err(OzonPlanStoreError::InvalidPlan);
    }
    Ok(())
}

async fn require_guard_stop_lease(
    tx: &Transaction<'_>,
    lease: &OzonGuardStopLease,
) -> Result<(), OzonPlanStoreError> {
    let generation =
        i64::try_from(lease.generation).map_err(|_| OzonPlanStoreError::InvalidPlan)?;
    let sku = i64::try_from(lease.guard.sku).map_err(|_| OzonPlanStoreError::InvalidPlan)?;
    let campaign_id =
        i64::try_from(lease.guard.campaign_id).map_err(|_| OzonPlanStoreError::InvalidPlan)?;
    let spend_cap = i64::try_from(lease.guard.spend_cap_microrubles)
        .map_err(|_| OzonPlanStoreError::InvalidPlan)?;
    let active: bool = tx
        .query_one(
            "SELECT EXISTS(SELECT 1 FROM control.ozon_campaign_guards \
             WHERE plan_id=$1 AND account_id=$2 AND sku=$3 AND campaign_id=$4 \
               AND date_from=$5 AND spend_cap_microrubles=$6 \
               AND target_drr_percent=$7 AND status='stopping' \
               AND stop_reason=$8 AND stop_generation=$9 \
               AND stop_lease_owner_id=$10 AND stop_lease_token=$11 \
               AND stop_lease_expires_at>clock_timestamp() \
               AND last_spend_minor IS NOT DISTINCT FROM $12 \
               AND last_revenue_minor IS NOT DISTINCT FROM $13)",
            &[
                &lease.guard.plan_id,
                &lease.guard.account_id,
                &sku,
                &campaign_id,
                &lease.guard.date_from,
                &spend_cap,
                &i16::from(lease.guard.target_drr_percent),
                &lease.stop_reason,
                &generation,
                &lease.owner_id,
                &lease.lease_token,
                &optional_i64(lease.spend_minor)?,
                &optional_i64(lease.revenue_minor)?,
            ],
        )
        .await
        .map_err(postgres_unavailable)?
        .get(0);
    active.then_some(()).ok_or(OzonPlanStoreError::LeaseLost)
}

fn guard_from_row(row: &Row) -> Result<OzonCampaignGuard, OzonPlanStoreError> {
    Ok(OzonCampaignGuard {
        plan_id: row.get(0),
        account_id: row.get(1),
        sku: u64::try_from(row.get::<_, i64>(2)).map_err(|_| OzonPlanStoreError::Unavailable)?,
        campaign_id: u64::try_from(row.get::<_, i64>(3))
            .map_err(|_| OzonPlanStoreError::Unavailable)?,
        date_from: row.get(4),
        spend_cap_microrubles: u64::try_from(row.get::<_, i64>(5))
            .map_err(|_| OzonPlanStoreError::Unavailable)?,
        target_drr_percent: u8::try_from(row.get::<_, i16>(6))
            .map_err(|_| OzonPlanStoreError::Unavailable)?,
        status: OzonCampaignGuardStatus::Active,
        stop_reason: None,
        incident_error_class: None,
    })
}

fn optional_i64(value: Option<u64>) -> Result<Option<i64>, OzonPlanStoreError> {
    value
        .map(i64::try_from)
        .transpose()
        .map_err(|_| OzonPlanStoreError::InvalidPlan)
}

fn optional_u64(value: Option<i64>) -> Result<Option<u64>, OzonPlanStoreError> {
    value
        .map(u64::try_from)
        .transpose()
        .map_err(|_| OzonPlanStoreError::Unavailable)
}

const fn validate_guard_metrics_pair(
    spend_minor: Option<u64>,
    revenue_minor: Option<u64>,
) -> Result<(), OzonPlanStoreError> {
    if spend_minor.is_some() == revenue_minor.is_some() {
        Ok(())
    } else {
        Err(OzonPlanStoreError::InvalidPlan)
    }
}
