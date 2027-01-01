//! Claim requested launch actions and commit their write markers and results.

use super::{
    OzonCampaignPlan, OzonLaunchAction, OzonLaunchClaimMode, OzonLaunchLease, OzonLaunchStatus,
    OzonPlanRepository, OzonPlanStoreError, Transaction, Value, claim_workflow_locked, completion,
    create_identity_preflight_digest_for, database_now, exact_running_readback, insert_audit,
    load_plan_for_update, postgres_unavailable, provider_title_for_plan_id,
    require_active_approval, require_gates, require_lease, require_matching_approval,
    require_policy, require_single_update, session_unavailable, validate_identity,
    validate_launch_lease,
};

impl OzonPlanRepository {
    /// Claims the next explicitly requested executable action for one runtime account.
    /// Uncertain actions are exclusively handled by `claim_launch_recovery`.
    pub(in crate::control) async fn claim_next_launch_action(
        &self,
        account_id: &str,
        worker_id: &str,
    ) -> Result<Option<OzonLaunchLease>, OzonPlanStoreError> {
        validate_identity(account_id)?;
        validate_identity(worker_id)?;
        let mut client = self.client.acquire().await.map_err(session_unavailable)?;
        let tx = client.transaction().await.map_err(postgres_unavailable)?;
        sweep_stale_launch_request(&tx, account_id, worker_id).await?;
        let candidate = tx
            .query_opt(
                "SELECT p.plan_id FROM control.ozon_campaign_plans p \
                 JOIN control.ozon_campaign_launch_workflows workflow \
                   ON workflow.plan_id=p.plan_id \
                 WHERE p.account_id=$1 \
                   AND p.status IN ('approved','created','products_added') \
                   AND workflow.requested_at IS NOT NULL \
                   AND EXISTS (SELECT 1 \
                       FROM control.ozon_campaign_plan_approvals approval \
                       WHERE approval.plan_id=p.plan_id \
                         AND approval.plan_digest=p.plan_digest \
                         AND (p.status<>'approved' \
                              OR approval.expires_at>clock_timestamp())) \
                   AND (p.status<>'approved' \
                        OR p.expires_at>clock_timestamp()) \
                   AND EXISTS (SELECT 1 \
                       FROM control.ozon_policy_revisions policy \
                       WHERE policy.schema_version=p.schema_version \
                         AND policy.policy_revision=p.policy_revision \
                         AND policy.policy_digest=p.policy_digest \
                         AND policy.policy_revision=(SELECT max(policy_revision) \
                             FROM control.ozon_policy_revisions)) \
                   AND (SELECT count(*)=3 AND bool_and( \
                           gate.enabled AND gate.lease_expires_at>clock_timestamp() \
                           AND (gate.disabled_until IS NULL \
                                OR gate.disabled_until<=clock_timestamp())) \
                        FROM control.ozon_runtime_gates gate \
                        WHERE gate.gate_key IN ( \
                            'global','account/'||p.account_id, \
                            'sku/'||p.account_id||'/'||p.sku::text)) \
                   AND workflow.available_at<=clock_timestamp() \
                   AND (workflow.lease_expires_at IS NULL \
                        OR workflow.lease_expires_at<=clock_timestamp()) \
                 ORDER BY workflow.requested_at,p.plan_id \
                 LIMIT 1 FOR UPDATE OF p,workflow SKIP LOCKED",
                &[&account_id],
            )
            .await
            .map_err(postgres_unavailable)?;
        let Some(candidate) = candidate else {
            tx.commit().await.map_err(postgres_unavailable)?;
            return Ok(None);
        };
        let plan_id: String = candidate.get(0);
        let plan = load_plan_for_update(&tx, &plan_id).await?;
        let lease = claim_workflow_locked(&tx, plan, worker_id, true).await?;
        if lease.mode != OzonLaunchClaimMode::Execute {
            return Err(OzonPlanStoreError::Unavailable);
        }
        tx.commit().await.map_err(postgres_unavailable)?;
        drop(client);
        Ok(Some(lease))
    }

    /// Performs the final database-time authorization check and durably marks
    /// the HTTP boundary.  Recovery leases are deliberately rejected here.
    pub(in crate::control) async fn start_launch_write<F>(
        &self,
        lease: &OzonLaunchLease,
        create_identity_preflight_digest: Option<&str>,
        on_commit_attempted: F,
    ) -> Result<(), OzonPlanStoreError>
    where
        F: FnOnce(),
    {
        validate_launch_lease(lease)?;
        if lease.mode != OzonLaunchClaimMode::Execute {
            return Err(OzonPlanStoreError::InvalidState);
        }
        let mut client = self.client.acquire().await.map_err(session_unavailable)?;
        let tx = client.transaction().await.map_err(postgres_unavailable)?;
        let plan = load_plan_for_update(&tx, &lease.plan.plan_id).await?;
        require_lease(&tx, lease).await?;
        if plan.actor_id != lease.plan.actor_id
            || plan.plan_digest != lease.plan.plan_digest
            || plan.status != lease.action.stable_status()
        {
            return Err(OzonPlanStoreError::InvalidState);
        }
        let expected_identity_digest = create_identity_preflight_digest_for(&plan);
        match lease.action {
            OzonLaunchAction::CreateCampaign
                if create_identity_preflight_digest != Some(expected_identity_digest.as_str())
                    || plan.manifest.create_request.title
                        != provider_title_for_plan_id(&plan.plan_id) =>
            {
                return Err(OzonPlanStoreError::InvalidPlan);
            }
            OzonLaunchAction::AddProducts | OzonLaunchAction::ActivateCampaign
                if create_identity_preflight_digest.is_some() =>
            {
                return Err(OzonPlanStoreError::InvalidPlan);
            }
            _ => {}
        }
        require_policy(
            &tx,
            i32::try_from(plan.schema_version).map_err(|_| OzonPlanStoreError::InvalidPlan)?,
            i64::try_from(plan.policy_revision).map_err(|_| OzonPlanStoreError::InvalidPlan)?,
            &plan.policy_digest,
        )
        .await?;
        require_gates(&tx, &plan.account_id, plan.sku).await?;
        if lease.action == OzonLaunchAction::CreateCampaign {
            require_active_approval(&tx, &plan).await?;
        } else {
            require_matching_approval(&tx, &plan).await?;
        }
        let now = database_now(&tx).await?;
        let generation =
            i64::try_from(lease.generation).map_err(|_| OzonPlanStoreError::InvalidPlan)?;
        let started = tx
            .execute(
                "UPDATE control.ozon_campaign_launch_workflows \
                 SET write_started_at=$5, \
                     create_identity_preflight_at=CASE WHEN action='create_campaign' \
                         THEN $5 ELSE create_identity_preflight_at END, \
                     create_identity_preflight_digest=COALESCE( \
                         $6,create_identity_preflight_digest) \
                 WHERE plan_id=$1 AND generation=$2 AND lease_owner_id=$3 \
                   AND lease_token=$4 AND lease_expires_at>$5 \
                   AND write_started_at IS NULL",
                &[
                    &lease.plan.plan_id,
                    &generation,
                    &lease.owner_id,
                    &lease.lease_token,
                    &now,
                    &create_identity_preflight_digest,
                ],
            )
            .await
            .map_err(postgres_unavailable)?;
        require_single_update(started)?;
        let updated = tx
            .execute(
                "UPDATE control.ozon_campaign_plans SET status=$2 \
                 WHERE plan_id=$1 AND status=$3",
                &[
                    &plan.plan_id,
                    &lease.action.in_progress_status().as_db(),
                    &lease.action.stable_status().as_db(),
                ],
            )
            .await
            .map_err(postgres_unavailable)?;
        require_single_update(updated)?;
        insert_audit(
            &tx,
            &plan.plan_id,
            &lease.owner_id,
            "workflow_write_started",
            &serde_json::json!({
                "action": lease.action.as_db(),
                "generation": lease.generation,
            }),
        )
        .await?;
        // From this point a lost/cancelled COMMIT response is indistinguishable
        // from an applied marker. Tell the caller before the await so it never
        // classifies that boundary as definitely not started.
        on_commit_attempted();
        tx.commit().await.map_err(postgres_unavailable)?;
        drop(client);
        Ok(())
    }

    /// Commits one stage result under the lease fence and advances the durable
    /// continuation pointer. Reconciliation requires explicit readback proof.
    pub(in crate::control) async fn complete_launch_action(
        &self,
        lease: &OzonLaunchLease,
        campaign_id: Option<u64>,
        readback: Option<&Value>,
    ) -> Result<OzonCampaignPlan, OzonPlanStoreError> {
        self.complete_launch_action_inner(lease, campaign_id, readback, false)
            .await
    }

    /// A recovery observation may prove the final running state even when the
    /// abandoned action was create or add-products. This never executes a POST.
    pub(in crate::control) async fn confirm_launch_applied(
        &self,
        lease: &OzonLaunchLease,
        campaign_id: u64,
        readback: &Value,
    ) -> Result<OzonCampaignPlan, OzonPlanStoreError> {
        if !exact_running_readback(readback, campaign_id, &lease.plan) {
            return Err(OzonPlanStoreError::InvalidPlan);
        }
        self.complete_launch_action_inner(lease, Some(campaign_id), Some(readback), true)
            .await
    }

    async fn complete_launch_action_inner(
        &self,
        lease: &OzonLaunchLease,
        campaign_id: Option<u64>,
        readback: Option<&Value>,
        force_applied: bool,
    ) -> Result<OzonCampaignPlan, OzonPlanStoreError> {
        let (effective_campaign_id, target) =
            completion::validate_completion(lease, campaign_id, readback, force_applied)?;
        let mut client = self.client.acquire().await.map_err(session_unavailable)?;
        let tx = client.transaction().await.map_err(postgres_unavailable)?;
        let plan = load_plan_for_update(&tx, &lease.plan.plan_id).await?;
        require_lease(&tx, lease).await?;
        if lease.action == OzonLaunchAction::CreateCampaign {
            require_create_identity_preflight(&tx, &plan).await?;
        }
        let expected_status = match lease.mode {
            OzonLaunchClaimMode::Execute => lease.action.in_progress_status(),
            OzonLaunchClaimMode::Reconcile => plan.status,
        };
        if plan.status != expected_status
            || (lease.mode == OzonLaunchClaimMode::Reconcile
                && !matches!(
                    plan.status,
                    OzonLaunchStatus::Creating
                        | OzonLaunchStatus::AddingProducts
                        | OzonLaunchStatus::Activating
                        | OzonLaunchStatus::Ambiguous
                ))
        {
            return Err(OzonPlanStoreError::InvalidState);
        }
        let readback_json = readback
            .map(serde_json::to_string)
            .transpose()
            .map_err(|_| OzonPlanStoreError::InvalidPlan)?;
        if readback_json.is_some() {
            record_recovery_readback(&tx, lease, readback_json.as_deref()).await?;
        }
        let campaign_id_i64 = effective_campaign_id
            .map(i64::try_from)
            .transpose()
            .map_err(|_| OzonPlanStoreError::InvalidPlan)?;
        let plan_readback = (target == OzonLaunchStatus::Applied)
            .then_some(readback_json.as_deref())
            .flatten();
        let updated = tx
            .execute(
                "UPDATE control.ozon_campaign_plans \
                 SET status=$2,campaign_id=COALESCE($3,campaign_id), \
                     last_error_class=NULL,readback_json=$4 \
                 WHERE plan_id=$1 AND status=$5",
                &[
                    &plan.plan_id,
                    &target.as_db(),
                    &campaign_id_i64,
                    &plan_readback,
                    &plan.status.as_db(),
                ],
            )
            .await
            .map_err(postgres_unavailable)?;
        require_single_update(updated)?;
        if target == OzonLaunchStatus::Applied {
            insert_guard(&tx, &plan, effective_campaign_id).await?;
        }
        finish_workflow_lease(&tx, lease, target, readback_json.as_deref()).await?;
        insert_audit(
            &tx,
            &plan.plan_id,
            &lease.owner_id,
            target.as_db(),
            &serde_json::json!({
                "action": lease.action.as_db(),
                "generation": lease.generation,
                "campaign_id": effective_campaign_id,
                "reconciled": lease.mode == OzonLaunchClaimMode::Reconcile,
            }),
        )
        .await?;
        tx.commit().await.map_err(postgres_unavailable)?;
        drop(client);
        self.load(&plan.plan_id).await
    }
}

async fn sweep_stale_launch_request(
    tx: &Transaction<'_>,
    account_id: &str,
    worker_id: &str,
) -> Result<(), OzonPlanStoreError> {
    let stale = tx
        .query_opt(
            "SELECT p.plan_id,p.status FROM control.ozon_campaign_plans p \
             JOIN control.ozon_campaign_launch_workflows workflow \
               ON workflow.plan_id=p.plan_id \
             WHERE p.account_id=$1 \
               AND p.status='approved' \
               AND workflow.requested_at IS NOT NULL \
               AND (workflow.lease_expires_at IS NULL \
                    OR workflow.lease_expires_at<=clock_timestamp()) \
               AND (p.expires_at<=clock_timestamp() \
                    OR NOT EXISTS (SELECT 1 \
                        FROM control.ozon_campaign_plan_approvals approval \
                        WHERE approval.plan_id=p.plan_id \
                          AND approval.plan_digest=p.plan_digest \
                          AND approval.expires_at>clock_timestamp()) \
                    OR NOT EXISTS (SELECT 1 \
                        FROM control.ozon_policy_revisions policy \
                        WHERE policy.schema_version=p.schema_version \
                          AND policy.policy_revision=p.policy_revision \
                          AND policy.policy_digest=p.policy_digest \
                          AND policy.policy_revision=(SELECT max(policy_revision) \
                              FROM control.ozon_policy_revisions))) \
             ORDER BY workflow.requested_at,p.plan_id \
             LIMIT 1 FOR UPDATE OF p,workflow SKIP LOCKED",
            &[&account_id],
        )
        .await
        .map_err(postgres_unavailable)?;
    let Some(stale) = stale else {
        return Ok(());
    };
    let plan_id: String = stale.get(0);
    let status = OzonLaunchStatus::from_db(stale.get(1))?;
    if status != OzonLaunchStatus::Approved {
        return Err(OzonPlanStoreError::Unavailable);
    }
    let target = OzonLaunchStatus::Expired;
    let error_class: Option<&str> = None;
    let updated = tx
        .execute(
            "UPDATE control.ozon_campaign_plans SET status=$2, \
             last_error_class=$3,finished_at=clock_timestamp() \
             WHERE plan_id=$1 AND status=$4",
            &[&plan_id, &target.as_db(), &error_class, &status.as_db()],
        )
        .await
        .map_err(postgres_unavailable)?;
    require_single_update(updated)?;
    insert_audit(
        tx,
        &plan_id,
        worker_id,
        "workflow_initial_authorization_expired",
        &serde_json::json!({"previous_status":status.as_db()}),
    )
    .await
}

async fn require_create_identity_preflight(
    tx: &Transaction<'_>,
    plan: &OzonCampaignPlan,
) -> Result<(), OzonPlanStoreError> {
    let expected = create_identity_preflight_digest_for(plan);
    let exact: bool = tx
        .query_one(
            "SELECT EXISTS(SELECT 1 \
             FROM control.ozon_campaign_launch_workflows \
             WHERE plan_id=$1 AND action='create_campaign' \
               AND create_identity_preflight_at IS NOT NULL \
               AND create_identity_preflight_digest=$2)",
            &[&plan.plan_id, &expected],
        )
        .await
        .map_err(postgres_unavailable)?
        .get(0);
    exact.then_some(()).ok_or(OzonPlanStoreError::InvalidPlan)
}

async fn record_recovery_readback(
    tx: &Transaction<'_>,
    lease: &OzonLaunchLease,
    readback_json: Option<&str>,
) -> Result<(), OzonPlanStoreError> {
    let generation =
        i64::try_from(lease.generation).map_err(|_| OzonPlanStoreError::InvalidPlan)?;
    let updated = tx
        .execute(
            "UPDATE control.ozon_campaign_launch_workflows \
             SET last_readback_json=$6 \
             WHERE plan_id=$1 AND action=$2 AND generation=$3 \
               AND lease_owner_id=$4 AND lease_token=$5 \
               AND lease_expires_at>clock_timestamp()",
            &[
                &lease.plan.plan_id,
                &lease.action.as_db(),
                &generation,
                &lease.owner_id,
                &lease.lease_token,
                &readback_json,
            ],
        )
        .await
        .map_err(postgres_unavailable)?;
    require_single_update(updated)
}

async fn finish_workflow_lease(
    tx: &Transaction<'_>,
    lease: &OzonLaunchLease,
    target: OzonLaunchStatus,
    readback_json: Option<&str>,
) -> Result<(), OzonPlanStoreError> {
    let generation =
        i64::try_from(lease.generation).map_err(|_| OzonPlanStoreError::InvalidPlan)?;
    let next_action = if target == OzonLaunchStatus::Applied {
        OzonLaunchAction::ActivateCampaign
    } else {
        lease
            .action
            .next()
            .ok_or(OzonPlanStoreError::InvalidState)?
    };
    let updated = tx
        .execute(
            "UPDATE control.ozon_campaign_launch_workflows SET action=$6, \
         lease_owner_id=NULL,lease_token=NULL,lease_claimed_at=NULL, \
         lease_expires_at=NULL,write_started_at=NULL,available_at=clock_timestamp(), \
         last_completed_at=clock_timestamp(),last_error_class=NULL, \
         last_readback_json=COALESCE($7,last_readback_json) \
         WHERE plan_id=$1 AND action=$2 AND generation=$3 \
           AND lease_owner_id=$4 AND lease_token=$5 \
           AND lease_expires_at>clock_timestamp()",
            &[
                &lease.plan.plan_id,
                &lease.action.as_db(),
                &generation,
                &lease.owner_id,
                &lease.lease_token,
                &next_action.as_db(),
                &readback_json,
            ],
        )
        .await
        .map_err(postgres_unavailable)?;
    require_single_update(updated)
}

async fn insert_guard(
    tx: &Transaction<'_>,
    plan: &OzonCampaignPlan,
    campaign_id: Option<u64>,
) -> Result<(), OzonPlanStoreError> {
    let campaign_id = i64::try_from(campaign_id.ok_or(OzonPlanStoreError::InvalidPlan)?)
        .map_err(|_| OzonPlanStoreError::InvalidPlan)?;
    let sku = i64::try_from(plan.sku).map_err(|_| OzonPlanStoreError::InvalidPlan)?;
    let spend = i64::try_from(plan.manifest.spec.per_sku_spend_cap_microrubles)
        .map_err(|_| OzonPlanStoreError::InvalidPlan)?;
    tx.execute(
        "INSERT INTO control.ozon_campaign_guards( \
         plan_id,account_id,sku,campaign_id,date_from,spend_cap_microrubles, \
         target_drr_percent,status,created_at) \
         VALUES($1,$2,$3,$4,$5,$6,$7,'active',clock_timestamp()) \
         ON CONFLICT(plan_id) DO NOTHING",
        &[
            &plan.plan_id,
            &plan.account_id,
            &sku,
            &campaign_id,
            &plan.manifest.spec.from_date,
            &spend,
            &i16::from(plan.manifest.spec.target_drr_percent),
        ],
    )
    .await
    .map_err(postgres_unavailable)?;
    let stored = tx
        .query_one(
            "SELECT account_id,sku,campaign_id,date_from,spend_cap_microrubles, \
             target_drr_percent,status FROM control.ozon_campaign_guards \
             WHERE plan_id=$1",
            &[&plan.plan_id],
        )
        .await
        .map_err(postgres_unavailable)?;
    if stored.get::<_, &str>(0) != plan.account_id
        || stored.get::<_, i64>(1) != sku
        || stored.get::<_, i64>(2) != campaign_id
        || stored.get::<_, &str>(3) != plan.manifest.spec.from_date
        || stored.get::<_, i64>(4) != spend
        || stored.get::<_, i16>(5) != i16::from(plan.manifest.spec.target_drr_percent)
        || stored.get::<_, &str>(6) != "active"
    {
        return Err(OzonPlanStoreError::InvalidState);
    }
    Ok(())
}
