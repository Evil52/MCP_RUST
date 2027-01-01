//! Reconcile abandoned writes and record ambiguous, failed or released actions.

use super::{
    OzonCampaignPlan, OzonLaunchAction, OzonLaunchClaimMode, OzonLaunchLease, OzonLaunchStatus,
    OzonPlanRepository, OzonPlanStoreError, Transaction, Value, WORKFLOW_RECOVERY_BACKOFF,
    claim_workflow_locked, database_now, insert_audit, load_plan_for_update, postgres_unavailable,
    require_lease, require_single_update, session_unavailable, validate_error_class,
    validate_identity, validate_launch_lease,
};

impl OzonPlanRepository {
    /// Claims one abandoned external-write state without ever making it
    /// executable again. Competing workers use `SKIP LOCKED`, and a strictly
    /// increasing generation fences the previous owner.
    pub(in crate::control) async fn claim_launch_recovery(
        &self,
        account_id: &str,
        worker_id: &str,
    ) -> Result<Option<OzonLaunchLease>, OzonPlanStoreError> {
        validate_identity(account_id)?;
        validate_identity(worker_id)?;
        let mut client = self.client.acquire().await.map_err(session_unavailable)?;
        let tx = client.transaction().await.map_err(postgres_unavailable)?;
        let candidate = tx
            .query_opt(
                "SELECT p.plan_id FROM control.ozon_campaign_plans p \
                 JOIN control.ozon_campaign_launch_workflows workflow \
                   ON workflow.plan_id=p.plan_id \
                 WHERE p.account_id=$1 \
                   AND p.status IN ('creating','adding_products','activating','ambiguous') \
                   AND workflow.requested_at IS NOT NULL \
                   AND workflow.available_at<=clock_timestamp() \
                   AND (workflow.lease_expires_at IS NULL \
                        OR workflow.lease_expires_at<=clock_timestamp()) \
                 ORDER BY COALESCE(workflow.lease_expires_at,p.operation_started_at),p.plan_id \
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
        if lease.mode != OzonLaunchClaimMode::Reconcile {
            return Err(OzonPlanStoreError::Unavailable);
        }
        tx.commit().await.map_err(postgres_unavailable)?;
        drop(client);
        Ok(Some(lease))
    }

    pub(in crate::control) async fn mark_launch_ambiguous(
        &self,
        lease: &OzonLaunchLease,
        error_class: &str,
        campaign_id: Option<u64>,
        readback: Option<&Value>,
    ) -> Result<OzonCampaignPlan, OzonPlanStoreError> {
        validate_launch_lease(lease)?;
        validate_error_class(error_class)?;
        let mut client = self.client.acquire().await.map_err(session_unavailable)?;
        let tx = client.transaction().await.map_err(postgres_unavailable)?;
        let plan = load_plan_for_update(&tx, &lease.plan.plan_id).await?;
        require_lease(&tx, lease).await?;
        let readback_json = readback
            .map(serde_json::to_string)
            .transpose()
            .map_err(|_| OzonPlanStoreError::InvalidPlan)?;
        let campaign_id = campaign_id
            .map(i64::try_from)
            .transpose()
            .map_err(|_| OzonPlanStoreError::InvalidPlan)?;
        if plan.status != OzonLaunchStatus::Ambiguous {
            if plan.status != lease.action.in_progress_status() {
                return Err(OzonPlanStoreError::InvalidState);
            }
            let updated = tx
                .execute(
                    "UPDATE control.ozon_campaign_plans SET status='ambiguous', \
                 campaign_id=COALESCE($2,campaign_id),last_error_class=$3, \
                 readback_json=COALESCE($4,readback_json) \
                 WHERE plan_id=$1 AND status=$5",
                    &[
                        &plan.plan_id,
                        &campaign_id,
                        &error_class,
                        &readback_json,
                        &plan.status.as_db(),
                    ],
                )
                .await
                .map_err(postgres_unavailable)?;
            require_single_update(updated)?;
        }
        close_workflow_as_ambiguous(&tx, lease, error_class, readback_json.as_deref()).await?;
        insert_audit(
            &tx,
            &plan.plan_id,
            &lease.owner_id,
            "workflow_ambiguous",
            &serde_json::json!({"action":lease.action.as_db(),"generation":lease.generation,"error_class":error_class}),
        ).await?;
        tx.commit().await.map_err(postgres_unavailable)?;
        drop(client);
        self.load(&plan.plan_id).await
    }

    /// Records an exact pre-write vendor-state conflict as terminal. Once the
    /// durable write marker exists every provider outcome is ambiguous and this
    /// path is deliberately unavailable.
    pub(in crate::control) async fn fail_launch_action(
        &self,
        lease: &OzonLaunchLease,
        error_class: &str,
        campaign_id: Option<u64>,
    ) -> Result<OzonCampaignPlan, OzonPlanStoreError> {
        validate_launch_lease(lease)?;
        if lease.mode != OzonLaunchClaimMode::Execute {
            return Err(OzonPlanStoreError::InvalidState);
        }
        validate_error_class(error_class)?;
        let mut client = self.client.acquire().await.map_err(session_unavailable)?;
        let tx = client.transaction().await.map_err(postgres_unavailable)?;
        let plan = load_plan_for_update(&tx, &lease.plan.plan_id).await?;
        require_lease(&tx, lease).await?;
        let expected_error_class = match lease.action {
            OzonLaunchAction::CreateCampaign => "ozon_create_precondition_conflict",
            OzonLaunchAction::AddProducts => "ozon_products_precondition_conflict",
            OzonLaunchAction::ActivateCampaign => "ozon_activate_precondition_conflict",
        };
        if plan.status != lease.action.stable_status()
            || error_class != expected_error_class
            || campaign_id != plan.campaign_id
        {
            return Err(OzonPlanStoreError::InvalidState);
        }
        let campaign_id = campaign_id
            .map(i64::try_from)
            .transpose()
            .map_err(|_| OzonPlanStoreError::InvalidPlan)?;
        let updated = tx
            .execute(
                "UPDATE control.ozon_campaign_plans SET status='failed', \
             campaign_id=COALESCE($2,campaign_id),last_error_class=$3 \
             WHERE plan_id=$1 AND status=$4",
                &[
                    &plan.plan_id,
                    &campaign_id,
                    &error_class,
                    &plan.status.as_db(),
                ],
            )
            .await
            .map_err(postgres_unavailable)?;
        require_single_update(updated)?;
        close_workflow_as_ambiguous(&tx, lease, error_class, None).await?;
        insert_audit(&tx,&plan.plan_id,&lease.owner_id,"workflow_failed",
            &serde_json::json!({"action":lease.action.as_db(),"generation":lease.generation,"error_class":error_class})).await?;
        tx.commit().await.map_err(postgres_unavailable)?;
        drop(client);
        self.load(&plan.plan_id).await
    }

    /// Relinquishes a lease before its write boundary. The database refuses
    /// release after a write marker; that lease must expire or be reconciled,
    /// preserving the durable evidence that forbids another marketplace write.
    pub(in crate::control) async fn release_launch_lease(
        &self,
        lease: &OzonLaunchLease,
        error_class: &str,
    ) -> Result<(), OzonPlanStoreError> {
        validate_launch_lease(lease)?;
        validate_error_class(error_class)?;
        let mut client = self.client.acquire().await.map_err(session_unavailable)?;
        let tx = client.transaction().await.map_err(postgres_unavailable)?;
        let generation =
            i64::try_from(lease.generation).map_err(|_| OzonPlanStoreError::InvalidPlan)?;
        let updated = tx
            .execute(
                "UPDATE control.ozon_campaign_launch_workflows SET \
             lease_owner_id=NULL,lease_token=NULL,lease_claimed_at=NULL, \
             lease_expires_at=NULL,write_started_at=NULL, \
             last_error_class=$5, \
             available_at=clock_timestamp()+interval '2 minutes' \
             WHERE plan_id=$1 AND generation=$2 AND lease_owner_id=$3 \
               AND lease_token=$4 AND lease_expires_at>clock_timestamp()",
                &[
                    &lease.plan.plan_id,
                    &generation,
                    &lease.owner_id,
                    &lease.lease_token,
                    &error_class,
                ],
            )
            .await
            .map_err(postgres_unavailable)?;
        require_single_update(updated)?;
        insert_audit(
            &tx,
            &lease.plan.plan_id,
            &lease.owner_id,
            "workflow_not_started",
            &serde_json::json!({
                "action": lease.action.as_db(),
                "generation": lease.generation,
                "error_class": error_class,
            }),
        )
        .await?;
        tx.commit().await.map_err(postgres_unavailable)?;
        drop(client);
        Ok(())
    }
}

async fn close_workflow_as_ambiguous(
    tx: &Transaction<'_>,
    lease: &OzonLaunchLease,
    error_class: &str,
    readback_json: Option<&str>,
) -> Result<(), OzonPlanStoreError> {
    let generation =
        i64::try_from(lease.generation).map_err(|_| OzonPlanStoreError::InvalidPlan)?;
    let available_at = database_now(tx).await? + WORKFLOW_RECOVERY_BACKOFF;
    let updated = tx
        .execute(
            "UPDATE control.ozon_campaign_launch_workflows SET \
         lease_owner_id=NULL,lease_token=NULL,lease_claimed_at=NULL, \
         lease_expires_at=NULL,write_started_at=NULL,available_at=$6, \
         last_error_class=$7,last_readback_json=COALESCE($8,last_readback_json) \
         WHERE plan_id=$1 AND action=$2 AND generation=$3 \
           AND lease_owner_id=$4 AND lease_token=$5 \
           AND lease_expires_at>clock_timestamp()",
            &[
                &lease.plan.plan_id,
                &lease.action.as_db(),
                &generation,
                &lease.owner_id,
                &lease.lease_token,
                &available_at,
                &error_class,
                &readback_json,
            ],
        )
        .await
        .map_err(postgres_unavailable)?;
    require_single_update(updated)
}
