//! Keep operator approval separate from the explicit launch request.

use super::{
    APPROVAL_TTL, DateTime, OzonCampaignPlan, OzonLaunchStatus, OzonPlanRepository,
    OzonPlanStoreError, PLAN_SELECT, Utc, database_now, digest_fields, expire, insert_audit,
    load_plan_for_update, plan_from_row, postgres_unavailable, provider_title_for_plan_id,
    require_active_approval, require_gates, require_policy, require_single_update,
    session_unavailable, validate_digest, validate_identity, validate_reference,
};

impl OzonPlanRepository {
    pub(in crate::control) async fn approve(
        &self,
        plan_id: &str,
        approver_id: &str,
        expected_digest: &str,
        reference: &str,
    ) -> Result<OzonCampaignPlan, OzonPlanStoreError> {
        validate_digest(plan_id)?;
        validate_digest(expected_digest)?;
        validate_identity(approver_id)?;
        validate_reference(reference)?;
        let mut client = self.client.acquire().await.map_err(session_unavailable)?;
        let tx = client.transaction().await.map_err(postgres_unavailable)?;
        let query = format!("{PLAN_SELECT} WHERE p.plan_id=$1 FOR UPDATE OF p");
        let row = tx
            .query_opt(&query, &[&plan_id])
            .await
            .map_err(postgres_unavailable)?
            .ok_or(OzonPlanStoreError::NotFound)?;
        let plan = plan_from_row(&row)?;
        if plan.plan_digest != expected_digest {
            return Err(OzonPlanStoreError::PlanChanged);
        }
        if plan.actor_id == approver_id {
            return Err(OzonPlanStoreError::InvalidState);
        }
        require_policy(
            &tx,
            i32::try_from(plan.schema_version).map_err(|_| OzonPlanStoreError::InvalidPlan)?,
            i64::try_from(plan.policy_revision).map_err(|_| OzonPlanStoreError::InvalidPlan)?,
            &plan.policy_digest,
        )
        .await?;
        let now = database_now(&tx).await?;
        if plan.expires_at <= now {
            expire(&tx, plan_id, now).await?;
            tx.commit().await.map_err(postgres_unavailable)?;
            return Err(OzonPlanStoreError::Expired);
        }
        if plan.status == OzonLaunchStatus::Approved {
            let approval = plan
                .approval
                .as_ref()
                .ok_or(OzonPlanStoreError::Unavailable)?;
            if approval.expires_at <= now {
                return Err(OzonPlanStoreError::ApprovalExpired);
            }
            return if approval.approver_id == approver_id && approval.reference == reference {
                Ok(plan)
            } else {
                Err(OzonPlanStoreError::InvalidState)
            };
        }
        if plan.status != OzonLaunchStatus::Prepared {
            return Err(OzonPlanStoreError::InvalidState);
        }
        let expires_at = std::cmp::min(plan.expires_at, now + APPROVAL_TTL);
        let approval_id = digest_fields(&[
            b"mcp-ozon/ozon-approval/v1",
            plan_id.as_bytes(),
            expected_digest.as_bytes(),
            approver_id.as_bytes(),
            reference.as_bytes(),
            &now.timestamp_micros().to_be_bytes(),
        ]);
        tx.execute("INSERT INTO control.ozon_campaign_plan_approvals(approval_id,plan_id,plan_digest,approver_id,reference,approved_at,expires_at) VALUES($1,$2,$3,$4,$5,$6,$7)", &[&approval_id,&plan_id,&expected_digest,&approver_id,&reference,&now,&expires_at]).await.map_err(postgres_unavailable)?;
        let updated = tx.execute("UPDATE control.ozon_campaign_plans SET status='approved' WHERE plan_id=$1 AND status='prepared'", &[&plan_id]).await.map_err(postgres_unavailable)?;
        require_single_update(updated)?;
        insert_audit(
            &tx,
            plan_id,
            approver_id,
            "approved",
            &serde_json::json!({"approval_id":approval_id,"plan_digest":expected_digest}),
        )
        .await?;
        tx.commit().await.map_err(postgres_unavailable)?;
        drop(client);
        self.load(plan_id).await
    }

    /// Records the explicit operator apply command without claiming a lease or
    /// touching Ozon. Approval by itself is deliberately not executable: the
    /// independent worker only sees rows with this durable request marker.
    pub(in crate::control) async fn enqueue_launch(
        &self,
        plan_id: &str,
        actor_id: &str,
        expected_digest: &str,
    ) -> Result<OzonCampaignPlan, OzonPlanStoreError> {
        validate_digest(plan_id)?;
        validate_identity(actor_id)?;
        validate_digest(expected_digest)?;
        let mut client = self.client.acquire().await.map_err(session_unavailable)?;
        let tx = client.transaction().await.map_err(postgres_unavailable)?;
        let plan = load_plan_for_update(&tx, plan_id).await?;
        if plan.actor_id != actor_id || plan.plan_digest != expected_digest {
            return Err(OzonPlanStoreError::InvalidState);
        }
        let row = tx
            .query_one(
                "SELECT requested_at,requested_by_actor_id \
                 FROM control.ozon_campaign_launch_workflows \
                 WHERE plan_id=$1 FOR UPDATE",
                &[&plan_id],
            )
            .await
            .map_err(postgres_unavailable)?;
        let requested_at: Option<DateTime<Utc>> = row.get(0);
        let requested_by: Option<String> = row.get(1);
        if requested_at.is_some() {
            if requested_by.as_deref() != Some(actor_id) {
                return Err(OzonPlanStoreError::InvalidState);
            }
            tx.commit().await.map_err(postgres_unavailable)?;
            drop(client);
            return self.load(plan_id).await;
        }
        if plan.status != OzonLaunchStatus::Approved {
            return Err(OzonPlanStoreError::InvalidState);
        }
        if plan.manifest.create_request.title != provider_title_for_plan_id(plan_id) {
            // Legacy approvals used an uncorrelated human title. They remain
            // visible for audit/status but cannot be turned into a create job.
            return Err(OzonPlanStoreError::InvalidPlan);
        }
        require_policy(
            &tx,
            i32::try_from(plan.schema_version).map_err(|_| OzonPlanStoreError::InvalidPlan)?,
            i64::try_from(plan.policy_revision).map_err(|_| OzonPlanStoreError::InvalidPlan)?,
            &plan.policy_digest,
        )
        .await?;
        require_gates(&tx, &plan.account_id, plan.sku).await?;
        require_active_approval(&tx, &plan).await?;
        let now = database_now(&tx).await?;
        let updated = tx
            .execute(
                "UPDATE control.ozon_campaign_launch_workflows \
                 SET requested_at=$2,requested_by_actor_id=$3,available_at=$2 \
                 WHERE plan_id=$1 AND requested_at IS NULL \
                   AND requested_by_actor_id IS NULL",
                &[&plan_id, &now, &actor_id],
            )
            .await
            .map_err(postgres_unavailable)?;
        require_single_update(updated)?;
        insert_audit(
            &tx,
            plan_id,
            actor_id,
            "workflow_enqueued",
            &serde_json::json!({"plan_digest":expected_digest}),
        )
        .await?;
        tx.commit().await.map_err(postgres_unavailable)?;
        drop(client);
        self.load(plan_id).await
    }
}
