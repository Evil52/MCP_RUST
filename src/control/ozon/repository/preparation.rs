//! Register policy revisions, load plans and lock a SKU for plan creation.

use super::{
    OzonCampaignLaunchManifest, OzonCampaignPlan, OzonPlanRepository, OzonPlanStoreError,
    PLAN_SELECT, PLAN_TTL, Transaction, database_now, digest_fields, insert_audit, lock_policy,
    map_plan_insert, map_policy_insert, plan_from_row, postgres_unavailable,
    provider_title_for_plan_id, require_policy, session_unavailable, validate_digest,
    validate_manifest,
};

impl OzonPlanRepository {
    pub async fn register_policy(
        &self,
        schema_version: u32,
        policy_revision: u64,
        policy_digest: &str,
    ) -> Result<(), OzonPlanStoreError> {
        validate_digest(policy_digest)?;
        let schema_version =
            i32::try_from(schema_version).map_err(|_| OzonPlanStoreError::InvalidPlan)?;
        let policy_revision =
            i64::try_from(policy_revision).map_err(|_| OzonPlanStoreError::InvalidPlan)?;
        if schema_version == 0 || policy_revision == 0 {
            return Err(OzonPlanStoreError::InvalidPlan);
        }
        let mut client = self.client.acquire().await.map_err(session_unavailable)?;
        let tx = client.transaction().await.map_err(postgres_unavailable)?;
        lock_policy(&tx).await?;
        if let Some(row) = tx
            .query_opt("SELECT schema_version,policy_revision,policy_digest FROM control.ozon_policy_revisions ORDER BY policy_revision DESC LIMIT 1", &[])
            .await
            .map_err(postgres_unavailable)?
        {
            let current_revision: i64 = row.get(1);
            if policy_revision < current_revision {
                return Err(OzonPlanStoreError::PolicyChanged);
            }
            if policy_revision == current_revision {
                return if row.get::<_, i32>(0) == schema_version && row.get::<_, &str>(2) == policy_digest {
                    tx.commit().await.map_err(postgres_unavailable)?;
                    Ok(())
                } else {
                    Err(OzonPlanStoreError::PolicyChanged)
                };
            }
        }
        if let Err(error) = tx
            .execute(
                "INSERT INTO control.ozon_policy_revisions(schema_version,policy_revision,policy_digest,registered_at) VALUES($1,$2,$3,clock_timestamp())",
                &[&schema_version, &policy_revision, &policy_digest],
            )
            .await
        {
            return Err(map_policy_insert(&error));
        }
        let committed = tx.commit().await.map_err(postgres_unavailable);
        drop(client);
        committed
    }

    pub(in crate::control) async fn create(
        &self,
        manifest: &OzonCampaignLaunchManifest,
    ) -> Result<OzonCampaignPlan, OzonPlanStoreError> {
        validate_manifest(manifest)?;
        let sku = manifest.spec.skus[0];
        let sku_i64 = i64::try_from(sku).map_err(|_| OzonPlanStoreError::InvalidPlan)?;
        let schema_version = i32::try_from(manifest.policy_schema_version)
            .map_err(|_| OzonPlanStoreError::InvalidPlan)?;
        let policy_revision =
            i64::try_from(manifest.policy_revision).map_err(|_| OzonPlanStoreError::InvalidPlan)?;
        let mut client = self.client.acquire().await.map_err(session_unavailable)?;
        let tx = client.transaction().await.map_err(postgres_unavailable)?;
        require_policy(
            &tx,
            schema_version,
            policy_revision,
            &manifest.policy_digest,
        )
        .await?;
        lock_sku(&tx, &manifest.spec.account_id, sku).await?;
        expire_stale_open_plans_for_sku(&tx, &manifest.spec.account_id, sku, &manifest.actor_id)
            .await?;
        if has_incident_or_open_plan(&tx, &manifest.spec.account_id, sku, None).await? {
            return Err(OzonPlanStoreError::SkuLocked);
        }
        let now = database_now(&tx).await?;
        let expires_at = now + PLAN_TTL;
        let plan_digest = digest_fields(&[
            b"mcp-ozon/ozon-plan/v1",
            manifest.manifest_digest.as_bytes(),
            &now.timestamp_micros().to_be_bytes(),
            &expires_at.timestamp_micros().to_be_bytes(),
        ]);
        let plan_id = digest_fields(&[b"mcp-ozon/ozon-plan-id/v1", plan_digest.as_bytes()]);
        let mut persisted_manifest = manifest.clone();
        persisted_manifest.create_request.title = provider_title_for_plan_id(&plan_id);
        if !persisted_manifest.has_exact_persisted_integrity(&plan_id) {
            return Err(OzonPlanStoreError::InvalidPlan);
        }
        let manifest_json = serde_json::to_string(&persisted_manifest)
            .map_err(|_| OzonPlanStoreError::InvalidPlan)?;
        tx.execute(
            "INSERT INTO control.ozon_campaign_plans(plan_id,plan_digest,actor_id,account_id,sku,schema_version,policy_revision,policy_digest,manifest_json,status,created_at,expires_at) VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,'prepared',$10,$11)",
            &[&plan_id,&plan_digest,&manifest.actor_id,&manifest.spec.account_id,&sku_i64,&schema_version,&policy_revision,&manifest.policy_digest,&manifest_json,&now,&expires_at],
        )
        .await
        .map_err(|error| map_plan_insert(&error))?;
        insert_audit(&tx, &plan_id, &manifest.actor_id, "prepared", &serde_json::json!({"plan_digest":plan_digest,"manifest_digest":manifest.manifest_digest})).await?;
        tx.commit().await.map_err(postgres_unavailable)?;
        drop(client);
        self.load(&plan_id).await
    }

    pub(in crate::control) async fn load(
        &self,
        plan_id: &str,
    ) -> Result<OzonCampaignPlan, OzonPlanStoreError> {
        validate_digest(plan_id)?;
        let client = self.client.acquire().await.map_err(session_unavailable)?;
        let query = format!("{PLAN_SELECT} WHERE p.plan_id=$1");
        let row = client
            .query_opt(&query, &[&plan_id])
            .await
            .map_err(postgres_unavailable)?
            .ok_or(OzonPlanStoreError::NotFound)?;
        drop(client);
        plan_from_row(&row)
    }
}

async fn lock_sku(tx: &Transaction<'_>, account: &str, sku: u64) -> Result<(), OzonPlanStoreError> {
    tx.query_one(
        "SELECT pg_advisory_xact_lock(hashtextextended($1,0))",
        &[&format!("ozon/{account}/{sku}")],
    )
    .await
    .map(|_| ())
    .map_err(|_| OzonPlanStoreError::Unavailable)
}

async fn has_incident_or_open_plan(
    tx: &Transaction<'_>,
    account: &str,
    sku: u64,
    except: Option<&str>,
) -> Result<bool, OzonPlanStoreError> {
    let sku = i64::try_from(sku).map_err(|_| OzonPlanStoreError::InvalidPlan)?;
    tx.query_one("SELECT EXISTS(SELECT 1 FROM control.ozon_campaign_plans WHERE account_id=$1 AND sku=$2 AND ($3::text IS NULL OR plan_id<>$3) AND (status IN ('prepared','approved','creating','created','adding_products','products_added','activating','ambiguous') OR (status='failed' AND campaign_id IS NOT NULL)))",&[&account,&sku,&except]).await.map(|row|row.get(0)).map_err(|_|OzonPlanStoreError::Unavailable)
}

async fn expire_stale_open_plans_for_sku(
    tx: &Transaction<'_>,
    account: &str,
    sku: u64,
    audit_actor: &str,
) -> Result<(), OzonPlanStoreError> {
    let sku = i64::try_from(sku).map_err(|_| OzonPlanStoreError::InvalidPlan)?;
    let rows = tx
        .query(
            "UPDATE control.ozon_campaign_plans plan SET status='expired', \
             finished_at=clock_timestamp() \
             WHERE plan.account_id=$1 AND plan.sku=$2 \
               AND plan.status IN ('prepared','approved') \
               AND (plan.expires_at<=clock_timestamp() OR ( \
                   plan.status='approved' AND NOT EXISTS (SELECT 1 \
                       FROM control.ozon_campaign_plan_approvals approval \
                       WHERE approval.plan_id=plan.plan_id \
                         AND approval.plan_digest=plan.plan_digest \
                         AND approval.expires_at>clock_timestamp()))) \
             RETURNING plan.plan_id",
            &[&account, &sku],
        )
        .await
        .map_err(postgres_unavailable)?;
    for row in rows {
        let plan_id: String = row.get(0);
        insert_audit(
            tx,
            &plan_id,
            audit_actor,
            "stale_plan_expired",
            &serde_json::json!({"reason":"new_plan_preflight"}),
        )
        .await?;
    }
    Ok(())
}
