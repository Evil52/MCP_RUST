//! PostgreSQL storage for Ozon campaign plans. Each operation owns its transaction.
//! The repository shares the client, lease checks and plan decoding across
//! preparation, approval, execution, recovery and the two guard workflows.

mod approval;
mod completion;
mod execution;
mod guard_stop;
mod preparation;
mod recovery;
mod static_guard_audit;

use std::{future::Future, sync::Arc};

use chrono::{DateTime, Duration, Utc};
use serde_json::Value;
use sha2::{Digest, Sha256};
use tokio_postgres::{Config, Row, Transaction, error::SqlState};

use crate::postgres::SupervisedClient;

use super::{
    OzonCampaignLaunchManifest,
    model::{
        OzonCampaignGuard, OzonCampaignGuardStatus, OzonCampaignPlan, OzonGuardStopLease,
        OzonGuardStopReadback, OzonLaunchAction, OzonLaunchClaimMode, OzonLaunchLease,
        OzonLaunchStatus, OzonPlanApproval, OzonPlanStoreError, OzonStaticGuardMutation,
        OzonStaticGuardWriteIntent,
    },
    plan::provider_title_for_plan_id,
};

const COMPONENT: &str = "mcp-ozon-control-ozon-writer";
const PLAN_TTL: Duration = Duration::minutes(15);
const APPROVAL_TTL: Duration = Duration::minutes(3);
pub(super) const WORKFLOW_LEASE_TTL: Duration = Duration::minutes(5);
const WORKFLOW_RECOVERY_BACKOFF: Duration = Duration::minutes(2);
pub(super) const GUARD_STOP_LEASE_TTL: Duration = Duration::minutes(5);
const VERIFY_RUNTIME_CONTRACT_SQL: &str = include_str!("verify_runtime_contract.sql");
const PLAN_SELECT: &str = "SELECT p.plan_id,p.plan_digest,p.actor_id,p.account_id,p.sku,\
 p.schema_version,p.policy_revision,p.policy_digest,p.manifest_json,p.status,\
 p.campaign_id,p.created_at,p.expires_at,p.operation_started_at,p.finished_at,\
 p.last_error_class,p.readback_json,a.approval_id,a.approver_id,a.reference,\
 a.approved_at,a.expires_at,workflow.requested_at,workflow.action,workflow.generation,\
 workflow.lease_expires_at,workflow.write_started_at \
 FROM control.ozon_campaign_plans p LEFT JOIN \
 control.ozon_campaign_plan_approvals a ON a.plan_id=p.plan_id JOIN \
 control.ozon_campaign_launch_workflows workflow ON workflow.plan_id=p.plan_id";

// Persistence errors never cross the Control boundary with SQL, credentials,
// or server diagnostics. Domain validation and uniqueness keep their separate
// InvalidPlan/SkuLocked classification at the call sites.
fn postgres_unavailable(_: tokio_postgres::Error) -> OzonPlanStoreError {
    OzonPlanStoreError::Unavailable
}

const fn session_unavailable(_: crate::postgres::PostgresUnavailable) -> OzonPlanStoreError {
    OzonPlanStoreError::Unavailable
}

/// A fenced transition must update exactly its one expected row. SQL errors
/// and the separate `LeaseLost` boundary retain their own classifications.
const fn require_single_update(updated: u64) -> Result<(), OzonPlanStoreError> {
    if updated == 1 {
        Ok(())
    } else {
        Err(OzonPlanStoreError::InvalidState)
    }
}

#[cfg(test)]
mod authorization_boundary_tests;
#[cfg(test)]
mod completion_tests;
#[cfg(test)]
mod expiry_boundary_tests;
#[cfg(test)]
mod guard_boundary_tests;
#[cfg(test)]
mod launch_boundary_tests;
#[cfg(test)]
mod policy_approval_tests;
#[cfg(test)]
mod release_tests;

#[derive(Clone)]
pub struct OzonPlanRepository {
    client: Arc<SupervisedClient>,
}

impl OzonPlanRepository {
    pub async fn connect(config: &Config) -> Result<Self, OzonPlanStoreError> {
        let client = SupervisedClient::connect(config, COMPONENT)
            .await
            .map_err(session_unavailable)?;
        Ok(Self {
            client: Arc::new(client),
        })
    }

    pub async fn probe(&self) -> Result<(), OzonPlanStoreError> {
        self.verify_runtime_contract().await
    }

    pub async fn verify_runtime_contract(&self) -> Result<(), OzonPlanStoreError> {
        self.client
            .verify_session_bounds()
            .await
            .map_err(session_unavailable)?;
        let client = self.client.acquire().await.map_err(session_unavailable)?;
        let row = client
            .query_one(VERIFY_RUNTIME_CONTRACT_SQL, &[])
            .await
            .map_err(postgres_unavailable)?;
        drop(client);
        row.get::<_, bool>(0)
            .then_some(())
            .ok_or(OzonPlanStoreError::Unavailable)
    }
}

async fn load_plan_for_update(
    tx: &Transaction<'_>,
    plan_id: &str,
) -> Result<OzonCampaignPlan, OzonPlanStoreError> {
    let query = format!("{PLAN_SELECT} WHERE p.plan_id=$1 FOR UPDATE OF p");
    let row = tx
        .query_opt(&query, &[&plan_id])
        .await
        .map_err(postgres_unavailable)?
        .ok_or(OzonPlanStoreError::NotFound)?;
    plan_from_row(&row)
}

async fn claim_workflow_locked(
    tx: &Transaction<'_>,
    plan: OzonCampaignPlan,
    worker_id: &str,
    respect_retry_delay: bool,
) -> Result<OzonLaunchLease, OzonPlanStoreError> {
    if !plan.status.is_durable_workflow_pending() {
        return Err(OzonPlanStoreError::InvalidState);
    }
    let row = tx
        .query_one(
            "SELECT action,generation,lease_expires_at,available_at,requested_at \
             FROM control.ozon_campaign_launch_workflows \
             WHERE plan_id=$1 FOR UPDATE",
            &[&plan.plan_id],
        )
        .await
        .map_err(postgres_unavailable)?;
    let action = OzonLaunchAction::from_db(row.get(0))?;
    let current_generation: i64 = row.get(1);
    let lease_expires_at: Option<DateTime<Utc>> = row.get(2);
    let available_at: DateTime<Utc> = row.get(3);
    let requested_at: Option<DateTime<Utc>> = row.get(4);
    let now = database_now(tx).await?;
    if requested_at.is_none()
        || lease_expires_at.is_some_and(|expires_at| expires_at > now)
        || (respect_retry_delay && available_at > now)
    {
        return Err(OzonPlanStoreError::InvalidState);
    }
    let mode = workflow_claim_mode(plan.status, action)?;
    if mode == OzonLaunchClaimMode::Execute {
        require_policy(
            tx,
            i32::try_from(plan.schema_version).map_err(|_| OzonPlanStoreError::InvalidPlan)?,
            i64::try_from(plan.policy_revision).map_err(|_| OzonPlanStoreError::InvalidPlan)?,
            &plan.policy_digest,
        )
        .await?;
        require_gates(tx, &plan.account_id, plan.sku).await?;
        if action == OzonLaunchAction::CreateCampaign {
            require_active_approval(tx, &plan).await?;
        } else {
            require_matching_approval(tx, &plan).await?;
        }
        if action == OzonLaunchAction::CreateCampaign {
            let sku = i64::try_from(plan.sku).map_err(|_| OzonPlanStoreError::InvalidPlan)?;
            tx.execute(
                "INSERT INTO control.ozon_campaign_action_reservations( \
                 plan_id,account_id,sku,reserved_at) \
                 VALUES($1,$2,$3,clock_timestamp()) ON CONFLICT(plan_id) DO NOTHING",
                &[&plan.plan_id, &plan.account_id, &sku],
            )
            .await
            .map_err(postgres_unavailable)?;
            let reservation_matches: bool = tx
                .query_one(
                    "SELECT EXISTS(SELECT 1 FROM control.ozon_campaign_action_reservations \
                     WHERE plan_id=$1 AND account_id=$2 AND sku=$3)",
                    &[&plan.plan_id, &plan.account_id, &sku],
                )
                .await
                .map_err(postgres_unavailable)?
                .get(0);
            if !reservation_matches {
                return Err(OzonPlanStoreError::InvalidState);
            }
        }
    }
    let generation = current_generation
        .checked_add(1)
        .ok_or(OzonPlanStoreError::InvalidState)?;
    let lease_expires_at = now + WORKFLOW_LEASE_TTL;
    let lease_token = digest_fields(&[
        b"mcp-ozon/launch-lease/v1",
        plan.plan_id.as_bytes(),
        worker_id.as_bytes(),
        &generation.to_be_bytes(),
        &now.timestamp_micros().to_be_bytes(),
    ]);
    let updated = tx
        .execute(
            "UPDATE control.ozon_campaign_launch_workflows SET \
             generation=$2,lease_owner_id=$3,lease_token=$4, \
             lease_claimed_at=$5,lease_expires_at=$6,write_started_at=NULL \
             WHERE plan_id=$1 AND generation=$7 \
               AND (lease_expires_at IS NULL OR lease_expires_at<=$5)",
            &[
                &plan.plan_id,
                &generation,
                &worker_id,
                &lease_token,
                &now,
                &lease_expires_at,
                &current_generation,
            ],
        )
        .await
        .map_err(postgres_unavailable)?;
    require_single_update(updated)?;
    insert_audit(
        tx,
        &plan.plan_id,
        worker_id,
        match mode {
            OzonLaunchClaimMode::Execute => "workflow_execute_claimed",
            OzonLaunchClaimMode::Reconcile => "workflow_reconcile_claimed",
        },
        &serde_json::json!({"action":action.as_db(),"generation":generation}),
    )
    .await?;
    Ok(OzonLaunchLease {
        plan,
        action,
        mode,
        generation: u64::try_from(generation).map_err(|_| OzonPlanStoreError::Unavailable)?,
        owner_id: worker_id.to_owned(),
        lease_token,
    })
}

fn workflow_claim_mode(
    status: OzonLaunchStatus,
    action: OzonLaunchAction,
) -> Result<OzonLaunchClaimMode, OzonPlanStoreError> {
    if status == action.stable_status() {
        Ok(OzonLaunchClaimMode::Execute)
    } else if status == action.in_progress_status() || status == OzonLaunchStatus::Ambiguous {
        Ok(OzonLaunchClaimMode::Reconcile)
    } else {
        Err(OzonPlanStoreError::Unavailable)
    }
}

async fn require_active_approval(
    tx: &Transaction<'_>,
    plan: &OzonCampaignPlan,
) -> Result<(), OzonPlanStoreError> {
    let active: bool = tx
        .query_one(
            "SELECT EXISTS(SELECT 1 FROM control.ozon_campaign_plan_approvals \
             WHERE plan_id=$1 AND plan_digest=$2 \
               AND expires_at>clock_timestamp())",
            &[&plan.plan_id, &plan.plan_digest],
        )
        .await
        .map_err(postgres_unavailable)?
        .get(0);
    active
        .then_some(())
        .ok_or(OzonPlanStoreError::ApprovalExpired)
}

async fn require_matching_approval(
    tx: &Transaction<'_>,
    plan: &OzonCampaignPlan,
) -> Result<(), OzonPlanStoreError> {
    let matching: bool = tx
        .query_one(
            "SELECT EXISTS(SELECT 1 FROM control.ozon_campaign_plan_approvals \
             WHERE plan_id=$1 AND plan_digest=$2)",
            &[&plan.plan_id, &plan.plan_digest],
        )
        .await
        .map_err(postgres_unavailable)?
        .get(0);
    matching
        .then_some(())
        .ok_or(OzonPlanStoreError::InvalidState)
}

fn validate_launch_lease(lease: &OzonLaunchLease) -> Result<(), OzonPlanStoreError> {
    validate_digest(&lease.plan.plan_id)?;
    validate_identity(&lease.owner_id)?;
    validate_digest(&lease.lease_token)?;
    if lease.generation == 0 {
        return Err(OzonPlanStoreError::InvalidPlan);
    }
    Ok(())
}

async fn require_lease(
    tx: &Transaction<'_>,
    lease: &OzonLaunchLease,
) -> Result<(), OzonPlanStoreError> {
    let generation =
        i64::try_from(lease.generation).map_err(|_| OzonPlanStoreError::InvalidPlan)?;
    let active: bool = tx
        .query_one(
            "SELECT EXISTS(SELECT 1 FROM control.ozon_campaign_launch_workflows \
             WHERE plan_id=$1 AND action=$2 AND generation=$3 \
               AND lease_owner_id=$4 AND lease_token=$5 \
               AND lease_expires_at>clock_timestamp())",
            &[
                &lease.plan.plan_id,
                &lease.action.as_db(),
                &generation,
                &lease.owner_id,
                &lease.lease_token,
            ],
        )
        .await
        .map_err(postgres_unavailable)?
        .get(0);
    active.then_some(()).ok_or(OzonPlanStoreError::InvalidState)
}

pub(super) fn create_identity_preflight_digest_for(plan: &OzonCampaignPlan) -> String {
    digest_fields(&[
        b"mcp-ozon/create-identity-preflight/v1",
        plan.plan_digest.as_bytes(),
        plan.account_id.as_bytes(),
        plan.manifest.create_request.title.as_bytes(),
    ])
}

fn exact_running_readback(readback: &Value, campaign_id: u64, plan: &OzonCampaignPlan) -> bool {
    json_u64(readback.get("campaign_id")) == Some(campaign_id)
        && json_u64(readback.get("sku")) == Some(plan.sku)
        && json_u64(readback.get("bid_microrubles"))
            == Some(plan.manifest.spec.initial_cpc_bid_microrubles)
        && readback.get("title").and_then(Value::as_str)
            == Some(plan.manifest.create_request.title.as_str())
        && readback.get("state").and_then(Value::as_str) == Some("CAMPAIGN_STATE_RUNNING")
}

fn json_u64(value: Option<&Value>) -> Option<u64> {
    let value = value?;
    if let Some(number) = value.as_u64() {
        return Some(number);
    }
    let text = value.as_str()?;
    let parsed = text.parse::<u64>().ok()?;
    (parsed.to_string() == text).then_some(parsed)
}

fn plan_from_row(row: &Row) -> Result<OzonCampaignPlan, OzonPlanStoreError> {
    let manifest: OzonCampaignLaunchManifest =
        serde_json::from_str(row.get::<_, &str>(8)).map_err(|_| OzonPlanStoreError::Unavailable)?;
    let plan_id: &str = row.get(0);
    let plan_digest: &str = row.get(1);
    let created_at: DateTime<Utc> = row.get(11);
    let expires_at: DateTime<Utc> = row.get(12);
    let expected_plan_digest = digest_fields(&[
        b"mcp-ozon/ozon-plan/v1",
        manifest.manifest_digest.as_bytes(),
        &created_at.timestamp_micros().to_be_bytes(),
        &expires_at.timestamp_micros().to_be_bytes(),
    ]);
    let expected_plan_id = digest_fields(&[b"mcp-ozon/ozon-plan-id/v1", plan_digest.as_bytes()]);
    let uses_provider_identity =
        manifest.create_request.title == provider_title_for_plan_id(plan_id);
    if !manifest.has_exact_persisted_integrity(plan_id)
        || (uses_provider_identity && plan_digest != expected_plan_digest)
        || plan_id != expected_plan_id
    {
        return Err(OzonPlanStoreError::Unavailable);
    }
    let readback = row
        .get::<_, Option<String>>(16)
        .map(|value| serde_json::from_str(&value))
        .transpose()
        .map_err(|_| OzonPlanStoreError::Unavailable)?;
    let approval_id: Option<String> = row.get(17);
    let approval = approval_id.map(|approval_id| OzonPlanApproval {
        approval_id,
        approver_id: row.get(18),
        reference: row.get(19),
        approved_at: row.get(20),
        expires_at: row.get(21),
    });
    Ok(OzonCampaignPlan {
        plan_id: row.get(0),
        plan_digest: row.get(1),
        actor_id: row.get(2),
        account_id: row.get(3),
        sku: u64::try_from(row.get::<_, i64>(4)).map_err(|_| OzonPlanStoreError::Unavailable)?,
        schema_version: u32::try_from(row.get::<_, i32>(5))
            .map_err(|_| OzonPlanStoreError::Unavailable)?,
        policy_revision: u64::try_from(row.get::<_, i64>(6))
            .map_err(|_| OzonPlanStoreError::Unavailable)?,
        policy_digest: row.get(7),
        manifest,
        status: OzonLaunchStatus::from_db(row.get(9))?,
        campaign_id: row
            .get::<_, Option<i64>>(10)
            .map(u64::try_from)
            .transpose()
            .map_err(|_| OzonPlanStoreError::Unavailable)?,
        created_at: row.get(11),
        expires_at: row.get(12),
        operation_started_at: row.get(13),
        finished_at: row.get(14),
        last_error_class: row.get(15),
        readback,
        approval,
        execution_requested_at: row.get(22),
        current_action: OzonLaunchAction::from_db(row.get(23))?,
        workflow_generation: u64::try_from(row.get::<_, i64>(24))
            .map_err(|_| OzonPlanStoreError::Unavailable)?,
        workflow_lease_expires_at: row.get(25),
        workflow_write_started_at: row.get(26),
    })
}

pub(super) fn validate_manifest(
    manifest: &OzonCampaignLaunchManifest,
) -> Result<(), OzonPlanStoreError> {
    validate_identity(&manifest.actor_id)?;
    validate_identity(&manifest.spec.account_id)?;
    validate_digest(&manifest.manifest_digest)?;
    validate_digest(&manifest.policy_digest)?;
    if manifest.spec.skus.len() != 1
        || manifest.spec.skus[0] == 0
        || manifest.policy_schema_version == 0
        || manifest.policy_revision == 0
        || !manifest.has_exact_integrity()
    {
        return Err(OzonPlanStoreError::InvalidPlan);
    }
    Ok(())
}

pub(super) fn validate_digest(value: &str) -> Result<(), OzonPlanStoreError> {
    if value.len() == 64
        && value
            .bytes()
            .all(|b| b.is_ascii_digit() || matches!(b, b'a'..=b'f'))
    {
        Ok(())
    } else {
        Err(OzonPlanStoreError::InvalidPlan)
    }
}

pub(super) fn validate_identity(value: &str) -> Result<(), OzonPlanStoreError> {
    if !value.is_empty()
        && value.len() <= 128
        && value
            .bytes()
            .all(|b| matches!(b,b'A'..=b'Z'|b'a'..=b'z'|b'0'..=b'9'|b'_'|b'-'|b'.'))
    {
        Ok(())
    } else {
        Err(OzonPlanStoreError::InvalidPlan)
    }
}

pub(super) fn validate_reference(value: &str) -> Result<(), OzonPlanStoreError> {
    if !value.is_empty()
        && value.len() <= 128
        && value
            .bytes()
            .all(|b| matches!(b,b'A'..=b'Z'|b'a'..=b'z'|b'0'..=b'9'|b'_'|b'-'|b'.'|b':'|b'/'))
    {
        Ok(())
    } else {
        Err(OzonPlanStoreError::InvalidPlan)
    }
}

pub(super) fn validate_error_class(value: &str) -> Result<(), OzonPlanStoreError> {
    if !value.is_empty()
        && value.len() <= 64
        && value
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_')
    {
        Ok(())
    } else {
        Err(OzonPlanStoreError::InvalidPlan)
    }
}

pub(super) fn digest_fields(fields: &[&[u8]]) -> String {
    let mut hash = Sha256::new();
    for field in fields {
        hash.update((field.len() as u64).to_be_bytes());
        hash.update(field);
    }
    hash.finalize()
        .iter()
        .fold(String::with_capacity(64), |mut out, b| {
            use std::fmt::Write as _;
            write!(out, "{b:02x}").expect("String write");
            out
        })
}

async fn database_now(tx: &Transaction<'_>) -> Result<DateTime<Utc>, OzonPlanStoreError> {
    tx.query_one("SELECT clock_timestamp()", &[])
        .await
        .map(|row| row.get(0))
        .map_err(|_| OzonPlanStoreError::Unavailable)
}

async fn lock_policy(tx: &Transaction<'_>) -> Result<(), OzonPlanStoreError> {
    tx.query_one(
        "SELECT pg_advisory_xact_lock(hashtextextended('ozon/policy-revision',0))",
        &[],
    )
    .await
    .map(|_| ())
    .map_err(|_| OzonPlanStoreError::Unavailable)
}

async fn require_policy(
    tx: &Transaction<'_>,
    schema: i32,
    revision: i64,
    digest: &str,
) -> Result<(), OzonPlanStoreError> {
    lock_policy(tx).await?;
    let row=tx.query_opt("SELECT schema_version,policy_revision,policy_digest FROM control.ozon_policy_revisions ORDER BY policy_revision DESC LIMIT 1",&[]).await.map_err(|_|OzonPlanStoreError::Unavailable)?.ok_or(OzonPlanStoreError::PolicyChanged)?;
    if row.get::<_, i32>(0) == schema
        && row.get::<_, i64>(1) == revision
        && row.get::<_, &str>(2) == digest
    {
        Ok(())
    } else {
        Err(OzonPlanStoreError::PolicyChanged)
    }
}

async fn require_gates(
    tx: &Transaction<'_>,
    account: &str,
    sku: u64,
) -> Result<(), OzonPlanStoreError> {
    let sku = i64::try_from(sku).map_err(|_| OzonPlanStoreError::InvalidPlan)?;
    let active = tx
        .query_one(
            "SELECT control.ozon_runtime_gates_active_locked($1,$2)",
            &[&account, &sku],
        )
        .await
        .map_err(postgres_unavailable)?;
    if active.get::<_, bool>(0) {
        Ok(())
    } else {
        Err(OzonPlanStoreError::RuntimeDisabled)
    }
}

async fn expire(
    tx: &Transaction<'_>,
    plan_id: &str,
    now: DateTime<Utc>,
) -> Result<(), OzonPlanStoreError> {
    tx.execute("UPDATE control.ozon_campaign_plans SET status='expired',finished_at=$2 WHERE plan_id=$1 AND status IN ('prepared','approved')",&[&plan_id,&now]).await.map(|_|()).map_err(|_|OzonPlanStoreError::Unavailable)
}

async fn insert_audit(
    tx: &Transaction<'_>,
    plan_id: &str,
    actor: &str,
    event: &str,
    payload: &Value,
) -> Result<(), OzonPlanStoreError> {
    let payload = serde_json::to_string(payload).map_err(|_| OzonPlanStoreError::InvalidPlan)?;
    tx.execute("INSERT INTO control.ozon_campaign_audit_events(plan_id,actor_id,event_type,payload_json,created_at) VALUES($1,$2,$3,$4,clock_timestamp())",&[&plan_id,&actor,&event,&payload]).await.map(|_|()).map_err(|_|OzonPlanStoreError::Unavailable)
}

pub(super) fn map_policy_insert(error: &tokio_postgres::Error) -> OzonPlanStoreError {
    if error
        .as_db_error()
        .is_some_and(|db| db.code() == &SqlState::UNIQUE_VIOLATION)
    {
        OzonPlanStoreError::PolicyChanged
    } else {
        OzonPlanStoreError::Unavailable
    }
}
pub(super) fn map_plan_insert(error: &tokio_postgres::Error) -> OzonPlanStoreError {
    if error
        .as_db_error()
        .is_some_and(|db| db.code() == &SqlState::UNIQUE_VIOLATION)
    {
        OzonPlanStoreError::SkuLocked
    } else {
        OzonPlanStoreError::Unavailable
    }
}

#[cfg(test)]
mod lease_budget_tests;

#[cfg(test)]
mod readiness_tests;
