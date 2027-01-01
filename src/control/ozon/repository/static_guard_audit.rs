//! Coordinate static guard writes with the account audit cursor.

use super::{
    Future, OzonPlanRepository, OzonPlanStoreError, OzonStaticGuardMutation,
    OzonStaticGuardWriteIntent, Transaction, postgres_unavailable, require_gates, require_policy,
    session_unavailable, validate_digest, validate_identity,
};

impl OzonPlanRepository {
    /// Holds the latest policy revision and three account/SKU gate rows through a local
    /// mutation marker. The caller must issue the provider request immediately after return.
    #[allow(clippy::too_many_arguments)]
    pub(in crate::control) async fn authorize_static_guard_write<F, Fut>(
        &self,
        schema_version: u32,
        policy_revision: u64,
        policy_digest: &str,
        intent: &OzonStaticGuardWriteIntent,
        worker_id: &str,
        expected_prior_event_id: Option<u64>,
        persist_marker: F,
    ) -> Result<(), OzonPlanStoreError>
    where
        F: FnOnce(u64) -> Fut,
        Fut: Future<Output = Result<(), OzonPlanStoreError>>,
    {
        validate_digest(policy_digest)?;
        validate_identity(&intent.account_id)?;
        validate_identity(worker_id)?;
        validate_digest(&intent.config_digest)?;
        let target_bid = match (intent.mutation, intent.target_bid_microrubles) {
            (OzonStaticGuardMutation::SetBid, Some(bid)) if bid > 0 => {
                Some(i64::try_from(bid).map_err(|_| OzonPlanStoreError::InvalidPlan)?)
            }
            (OzonStaticGuardMutation::Activate | OzonStaticGuardMutation::Deactivate, None) => None,
            _ => return Err(OzonPlanStoreError::InvalidPlan),
        };
        if schema_version == 0 || policy_revision == 0 || intent.sku == 0 || intent.campaign_id == 0
        {
            return Err(OzonPlanStoreError::InvalidPlan);
        }
        let schema_version =
            i32::try_from(schema_version).map_err(|_| OzonPlanStoreError::InvalidPlan)?;
        let policy_revision =
            i64::try_from(policy_revision).map_err(|_| OzonPlanStoreError::InvalidPlan)?;
        let sku = i64::try_from(intent.sku).map_err(|_| OzonPlanStoreError::InvalidPlan)?;
        let campaign_id =
            i64::try_from(intent.campaign_id).map_err(|_| OzonPlanStoreError::InvalidPlan)?;
        let mut client = self.client.acquire().await.map_err(session_unavailable)?;
        let tx = client.transaction().await.map_err(postgres_unavailable)?;
        if expected_prior_event_id.is_none() {
            return Err(OzonPlanStoreError::InvalidState);
        }
        lock_static_guard_audit_cursor(&tx, &intent.account_id, expected_prior_event_id).await?;
        require_policy(&tx, schema_version, policy_revision, policy_digest).await?;
        require_gates(&tx, &intent.account_id, intent.sku).await?;
        let audit_event_id = tx
            .query_one(
                "INSERT INTO control.ozon_static_guard_audit_events( \
             account_id,sku,campaign_id,mutation,target_bid_microrubles, \
             config_digest,schema_version,policy_revision,policy_digest, \
             worker_id,event_type,occurred_at) \
             VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10, \
                    'write_authorized',clock_timestamp()) \
             RETURNING event_id",
                &[
                    &intent.account_id,
                    &sku,
                    &campaign_id,
                    &intent.mutation.as_db(),
                    &target_bid,
                    &intent.config_digest,
                    &schema_version,
                    &policy_revision,
                    &policy_digest,
                    &worker_id,
                ],
            )
            .await
            .map_err(postgres_unavailable)?
            .get::<_, i64>(0);
        let audit_event_id =
            u64::try_from(audit_event_id).map_err(|_| OzonPlanStoreError::Unavailable)?;
        // The durable database event is staged before local persistence. If
        // staging fails, the callback is never invoked. If local persistence
        // fails, the transaction rolls back. A lost COMMIT acknowledgement is
        // conservatively represented by the already-written local marker.
        persist_marker(audit_event_id).await?;
        tx.commit().await.map_err(postgres_unavailable)?;
        drop(client);
        Ok(())
    }

    /// Creates the first account-wide audit cursor before static state may be
    /// used. The database event and the local cursor are one logical commit:
    /// either side missing on restart is an explicit fail-closed mismatch.
    #[allow(clippy::too_many_arguments)]
    pub(in crate::control) async fn initialize_static_guard_state<F, Fut>(
        &self,
        schema_version: u32,
        policy_revision: u64,
        policy_digest: &str,
        account_id: &str,
        config_digest: &str,
        worker_id: &str,
        expected_prior_event_id: Option<u64>,
        persist_cursor: F,
    ) -> Result<(), OzonPlanStoreError>
    where
        F: FnOnce(u64) -> Fut,
        Fut: Future<Output = Result<(), OzonPlanStoreError>>,
    {
        validate_digest(policy_digest)?;
        validate_identity(account_id)?;
        validate_digest(config_digest)?;
        validate_identity(worker_id)?;
        if schema_version == 0 || policy_revision == 0 {
            return Err(OzonPlanStoreError::InvalidPlan);
        }
        let schema_version =
            i32::try_from(schema_version).map_err(|_| OzonPlanStoreError::InvalidPlan)?;
        let policy_revision =
            i64::try_from(policy_revision).map_err(|_| OzonPlanStoreError::InvalidPlan)?;
        let mut client = self.client.acquire().await.map_err(session_unavailable)?;
        let tx = client.transaction().await.map_err(postgres_unavailable)?;
        lock_static_guard_audit_cursor(&tx, account_id, expected_prior_event_id).await?;
        require_policy(&tx, schema_version, policy_revision, policy_digest).await?;
        let audit_event_id = tx
            .query_one(
                "INSERT INTO control.ozon_static_guard_audit_events( \
                 account_id,sku,campaign_id,mutation,target_bid_microrubles, \
                 config_digest,schema_version,policy_revision,policy_digest, \
                 worker_id,event_type,occurred_at) \
                 VALUES($1,NULL,NULL,NULL,NULL,$2,$3,$4,$5,$6, \
                        'state_initialized',clock_timestamp()) \
                 RETURNING event_id",
                &[
                    &account_id,
                    &config_digest,
                    &schema_version,
                    &policy_revision,
                    &policy_digest,
                    &worker_id,
                ],
            )
            .await
            .map_err(postgres_unavailable)?
            .get::<_, i64>(0);
        let audit_event_id =
            u64::try_from(audit_event_id).map_err(|_| OzonPlanStoreError::Unavailable)?;
        persist_cursor(audit_event_id).await?;
        tx.commit().await.map_err(postgres_unavailable)?;
        drop(client);
        Ok(())
    }

    pub(in crate::control) async fn latest_static_guard_audit_event_id(
        &self,
        account_id: &str,
    ) -> Result<Option<u64>, OzonPlanStoreError> {
        validate_identity(account_id)?;
        let client = self.client.acquire().await.map_err(session_unavailable)?;
        let event_id = client
            .query_one(
                "SELECT max(event_id) \
                 FROM control.ozon_static_guard_audit_events \
                 WHERE account_id=$1",
                &[&account_id],
            )
            .await
            .map_err(postgres_unavailable)?
            .get::<_, Option<i64>>(0);
        drop(client);
        event_id
            .map(u64::try_from)
            .transpose()
            .map_err(|_| OzonPlanStoreError::Unavailable)
    }
}

async fn lock_static_guard_audit_cursor(
    tx: &Transaction<'_>,
    account_id: &str,
    expected_prior_event_id: Option<u64>,
) -> Result<(), OzonPlanStoreError> {
    let expected_prior_event_id = expected_prior_event_id
        .map(i64::try_from)
        .transpose()
        .map_err(|_| OzonPlanStoreError::InvalidPlan)?;
    tx.query_one(
        "SELECT pg_advisory_xact_lock( \
         hashtextextended('ozon/static-guard-audit/'||$1,0))",
        &[&account_id],
    )
    .await
    .map_err(postgres_unavailable)?;
    let actual_prior_event_id = tx
        .query_one(
            "SELECT max(event_id) FROM control.ozon_static_guard_audit_events \
             WHERE account_id=$1",
            &[&account_id],
        )
        .await
        .map_err(postgres_unavailable)?
        .get::<_, Option<i64>>(0);
    if actual_prior_event_id == expected_prior_event_id {
        Ok(())
    } else {
        Err(OzonPlanStoreError::LeaseLost)
    }
}
