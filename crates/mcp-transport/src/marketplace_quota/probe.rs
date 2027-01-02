//! A provisional departure uses the ordinary hold, meter and settlement
//! boundaries. Only a response to that departure can confirm a shorter interval.

use sha2::{Digest as _, Sha256};
use std::time::Duration;
use tokio::time::timeout;
use tokio_postgres::Transaction;

use super::{OPERATION_TIMEOUT, QuotaError, QuotaKey, SharedQuota, bounded_millis, check_wait};
use crate::meter::{Charge, Reservation};

/// A single-use capability for a successful response. Dropping it leaves the
/// full provisional interval in force. It must not outlive the wire attempt.
pub struct ProbeTicket(String);

pub(super) struct Probe {
    fingerprint: [u8; 32],
    confirmed_ms: i64,
    ticket: Option<ProbeTicket>,
}

impl Probe {
    pub(super) async fn acquire(
        &mut self,
        tx: &Transaction<'_>,
        key: &QuotaKey,
        provisional_ms: i64,
    ) -> Result<(), QuotaError> {
        let row = tx
            .query_one(
                "SELECT ticket, wait_ms FROM marketplace_quota.try_probe($1, $2, $3, $4)",
                &[
                    &key.as_str(),
                    &&self.fingerprint[..],
                    &provisional_ms,
                    &self.confirmed_ms,
                ],
            )
            .await
            .map_err(|_| QuotaError::Unavailable)?;
        check_wait(row.try_get(1).map_err(|_| QuotaError::Unavailable)?)?;
        self.ticket = row
            .try_get::<_, Option<String>>(0)
            .map_err(|_| QuotaError::Unavailable)?
            .map(ProbeTicket);
        Ok(())
    }
}

impl SharedQuota {
    /// Use a shorter interval only after successful proof for this exact
    /// credential. The caller still checks its permissions on every attempt.
    pub async fn prepare_probe(
        &self,
        key: &QuotaKey,
        credential: &str,
        provisional: Duration,
        confirmed: Duration,
        charge: Charge<'_>,
    ) -> Result<Option<(Reservation, Option<ProbeTicket>)>, QuotaError> {
        let slots = [(key, provisional)];
        let Some(database) = self.database()?.filter(|db| db.supports_probes()) else {
            // Non-collector roles keep the original conservative policy.
            return Ok(self
                .prepare_metered(&slots, charge)
                .await?
                .map(|receipt| (receipt, None)));
        };
        let mut probe = Probe {
            fingerprint: Sha256::digest(credential.as_bytes()).into(),
            confirmed_ms: bounded_millis(confirmed)?,
            ticket: None,
        };
        let receipt = timeout(
            OPERATION_TIMEOUT,
            Box::pin(database.reserve(&slots, charge, Some(&mut probe))),
        )
        .await
        .map_err(|_| QuotaError::Unavailable)??;
        Ok(receipt.map(|receipt| (receipt, probe.ticket)))
    }

    /// Finalize only the current probe. A stale response never changes another
    /// departure or a provider cooldown.
    pub async fn confirm_probe(
        &self,
        key: &QuotaKey,
        ticket: ProbeTicket,
    ) -> Result<(), QuotaError> {
        let database = self.database()?.ok_or(QuotaError::Unavailable)?;
        timeout(
            OPERATION_TIMEOUT,
            Box::pin(async {
                let client = database
                    .connection()
                    .await?
                    .acquire()
                    .await
                    .map_err(|_| QuotaError::Unavailable)?;
                let row = client
                    .query_one(
                        "SELECT marketplace_quota.confirm_probe($1, $2)",
                        &[&key.as_str(), &ticket.0],
                    )
                    .await
                    .map_err(|_| QuotaError::Unavailable)?;
                drop(client);
                if row.try_get(0).map_err(|_| QuotaError::Unavailable)? {
                    Ok(())
                } else {
                    Err(QuotaError::Unavailable)
                }
            }),
        )
        .await
        .map_err(|_| QuotaError::Unavailable)?
    }
}
