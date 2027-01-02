//! Two short transactions bracket the only blocking operation. A ticket is
//! neither a departure nor permission to send. Only final acquisition counts.
use super::probe::Probe;
use super::{DatabaseQuota, QuotaError, QuotaKey, acquire_slot, bounded_millis};
use crate::meter::{Charge, Reservation};
use std::time::Duration;
use tokio_postgres::Transaction;

struct Hold<'a> {
    key: &'a QuotaKey,
    ticket: String,
}

#[derive(Debug)]
enum SettlementError {
    Refused(QuotaError),
    UnconfirmedCommit,
}

// Before the outer COMMIT, dropping the transaction can only roll it back.
// The commit call itself is the sole boundary with an uncertain outcome.
impl From<QuotaError> for SettlementError {
    fn from(error: QuotaError) -> Self {
        Self::Refused(error)
    }
}

impl DatabaseQuota {
    pub(super) async fn reserve(
        &self,
        slots: &[(&QuotaKey, Duration)],
        charge: Charge<'_>,
        probe: Option<&mut Probe>,
    ) -> Result<Option<Reservation>, QuotaError> {
        for &(_, interval) in slots {
            bounded_millis(interval)?;
        }
        let Some(job) = charge.writer().await else {
            self.acquire_all(slots, probe).await?;
            return Ok(Some(Reservation::unmetered()));
        };
        let holds = self.hold(slots).await?;
        // No connection, row lock or transaction crosses the local write.
        let receipt = job.persist().await;
        // An unknown commit outcome retains the charge. Reversal requires a
        // definite refusal and runs only after dropping the database session.
        match self.settle(&holds, slots, receipt.is_some(), probe).await {
            Ok(()) => Ok(receipt),
            Err(SettlementError::UnconfirmedCommit) => Err(QuotaError::Unavailable),
            Err(SettlementError::Refused(error)) => {
                if let Some(reservation) = receipt
                    && !reservation.cancel_before_send().await
                {
                    return Err(QuotaError::Unavailable);
                }
                Err(error)
            }
        }
    }

    async fn acquire_all(
        &self,
        slots: &[(&QuotaKey, Duration)],
        probe: Option<&mut Probe>,
    ) -> Result<(), QuotaError> {
        let mut client = self
            .connection()
            .await?
            .acquire()
            .await
            .map_err(|_| QuotaError::Unavailable)?;
        let tx = client
            .transaction()
            .await
            .map_err(|_| QuotaError::Unavailable)?;
        acquire_slots(&tx, slots, probe).await?;
        tx.commit().await.map_err(|_| QuotaError::Unavailable)?;
        drop(client);
        Ok(())
    }

    async fn hold<'a>(
        &self,
        slots: &[(&'a QuotaKey, Duration)],
    ) -> Result<Vec<Hold<'a>>, QuotaError> {
        let mut client = self
            .connection()
            .await?
            .acquire()
            .await
            .map_err(|_| QuotaError::Unavailable)?;
        let tx = client
            .transaction()
            .await
            .map_err(|_| QuotaError::Unavailable)?;
        let mut holds = Vec::with_capacity(slots.len());
        for &(key, _) in slots {
            let row = tx
                .query_one(
                    "SELECT ticket, wait_ms FROM marketplace_quota.try_hold($1)",
                    &[&key.as_str()],
                )
                .await
                .map_err(|_| QuotaError::Unavailable)?;
            let wait: i64 = row.try_get(1).map_err(|_| QuotaError::Unavailable)?;
            super::check_wait(wait)?;
            let ticket = row.try_get(0).map_err(|_| QuotaError::Unavailable)?;
            holds.push(Hold { key, ticket });
        }
        tx.commit().await.map_err(|_| QuotaError::Unavailable)?;
        drop(client);
        Ok(holds)
    }

    async fn settle(
        &self,
        holds: &[Hold<'_>],
        slots: &[(&QuotaKey, Duration)],
        charged: bool,
        probe: Option<&mut Probe>,
    ) -> Result<(), SettlementError> {
        let mut client = self
            .connection()
            .await?
            .acquire()
            .await
            .map_err(|_| QuotaError::Unavailable)?;
        let mut tx = client
            .transaction()
            .await
            .map_err(|_| QuotaError::Unavailable)?;
        let mut owned = true;
        for hold in holds {
            let row = tx
                .query_one(
                    "SELECT marketplace_quota.release_hold($1, $2)",
                    &[&hold.key.as_str(), &hold.ticket],
                )
                .await
                .map_err(|_| QuotaError::Unavailable)?;
            owned &= row
                .try_get::<_, bool>(0)
                .map_err(|_| QuotaError::Unavailable)?;
        }
        let decision = if !owned {
            Err(SettlementError::Refused(QuotaError::Unavailable))
        } else if charged {
            // Keep the releases on conflict but roll back ALL tentative
            // departures, including narrower buckets already acquired.
            let savepoint = tx
                .transaction()
                .await
                .map_err(|_| QuotaError::Unavailable)?;
            match acquire_slots(&savepoint, slots, probe).await {
                Ok(()) => {
                    savepoint
                        .commit()
                        .await
                        .map_err(|_| QuotaError::Unavailable)?;
                    Ok(())
                }
                Err(error @ QuotaError::Limited { .. }) => {
                    savepoint
                        .rollback()
                        .await
                        .map_err(|_| QuotaError::Unavailable)?;
                    Err(SettlementError::Refused(error))
                }
                Err(error) => return Err(error.into()),
            }
        } else {
            Ok(())
        };
        tx.commit()
            .await
            .map_err(|_| SettlementError::UnconfirmedCommit)?;
        drop(client);
        decision
    }
}

async fn acquire_slots(
    tx: &Transaction<'_>,
    slots: &[(&QuotaKey, Duration)],
    probe: Option<&mut Probe>,
) -> Result<(), QuotaError> {
    if let Some(probe) = probe {
        let [(key, interval)] = slots else {
            return Err(QuotaError::Unavailable);
        };
        return probe.acquire(tx, key, bounded_millis(*interval)?).await;
    }
    for &(key, interval) in slots {
        acquire_slot(tx, key, bounded_millis(interval)?).await?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::marketplace_quota::SharedQuota;

    #[tokio::test]
    #[ignore = "requires the isolated reporting PostgreSQL fixture"]
    async fn late_seller_cooldown_rolls_back_the_scoped_deadline_and_releases_the_scoped_hold() {
        let url = std::env::var("POSITION_REPOSITORY_TEST_COLLECTOR_URL").unwrap();
        let quota = SharedQuota::from_database_url(&url);
        let sibling = SharedQuota::from_database_url(&url);
        let database = quota.database().unwrap().unwrap();
        let general = QuotaKey::ozon_seller("late-multi", "api").unwrap();
        let scoped = QuotaKey::ozon_seller("late-multi", "analytics").unwrap();
        let interval = Duration::from_secs(60);
        let slots = [(&scoped, interval), (&general, interval)];
        let holds = database.hold(&slots).await.unwrap();
        sibling.defer(&general, interval).await.unwrap();
        assert!(matches!(
            database.settle(&holds, &slots, true, None).await,
            Err(SettlementError::Refused(QuotaError::Limited { .. }))
        ));
        // A successful new hold proves that neither the scoped departure
        // nor its original ticket survived the conflict in the second slot.
        let retry = database.hold(&slots[..1]).await.unwrap();
        database
            .settle(&retry, &slots[..1], false, None)
            .await
            .unwrap();
        assert!(matches!(
            sibling.admit(&general, interval).await,
            Err(QuotaError::Limited { .. })
        ));
    }
}
