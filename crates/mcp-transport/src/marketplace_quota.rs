//! Cross-process marketplace departure and cooldown coordination.
//!
//! The database contains only opaque keys, expiring tickets and deadlines. A reservation is
//! spent immediately before a wire attempt and is never refunded on cancellation.
//! This module schedules traffic; it never authorizes a marketplace operation.

use std::{
    fmt,
    str::FromStr,
    sync::{
        Arc, LazyLock,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};

mod metered;
mod probe;
pub use probe::ProbeTicket;

use crate::meter::{Charge, Reservation};
use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use mcp_storage::SupervisedClient;
use serde::Deserialize;
use sha2::{Digest as _, Sha256};
use thiserror::Error;
use tokio::{
    sync::{Mutex, OnceCell},
    time::{Instant, timeout},
};
use tokio_postgres::{Config, GenericClient};

const DATABASE_ENV: &str = "MCP_MARKETPLACE_QUOTA_DATABASE_URL";
const REQUIRED_ENV: &str = "MCP_MARKETPLACE_QUOTA_REQUIRED";
pub(crate) const OPERATION_TIMEOUT: Duration = Duration::from_secs(6);
const CONNECT_COOLDOWN: Duration = Duration::from_secs(5);
const MAX_DELAY_MILLIS: u128 = 86_400_000;
/// PostgreSQL represents probe delays beyond 366 days as an indefinite hold.
pub const MAX_PROBE_COOLDOWN: Duration = Duration::from_hours(366 * 24);
/// Longest vendor-directed cooldown for ordinary shared departures.
///
/// `Retry-After` is an unauthenticated response header: a misconfigured CDN
/// or WAF can return a year. Ordinary gates cap these delays at one day.
/// Collectors with an explicit long-pause contract call `defer_probe` instead.
const MAX_SHARED_COOLDOWN: Duration = Duration::from_hours(24);
static CAPPED_COOLDOWNS: AtomicU64 = AtomicU64::new(0);
// One supervised quota session per process, regardless of account/client count.
// Environment configuration, like marketplace credentials, requires a restart.
static ENV_QUOTA: LazyLock<SharedQuota> = LazyLock::new(|| {
    SharedQuota::from_settings(std::env::var(DATABASE_ENV), &std::env::var(REQUIRED_ENV))
});

#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
pub enum QuotaError {
    #[error("shared marketplace quota is unavailable")]
    Unavailable,
    #[error("shared marketplace quota is cooling down")]
    Limited { retry_after: Duration },
    #[error("shared marketplace quota identity is invalid")]
    InvalidIdentity,
}

/// An opaque identity scoped to a vendor account and a method group.
#[derive(Clone, Copy, PartialEq, Eq)]
pub struct QuotaKey([u8; 64]);

impl fmt::Debug for QuotaKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("QuotaKey(<opaque>)")
    }
}

const HEX_LOWER: &[u8; 16] = b"0123456789abcdef";

impl QuotaKey {
    pub(crate) fn as_str(&self) -> &str {
        std::str::from_utf8(&self.0).unwrap_or("")
    }

    /// WB service limits are shared across seller accounts and token rotations.
    pub fn wb_service(asid: &str, bucket: &str) -> Result<Self, QuotaError> {
        if !canonical_sid(asid) {
            return Err(QuotaError::InvalidIdentity);
        }
        Self::new("wb_service", asid, bucket)
    }

    pub fn ozon_seller(client_id: &str, bucket: &str) -> Result<Self, QuotaError> {
        Self::new("ozon_seller", client_id, bucket)
    }

    pub fn ozon_performance(client_id: &str, bucket: &str) -> Result<Self, QuotaError> {
        Self::new("ozon_performance", client_id, bucket)
    }

    /// Uses the stable seller SID to share a quota across token rotations and
    /// distinct tokens for one seller. The JWT is not verified here: credentials
    /// and write permissions are independently validated by their existing
    /// boundaries. This decoded claim can only group/throttle requests.
    pub fn wb(token: &str, bucket: &str) -> Result<Self, QuotaError> {
        #[derive(Deserialize)]
        struct Claims<'a> {
            #[serde(borrow)]
            sid: std::borrow::Cow<'a, str>,
        }

        if token.len() > 16_384 {
            return Err(QuotaError::InvalidIdentity);
        }
        let mut segments = token.split('.');
        let (Some(header), Some(payload), Some(signature)) =
            (segments.next(), segments.next(), segments.next())
        else {
            return Err(QuotaError::InvalidIdentity);
        };
        if header.is_empty() || signature.is_empty() || segments.next().is_some() {
            return Err(QuotaError::InvalidIdentity);
        }
        // Fast zero-allocation decode path for standard JWT payloads (<= 2 KiB).
        let mut stack_buf = [0_u8; 2048];
        let heap_buf;
        let bytes: &[u8] = if payload.len() <= 2048 {
            let decoded_len = URL_SAFE_NO_PAD
                .decode_slice(payload.as_bytes(), &mut stack_buf)
                .map_err(|_| QuotaError::InvalidIdentity)?;
            &stack_buf[..decoded_len]
        } else {
            heap_buf = URL_SAFE_NO_PAD
                .decode(payload)
                .map_err(|_| QuotaError::InvalidIdentity)?;
            &heap_buf
        };
        let claims: Claims<'_> =
            serde_json::from_slice(bytes).map_err(|_| QuotaError::InvalidIdentity)?;
        if !canonical_sid(claims.sid.as_ref()) {
            return Err(QuotaError::InvalidIdentity);
        }
        Self::new("wildberries", claims.sid.as_ref(), bucket)
    }

    fn new(vendor: &str, identity: &str, bucket: &str) -> Result<Self, QuotaError> {
        if identity.is_empty()
            || identity.len() > 256
            || !identity
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.' | b'@'))
            || bucket.is_empty()
            || bucket.len() > 64
            || !bucket
                .bytes()
                .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || matches!(b, b'_' | b'-'))
        {
            return Err(QuotaError::InvalidIdentity);
        }
        let mut hash = Sha256::new();
        for part in [vendor, identity, bucket] {
            hash.update(part.as_bytes());
            hash.update([0]);
        }
        let mut encoded = [0_u8; 64];
        for (index, byte) in hash.finalize().into_iter().enumerate() {
            encoded[index * 2] = HEX_LOWER[usize::from(byte >> 4)];
            encoded[index * 2 + 1] = HEX_LOWER[usize::from(byte & 0x0f)];
        }
        Ok(Self(encoded))
    }
}

fn canonical_sid(sid: &str) -> bool {
    sid.len() == 36
        && sid != "00000000-0000-0000-0000-000000000000"
        && sid.bytes().enumerate().all(|(index, byte)| {
            if [8, 13, 18, 23].contains(&index) {
                byte == b'-'
            } else {
                byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte)
            }
        })
}

struct DatabaseQuota {
    config: Config,
    connection: OnceCell<SupervisedClient>,
    next_connect: Mutex<Instant>,
}

#[derive(Clone)]
enum Backend {
    Disabled,
    Invalid,
    Postgres(Arc<DatabaseQuota>),
}

/// Optional only for legacy/offline runtimes. A configured but broken backend
/// always fails closed; it never falls back to a process-local allowance.
#[derive(Clone)]
pub struct SharedQuota {
    backend: Backend,
}

impl fmt::Debug for SharedQuota {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SharedQuota")
            .field("enabled", &self.is_enabled())
            .finish_non_exhaustive()
    }
}

impl SharedQuota {
    #[must_use]
    pub fn from_env() -> Self {
        ENV_QUOTA.clone()
    }

    fn from_settings(
        database: Result<String, std::env::VarError>,
        required: &Result<String, std::env::VarError>,
    ) -> Self {
        let required = match required.as_deref() {
            Ok("true") => true,
            Ok("false") | Err(std::env::VarError::NotPresent) => false,
            _ => {
                return Self {
                    backend: Backend::Invalid,
                };
            }
        };
        match database {
            Ok(url) => Self::from_database_url(&url),
            Err(std::env::VarError::NotPresent) if !required => Self {
                backend: Backend::Disabled,
            },
            Err(_) => Self {
                backend: Backend::Invalid,
            },
        }
    }

    #[must_use]
    pub fn from_database_url(url: &str) -> Self {
        let config = if url.starts_with("postgresql://") || url.starts_with("postgres://") {
            Config::from_str(url).ok()
        } else {
            None
        };
        let Some(config) = config.filter(|config| {
            matches!(
                config.get_user(),
                Some(
                    "report_collector"
                        | "report_refresh_requester"
                        | "control_writer"
                        | "ozon_control_planner"
                        | "ozon_control_executor"
                        | "wb_automation_writer"
                        | "position_collector"
                )
            )
        }) else {
            return Self {
                backend: Backend::Invalid,
            };
        };
        Self {
            backend: Backend::Postgres(Arc::new(DatabaseQuota {
                config,
                connection: OnceCell::new(),
                next_connect: Mutex::new(Instant::now()),
            })),
        }
    }

    #[must_use]
    pub const fn is_enabled(&self) -> bool {
        !matches!(self.backend, Backend::Disabled)
    }

    /// A read-only schema/privilege probe; consumes no vendor allowance.
    pub async fn preflight(&self) -> Result<(), QuotaError> {
        const CHECK_PRIVILEGES: &str = "
            SELECT has_function_privilege(current_user, 'marketplace_quota.try_acquire(text,bigint)', 'EXECUTE')
               AND has_function_privilege(current_user, 'marketplace_quota.extend_cooldown(text,bigint)', 'EXECUTE')
               AND has_function_privilege(current_user, 'marketplace_quota.try_hold(text)', 'EXECUTE')
               AND has_function_privilege(current_user, 'marketplace_quota.release_hold(text,text)', 'EXECUTE')
               AND (NOT $1::boolean OR (
                   has_function_privilege(current_user, 'marketplace_quota.try_probe(text,bytea,bigint,bigint)', 'EXECUTE')
                   AND has_function_privilege(current_user, 'marketplace_quota.confirm_probe(text,text)', 'EXECUTE')
               ))";
        let Some(database) = self.database()? else {
            return Ok(());
        };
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
                    .query_one(CHECK_PRIVILEGES, &[&database.supports_probes()])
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

    pub async fn admit(&self, key: &QuotaKey, interval: Duration) -> Result<(), QuotaError> {
        let Some(database) = self.database()? else {
            return Ok(());
        };
        let millis = bounded_millis(interval)?;
        timeout(
            OPERATION_TIMEOUT,
            Box::pin(async {
                let client = database
                    .connection()
                    .await?
                    .acquire()
                    .await
                    .map_err(|_| QuotaError::Unavailable)?;
                acquire_slot(&*client, key, millis).await
            }),
        )
        .await
        .map_err(|_| QuotaError::Unavailable)?
    }

    /// False means the budget refused the attempt. Shared limits and backend
    /// failures remain distinct errors. Acquire narrower buckets before the
    /// seller-wide one, in the same order across all workers.
    pub async fn admit_metered(
        &self,
        slots: &[(&QuotaKey, Duration)],
        charge: Charge<'_>,
    ) -> Result<bool, QuotaError> {
        Ok(self.prepare_metered(slots, charge).await?.is_some())
    }

    /// Keep a one-shot reversal until the last local pre-dispatch gate.
    pub async fn prepare_metered(
        &self,
        slots: &[(&QuotaKey, Duration)],
        charge: Charge<'_>,
    ) -> Result<Option<Reservation>, QuotaError> {
        let Some(database) = self.database()? else {
            return Ok(charge.prepare().await);
        };
        if slots.is_empty() {
            return Err(QuotaError::Unavailable);
        }
        if let [(key, interval)] = slots
            && !charge.is_metered()
        {
            self.admit(key, *interval).await?;
            return Ok(Some(Reservation::unmetered()));
        }
        timeout(
            OPERATION_TIMEOUT,
            Box::pin(database.reserve(slots, charge, None)),
        )
        .await
        .map_err(|_| QuotaError::Unavailable)?
    }

    /// Extends the shared deadline after a vendor throttle response. It cannot
    /// undo a wire attempt; callers must retain the original write outcome.
    pub async fn defer(&self, key: &QuotaKey, delay: Duration) -> Result<(), QuotaError> {
        let Some(database) = self.database()? else {
            return Ok(());
        };
        if delay > MAX_SHARED_COOLDOWN {
            CAPPED_COOLDOWNS.fetch_add(1, Ordering::Relaxed);
            tracing::warn!(
                requested_seconds = delay.as_secs(),
                applied_seconds = MAX_SHARED_COOLDOWN.as_secs(),
                "vendor cooldown exceeds the shared quota ceiling and was capped"
            );
        }
        database.store_cooldown(key, cooldown_millis(delay)).await
    }

    /// A collector probe cannot shorten an explicit supplier pause. The SQL
    /// routine keeps the original delay or blocks until operator reconciliation.
    pub async fn defer_probe(&self, key: &QuotaKey, delay: Duration) -> Result<(), QuotaError> {
        let Some(database) = self.database()? else {
            return Ok(());
        };
        if delay > MAX_SHARED_COOLDOWN {
            tracing::warn!(
                requested_seconds = delay.as_secs(),
                requires_reconciliation = delay > MAX_PROBE_COOLDOWN,
                "collector probe received an extended vendor cooldown"
            );
        }
        database
            .store_cooldown(key, rounded_cooldown_millis(delay))
            .await
    }

    fn database(&self) -> Result<Option<&DatabaseQuota>, QuotaError> {
        match &self.backend {
            Backend::Disabled => Ok(None),
            Backend::Invalid => Err(QuotaError::Unavailable),
            Backend::Postgres(database) => Ok(Some(database)),
        }
    }
}

async fn acquire_slot(
    db: &(impl GenericClient + Sync),
    key: &QuotaKey,
    millis: i64,
) -> Result<(), QuotaError> {
    let row = db
        .query_one(
            "SELECT marketplace_quota.try_acquire($1, $2)",
            &[&key.as_str(), &millis],
        )
        .await
        .map_err(|_| QuotaError::Unavailable)?;
    check_wait(row.try_get(0).map_err(|_| QuotaError::Unavailable)?)
}

const fn check_wait(wait: i64) -> Result<(), QuotaError> {
    match wait {
        0 => Ok(()),
        wait if wait > 0 => Err(QuotaError::Limited {
            retry_after: Duration::from_millis(wait.unsigned_abs()),
        }),
        _ => Err(QuotaError::Unavailable),
    }
}

async fn extend_slot(
    db: &(impl GenericClient + Sync),
    key: &QuotaKey,
    millis: i64,
) -> Result<(), QuotaError> {
    db.query_one(
        "SELECT marketplace_quota.extend_cooldown($1, $2)",
        &[&key.as_str(), &millis],
    )
    .await
    .map_err(|_| QuotaError::Unavailable)?;
    Ok(())
}

impl DatabaseQuota {
    async fn store_cooldown(&self, key: &QuotaKey, millis: i64) -> Result<(), QuotaError> {
        timeout(
            OPERATION_TIMEOUT,
            Box::pin(async {
                let client = self
                    .connection()
                    .await?
                    .acquire()
                    .await
                    .map_err(|_| QuotaError::Unavailable)?;
                extend_slot(&*client, key, millis).await
            }),
        )
        .await
        .map_err(|_| QuotaError::Unavailable)?
    }

    fn supports_probes(&self) -> bool {
        matches!(
            self.config.get_user(),
            Some("position_collector" | "report_collector")
        )
    }

    async fn connection(&self) -> Result<&SupervisedClient, QuotaError> {
        self.connection
            .get_or_try_init(|| async {
                let mut next_connect = self.next_connect.lock().await;
                if *next_connect > Instant::now() {
                    return Err(QuotaError::Unavailable);
                }
                *next_connect = Instant::now() + CONNECT_COOLDOWN;
                drop(next_connect);
                SupervisedClient::connect(&self.config, "marketplace-quota")
                    .await
                    .map_err(|_| QuotaError::Unavailable)
            })
            .await
    }
}

fn bounded_millis(duration: Duration) -> Result<i64, QuotaError> {
    // Round up, so even a sub-millisecond residual cooldown cannot be bypassed.
    let millis = duration.as_nanos().div_ceil(1_000_000);
    if !(1..=MAX_DELAY_MILLIS).contains(&millis) {
        return Err(QuotaError::Unavailable);
    }
    i64::try_from(millis).map_err(|_| QuotaError::Unavailable)
}

fn cooldown_millis(duration: Duration) -> i64 {
    rounded_cooldown_millis(duration.min(MAX_SHARED_COOLDOWN))
}

fn rounded_cooldown_millis(duration: Duration) -> i64 {
    // extend_cooldown requires at least one millisecond, even for Retry-After 0.
    let millis = duration.as_nanos().div_ceil(1_000_000).max(1);
    i64::try_from(millis).unwrap_or(i64::MAX)
}

/// Process-wide count of vendor cooldowns shortened to the shared ceiling.
///
/// Each one marks an upstream response that asked for more than a day; an
/// operator should look at the endpoint and credential behind it.
#[must_use]
pub fn prometheus_metrics() -> String {
    format!(
        "# HELP mcp_marketplace_quota_capped_cooldowns_total Vendor cooldowns capped at the shared 24-hour limit.\n# TYPE mcp_marketplace_quota_capped_cooldowns_total counter\n\
         mcp_marketplace_quota_capped_cooldowns_total {}\n",
        CAPPED_COOLDOWNS.load(Ordering::Relaxed)
    )
}

#[cfg(test)]
mod tests;
