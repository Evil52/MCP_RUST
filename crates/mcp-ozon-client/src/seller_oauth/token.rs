use std::{
    borrow::Cow,
    sync::{Arc, PoisonError},
};

use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use chrono::Utc;
use mcp_transport::bounded_body::read_bounded;
use serde::{Deserialize, Serialize};
use tokio::sync::OwnedMutexGuard;
use zeroize::Zeroizing;

use super::{OAuthError, SellerGrant, valid_value};

const REFRESH_SKEW: i64 = 60;
const MAX_TOKEN_BODY: usize = 64 * 1024;

pub(super) struct CachedAccessToken {
    version: u64,
    expires_at: i64,
    token: Arc<SecretToken>,
}

/// Move-only bearer. The last owner clears its allocation on drop.
#[derive(Serialize, Deserialize, PartialEq, Eq)]
#[serde(transparent)]
pub struct SecretToken(Zeroizing<String>);

impl SecretToken {
    pub(crate) fn as_str(&self) -> &str {
        self.0.as_str()
    }

    #[cfg(test)]
    pub(crate) fn synthetic(value: &str) -> Self {
        Self(Zeroizing::new(value.to_owned()))
    }
}

impl std::fmt::Debug for SecretToken {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("SecretToken([REDACTED])")
    }
}

pub(super) enum Exchange<'a> {
    Code(&'a str),
    Refresh(&'a str),
}

#[derive(Deserialize)]
struct Reply {
    access_token: SecretToken,
    refresh_token: Zeroizing<String>,
    expires_in: i64,
    token_type: String,
    scope: Option<Vec<String>>,
}

#[derive(Serialize, Deserialize)]
struct Record<'a> {
    // Borrow during issue. Deserialization owns the key so the JSON can be wiped immediately.
    binding: Cow<'a, str>,
    access_token: SecretToken,
    refresh_token: Zeroizing<String>,
    expires_at: i64,
}

#[derive(Deserialize)]
struct Claims {
    aud: String,
    exp: i64,
    sub: String,
    scope: Vec<String>,
}

impl SellerGrant {
    fn check_scopes(&self, mut scopes: Vec<String>) -> Result<(), OAuthError> {
        scopes.sort_unstable();
        if self.0.app.scopes != scopes {
            return Err(OAuthError::InvalidToken);
        }
        Ok(())
    }

    // Only inspect credentials from Ozon's pinned TLS endpoint or authenticated
    // storage. These consistency checks do not authenticate caller-supplied JWTs.
    fn validate(&self, record: &Record<'_>) -> Result<i64, OAuthError> {
        if record.binding != self.0.key || !valid_value(&record.refresh_token) {
            return Err(OAuthError::InvalidToken);
        }
        let mut parts = record.access_token.as_str().split('.');
        let (Some(header), Some(payload), Some(signature), None) =
            (parts.next(), parts.next(), parts.next(), parts.next())
        else {
            return Err(OAuthError::InvalidToken);
        };
        if [header, payload, signature].iter().any(|part| {
            part.is_empty()
                || !part
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-'))
        }) {
            return Err(OAuthError::InvalidToken);
        }
        let bytes = Zeroizing::new(
            URL_SAFE_NO_PAD
                .decode(payload)
                .map_err(|_| OAuthError::InvalidToken)?,
        );
        let claims: Claims =
            serde_json::from_slice(&bytes).map_err(|_| OAuthError::InvalidToken)?;
        if claims.aud != self.0.app.client_id || claims.sub != self.seller_id() {
            return Err(OAuthError::InvalidToken);
        }
        self.check_scopes(claims.scope)?;
        Ok(record.expires_at.min(claims.exp))
    }

    fn load(&self) -> Result<Record<'static>, OAuthError> {
        let data = Zeroizing::new(
            self.0
                .storage
                .load(&self.0.key)?
                .ok_or(OAuthError::ConsentRequired)?,
        );
        if data.len() > MAX_TOKEN_BODY * 2 {
            return Err(OAuthError::InvalidToken);
        }
        serde_json::from_str(&data).map_err(|_| OAuthError::InvalidToken)
    }

    pub(super) async fn lock_rotation(&self) -> OwnedMutexGuard<()> {
        Arc::clone(&self.0.rotation).lock_owned().await
    }

    // Only the owner queues blocking work. A cancelled caller must not let
    // a revoke or a second refresh race a write that is still in progress.
    async fn storage_io<T: Send + 'static>(
        &self,
        rotation: OwnedMutexGuard<()>,
        operation: impl FnOnce(&Self) -> Result<T, OAuthError> + Send + 'static,
    ) -> Result<(OwnedMutexGuard<()>, T), OAuthError> {
        let grant = Self(Arc::clone(&self.0));
        tokio::task::spawn_blocking(move || {
            let value = operation(&grant)?;
            Ok((rotation, value))
        })
        .await
        .map_err(|_| OAuthError::Storage)?
    }

    fn cached_if_fresh(&self, version: u64, now: i64) -> Option<Arc<SecretToken>> {
        let guard = self
            .0
            .cached_token
            .read()
            .unwrap_or_else(PoisonError::into_inner);
        let entry = guard.as_ref()?;
        let token = (entry.version == version && entry.expires_at > now + REFRESH_SKEW)
            .then(|| Arc::clone(&entry.token));
        drop(guard);
        token
    }

    fn store_cached(&self, version: u64, expires_at: i64, token: &Arc<SecretToken>) {
        let mut guard = self
            .0
            .cached_token
            .write()
            .unwrap_or_else(PoisonError::into_inner);
        *guard = Some(CachedAccessToken {
            version,
            expires_at,
            token: Arc::clone(token),
        });
    }

    fn clear_cache(&self) {
        let mut guard = self
            .0
            .cached_token
            .write()
            .unwrap_or_else(PoisonError::into_inner);
        *guard = None;
    }

    pub(super) async fn persist(
        &self,
        rotation: OwnedMutexGuard<()>,
        data: Option<Zeroizing<String>>,
    ) -> Result<OwnedMutexGuard<()>, OAuthError> {
        self.clear_cache();
        let (rotation, ()) = self
            .storage_io(rotation, move |grant| {
                grant
                    .0
                    .storage
                    .save(&grant.0.key, data.as_ref().map(|value| value.as_str()))
            })
            .await?;
        Ok(rotation)
    }

    async fn save(
        &self,
        rotation: OwnedMutexGuard<()>,
        record: &Record<'_>,
    ) -> Result<OwnedMutexGuard<()>, OAuthError> {
        let data = Zeroizing::new(serde_json::to_string(record).map_err(|_| OAuthError::Storage)?);
        self.persist(rotation, Some(data)).await
    }

    pub(super) async fn issue(
        &self,
        rotation: OwnedMutexGuard<()>,
        flow: Exchange<'_>,
    ) -> Result<Arc<SecretToken>, OAuthError> {
        let app = &self.0.app;
        let mut form = vec![
            ("client_id", app.client_id.as_str()),
            ("client_secret", app.client_secret.as_str()),
        ];
        match flow {
            Exchange::Code(code) => form.extend([
                ("grant_type", "authorization_code"),
                ("code", code),
                ("redirect_uri", &app.redirect_uri),
            ]),
            Exchange::Refresh(token) => {
                form.extend([("grant_type", "refresh_token"), ("refresh_token", token)]);
            }
        }
        let now = Utc::now().timestamp();
        let mut response = app
            .http
            .post(app.token_url.as_str())
            .form(&form)
            .send()
            .await
            .map_err(|_| OAuthError::Exchange)?;
        if matches!(response.status().as_u16(), 400 | 401 | 403) {
            return Err(OAuthError::ConsentRequired);
        }
        if response.status() != reqwest::StatusCode::OK {
            return Err(OAuthError::Exchange);
        }
        let bytes = Zeroizing::new(
            read_bounded(&mut response, MAX_TOKEN_BODY)
                .await
                .map_err(|_| OAuthError::Exchange)?,
        );
        let reply: Reply = serde_json::from_slice(&bytes).map_err(|_| OAuthError::InvalidToken)?;
        let record = Record {
            binding: Cow::Borrowed(&self.0.key),
            access_token: reply.access_token,
            refresh_token: reply.refresh_token,
            expires_at: now
                .checked_add(reply.expires_in)
                .ok_or(OAuthError::InvalidToken)?,
        };
        let validated_expires_at = self.validate(&record)?;
        if !reply.token_type.eq_ignore_ascii_case("bearer")
            || validated_expires_at <= Utc::now().timestamp() + REFRESH_SKEW
        {
            return Err(OAuthError::InvalidToken);
        }
        if let Some(scopes) = reply.scope {
            self.check_scopes(scopes)?;
        }
        let version_before = self.0.storage.version(&self.0.key);
        let rotation = self.save(rotation, &record).await?;
        let token = Arc::new(record.access_token);
        if let (Some(before), Some(after)) = (version_before, self.0.storage.version(&self.0.key))
            && after == before.saturating_add(1)
        {
            self.store_cached(after, validated_expires_at, &token);
        }
        drop(rotation);
        Ok(token)
    }

    pub(crate) async fn access_token(&self) -> Result<Arc<SecretToken>, OAuthError> {
        if let Some(version) = self.0.storage.version(&self.0.key)
            && let Some(token) = self.cached_if_fresh(version, Utc::now().timestamp())
        {
            return Ok(token);
        }
        self.load_or_refresh_token(self.lock_rotation().await).await
    }

    async fn load_or_refresh_token(
        &self,
        rotation: OwnedMutexGuard<()>,
    ) -> Result<Arc<SecretToken>, OAuthError> {
        if let Some(version) = self.0.storage.version(&self.0.key)
            && let Some(token) = self.cached_if_fresh(version, Utc::now().timestamp())
        {
            drop(rotation);
            return Ok(token);
        }
        self.clear_cache();
        let version_before = self.0.storage.version(&self.0.key);
        let (rotation, record) = self.storage_io(rotation, Self::load).await?;
        let validated_expires_at = self.validate(&record)?;
        if validated_expires_at > Utc::now().timestamp() + REFRESH_SKEW {
            let token = Arc::new(record.access_token);
            if let Some(version) = version_before
                && self.0.storage.version(&self.0.key) == Some(version)
            {
                self.store_cached(version, validated_expires_at, &token);
            }
            drop(rotation);
            return Ok(token);
        }
        // A rotating refresh token may be consumed even on a timeout or
        // cancellation. Retire it durably before sending, never replay it.
        let rotation = self.persist(rotation, None).await?;
        self.issue(rotation, Exchange::Refresh(&record.refresh_token))
            .await
    }

    pub(crate) async fn invalidate(&self, used: &str) -> Result<(), OAuthError> {
        self.clear_cache();
        let (rotation, mut record) = self
            .storage_io(self.lock_rotation().await, Self::load)
            .await?;
        self.validate(&record)?;
        if record.access_token.as_str() == used {
            record.expires_at = 0;
            let _ = self.save(rotation, &record).await?;
        }
        Ok(())
    }
}
