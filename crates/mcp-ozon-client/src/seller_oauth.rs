//! Seller consent shared by the read-only Ozon Seller and Performance clients.
//!
//! The application must reuse the same grant (or clones) for a store. Only
//! the callback owner receives the authorization URL, never an MCP tool.

#[cfg(test)]
mod tests;
mod token;

pub(crate) use token::SecretToken;

use crate::origin::Origin;
use std::{
    collections::BTreeMap,
    fmt::{self, Write as _},
    sync::{Arc, Mutex, RwLock},
    time::Duration,
};

use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use mcp_marketplace_types::StoreId;
use reqwest::{Client, Url};
use sha2::{Digest, Sha256};
use tokio::time::Instant;
use zeroize::Zeroizing;

const AUTHORIZATION_URL: &str = "https://seller.ozon.ru/app/appstore/oauth/authorize";
const TOKEN_PATH: &str = "/oauth/token";
const STATE_TTL: Duration = Duration::from_secs(300);

/// Never include OAuth response data, request URLs, or nested HTTP errors.
#[derive(Debug, thiserror::Error, PartialEq, Eq)]
pub enum OAuthError {
    #[error("неверная конфигурация OAuth Ozon")]
    Configuration,
    #[error("состояние авторизации Ozon истекло или не совпадает")]
    State,
    #[error("хранилище токенов Ozon недоступно")]
    Storage,
    #[error("требуется повторное согласие продавца Ozon")]
    ConsentRequired,
    #[error("не удалось выполнить обмен OAuth Ozon")]
    Exchange,
    #[error("ответ OAuth Ozon не прошёл проверку магазина, приложения или прав")]
    InvalidToken,
}

/// Provide authenticated, encrypted storage.
///
/// The key is a digest of the
/// tenant, store, seller and application identity. Writes must be atomic.
/// Saving None deletes the grant. Values must never appear in traces.
pub trait TokenStore: Send + Sync {
    fn load(&self, key: &str) -> Result<Option<String>, OAuthError>;
    fn save(&self, key: &str, value: Option<&str>) -> Result<(), OAuthError>;

    /// Monotonic generation counter for exclusive single-writer stores.
    ///
    /// Returning `Some(gen)` lets [`SellerGrant`] serve validated access tokens
    /// from an in-memory cache while immediately invalidating on any `save` or
    /// external revocation that increments the generation.
    fn version(&self, _key: &str) -> Option<u64> {
        None
    }
}

#[derive(Clone)]
pub struct OAuthApp(Arc<Application>);

struct Application {
    client_id: String,
    client_secret: Zeroizing<String>,
    redirect_uri: String,
    scopes: Vec<String>,
    http: Client,
    token_url: Url,
}

struct Binding {
    app: Arc<Application>,
    tenant: String,
    store: StoreId,
    seller_id: String,
    key: String,
    storage: Arc<dyn TokenStore>,
    pending: Mutex<Option<(Zeroizing<String>, Instant)>>,
    rotation: Arc<tokio::sync::Mutex<()>>,
    cached_token: RwLock<Option<token::CachedAccessToken>>,
}

/// One tenant's authorization for one seller. Clones serialize code exchange,
/// refresh and local revoke, including across both marketplace clients.
#[derive(Clone)]
pub struct SellerGrant(Arc<Binding>);

impl fmt::Debug for SellerGrant {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("SellerGrant([REDACTED])")
    }
}

fn valid_value(value: &str) -> bool {
    !value.is_empty() && value.len() <= 4096 && value.bytes().all(|b| b.is_ascii_graphic())
}

impl OAuthApp {
    pub fn new(
        client_id: String,
        client_secret: String,
        redirect_uri: String,
        scopes: Vec<String>,
    ) -> Result<Self, OAuthError> {
        Self::at(
            Origin::Consent,
            client_id,
            client_secret,
            redirect_uri,
            scopes,
        )
    }

    fn at(
        origin: Origin,
        client_id: String,
        client_secret: String,
        redirect_uri: String,
        mut scopes: Vec<String>,
    ) -> Result<Self, OAuthError> {
        let client_secret = Zeroizing::new(client_secret);
        let uri = Url::parse(&redirect_uri).map_err(|_| OAuthError::Configuration)?;
        if !valid_value(&client_id)
            || !valid_value(&client_secret)
            || !valid_value(&redirect_uri)
            || uri.scheme() != "https"
            || !uri.username().is_empty()
            || uri.password().is_some()
            || uri.fragment().is_some()
            || uri.query().is_some()
            || scopes.is_empty()
            || scopes.len() > 64
            || scopes.iter().any(|scope| {
                !scope.ends_with("-read-only")
                    || scope.len() > 128
                    || !scope
                        .bytes()
                        .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'.'))
            })
        {
            return Err(OAuthError::Configuration);
        }
        scopes.sort_unstable();
        scopes.dedup();
        let http = origin
            .client_builder()
            .timeout(Duration::from_secs(10))
            .user_agent(concat!("mcp-ozon/", env!("CARGO_PKG_VERSION")))
            .build()
            .map_err(|_| OAuthError::Configuration)?;
        Ok(Self(Arc::new(Application {
            client_id,
            client_secret,
            redirect_uri,
            scopes,
            http,
            token_url: origin.url(TOKEN_PATH),
        })))
    }

    pub fn grant(
        &self,
        tenant: &str,
        store: StoreId,
        seller_id: &str,
        storage: Arc<dyn TokenStore>,
    ) -> Result<SellerGrant, OAuthError> {
        if tenant.trim().is_empty()
            || store.0.trim().is_empty()
            || seller_id.starts_with('0')
            || !seller_id.bytes().all(|b| b.is_ascii_digit())
            || seller_id.parse::<u64>().is_err()
        {
            return Err(OAuthError::Configuration);
        }
        let binding =
            serde_json::to_vec(&("ozon/v1", tenant, &store.0, seller_id, &self.0.client_id))
                .map_err(|_| OAuthError::Configuration)?;
        let mut key = String::with_capacity(64);
        for byte in Sha256::digest(binding) {
            write!(&mut key, "{byte:02x}").map_err(|_| OAuthError::Configuration)?;
        }
        Ok(SellerGrant(Arc::new(Binding {
            app: Arc::clone(&self.0),
            tenant: tenant.to_owned(),
            store,
            seller_id: seller_id.to_owned(),
            key,
            storage,
            pending: Mutex::new(None),
            rotation: Arc::default(),
            cached_token: RwLock::new(None),
        })))
    }
}

impl SellerGrant {
    pub(crate) fn seller_id(&self) -> &str {
        &self.0.seller_id
    }

    pub(crate) fn validate_map(grants: &BTreeMap<StoreId, Self>) -> Result<(), OAuthError> {
        if let Some(first) = grants.values().next()
            && grants
                .iter()
                .any(|(store, grant)| *store != grant.0.store || grant.0.tenant != first.0.tenant)
        {
            return Err(OAuthError::Configuration);
        }
        Ok(())
    }

    /// Issue a single-use state, replacing any previous pending consent.
    pub fn begin(&self) -> Result<String, OAuthError> {
        let app = &self.0.app;
        let mut bytes = Zeroizing::new([0; 32]);
        getrandom::fill(bytes.as_mut_slice()).map_err(|_| OAuthError::State)?;
        let nonce = Zeroizing::new(URL_SAFE_NO_PAD.encode(bytes.as_slice()));
        let mut url = Url::parse(AUTHORIZATION_URL).map_err(|_| OAuthError::Configuration)?;
        url.query_pairs_mut()
            .append_pair("response_type", "code")
            .append_pair("access_type", "offline")
            .append_pair("state", &nonce)
            .append_pair("prompt", "select_company")
            .append_pair("client_id", &app.client_id)
            .append_pair("redirect_uri", &app.redirect_uri)
            .append_pair("scope", &app.scopes.join(" "));
        *self.0.pending.lock().map_err(|_| OAuthError::State)? = Some((nonce, Instant::now()));
        Ok(url.into())
    }

    fn consume_state(&self, state: &str) -> Result<(), OAuthError> {
        let mut pending = self.0.pending.lock().map_err(|_| OAuthError::State)?;
        let (_, issued) = pending
            .take_if(|(nonce, _)| nonce.as_str() == state)
            .ok_or(OAuthError::State)?;
        drop(pending);
        if issued.elapsed() > STATE_TTL {
            return Err(OAuthError::State);
        }
        Ok(())
    }

    pub async fn exchange(&self, state: &str, code: &str) -> Result<(), OAuthError> {
        let rotation = self.lock_rotation().await;
        self.consume_state(state)?;
        if !valid_value(code) {
            return Err(OAuthError::Exchange);
        }
        self.issue(rotation, token::Exchange::Code(code))
            .await
            .map(drop)
    }

    /// Local disconnect. The seller also revokes the app in Ozon Seller.
    pub async fn revoke(&self) -> Result<(), OAuthError> {
        let rotation = self.lock_rotation().await;
        *self.0.pending.lock().map_err(|_| OAuthError::State)? = None;
        self.persist(rotation, None).await.map(drop)
    }
}
