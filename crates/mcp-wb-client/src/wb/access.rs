//! WB JWT claims can narrow access locally. Only WB authenticates the
//! credentials and confirms actual privileges or a subscription.
mod dispatch;
#[cfg(test)]
mod tests;

use std::fmt;

use jsonwebtoken::dangerous::insecure_decode;
use reqwest::header::HeaderValue;
use serde::{Deserialize, Deserializer, de::DeserializeOwned};

use super::{BTreeMap, BTreeSet, Duration, TokenLimiter, Utc, WbClient, WbCredentials, WbError};

const MAX_TOKEN_BYTES: usize = 16_384;
const READ_ONLY: u64 = 1 << 30;

#[derive(Clone, Copy, PartialEq, Eq)]
enum Tier {
    Personal,
    Base,
    RegisteredBase,
    Service,
    Sandbox,
}

/// Validated, explicit binding. No ambient service secret or automatic
/// downgrade from registered to unregistered access.
pub struct WbAccess {
    credentials: WbCredentials,
    policy: Policy,
}

pub(super) struct Policy {
    tier: Tier,
    sid: String,
    mask: u64,
    expires_at: i64,
    service: Option<Service>,
}

struct Service {
    asid: String,
    secret: HeaderValue,
}

impl fmt::Debug for WbAccess {
    fn fmt(&self, fmt: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt.write_str("WbAccess(<redacted>)")
    }
}

impl fmt::Debug for Policy {
    fn fmt(&self, fmt: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt.write_str("Policy(<redacted>)")
    }
}

#[derive(Deserialize)]
struct SellerClaims {
    acc: u8,
    // Missing is valid for Base and Test. Explicit null is not.
    #[serde(default, rename = "for", deserialize_with = "audience")]
    target: Option<String>,
    t: bool,
    sid: String,
    s: u64,
    exp: i64,
}

fn audience<'de, D: Deserializer<'de>>(input: D) -> Result<Option<String>, D::Error> {
    String::deserialize(input).map(Some)
}

#[derive(Deserialize)]
struct SecretClaims {
    typ: u8,
    asid: String,
    exp: i64,
}

const fn invalid() -> WbError {
    WbError::InvalidArguments { field: "wb_access" }
}

fn valid_id(id: &str) -> bool {
    super::recent_policy::valid_uuid(id)
        && !id.bytes().any(|b| b.is_ascii_uppercase())
        && id != "00000000-0000-0000-0000-000000000000"
}

fn decode<T: DeserializeOwned>(token: &str) -> Result<T, WbError> {
    if token.len() > MAX_TOKEN_BYTES
        || token.split('.').count() != 3
        || token.split('.').any(|part| {
            part.is_empty()
                || part.len() % 4 == 1
                || !part
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-'))
        })
    {
        return Err(invalid());
    }
    insecure_decode::<T>(token)
        .map(|d| d.claims)
        .map_err(|_| invalid())
}

impl SellerClaims {
    fn parse(token: &str, expected_sid: Option<&str>) -> Result<Self, WbError> {
        let claims: Self = decode(token)?;
        if !valid_id(&claims.sid)
            || expected_sid.is_some_and(|id| id != claims.sid)
            || claims.exp <= Utc::now().timestamp()
            || claims.s & READ_ONLY == 0
        {
            return Err(invalid());
        }
        Ok(claims)
    }

    fn bind(self, tier: Tier) -> Policy {
        Policy {
            tier,
            sid: self.sid,
            mask: self.s,
            expires_at: self.exp,
            service: None,
        }
    }
}

impl SecretClaims {
    fn parse(asid: &str, secret: &str) -> Result<Self, WbError> {
        let claims: Self = decode(secret)?;
        if claims.typ != 2
            || !valid_id(asid)
            || claims.asid != asid
            || claims.exp <= Utc::now().timestamp()
        {
            return Err(invalid());
        }
        Ok(claims)
    }
}

impl Policy {
    pub(super) fn personal(token: &str, sid: Option<&str>) -> Result<Self, WbError> {
        let claims = SellerClaims::parse(token, sid)?;
        if claims.acc != 3 || claims.t || claims.target.as_deref() != Some("self") {
            return Err(invalid());
        }
        Ok(claims.bind(Tier::Personal))
    }

    fn register(&mut self, asid: &str, secret: &str) -> Result<(), WbError> {
        let claims = SecretClaims::parse(asid, secret)?;
        let mut secret = HeaderValue::from_str(secret).map_err(|_| invalid())?;
        secret.set_sensitive(true);
        self.expires_at = self.expires_at.min(claims.exp);
        self.service = Some(Service {
            asid: claims.asid,
            secret,
        });
        Ok(())
    }

    pub(super) fn service_id(&self) -> Option<&str> {
        self.service.as_ref().map(|s| s.asid.as_str())
    }
}

impl WbAccess {
    /// Validate the service binding before the operator stores a secret.
    pub fn validate_service_secret(service_id: &str, secret: &str) -> Result<(), WbError> {
        SecretClaims::parse(service_id, secret).map(drop)
    }

    /// Legacy registries can omit `seller_sid`. When supplied it is mandatory
    /// that this independent binding matches the token.
    pub fn validate_personal(token: &str, seller_sid: Option<&str>) -> Result<(), WbError> {
        Policy::personal(token, seller_sid).map(drop)
    }

    pub fn personal(token: String, seller_sid: &str) -> Result<Self, WbError> {
        let policy = Policy::personal(&token, Some(seller_sid))?;
        Ok(Self {
            credentials: WbCredentials { token },
            policy,
        })
    }

    /// Base without a secret is restricted to unregistered services. A
    /// registered service must pass both its ID and secret for every token.
    pub fn cloud(
        token: String,
        seller_sid: &str,
        service_id: Option<&str>,
        client_secret: Option<&str>,
    ) -> Result<Self, WbError> {
        let claims = SellerClaims::parse(&token, Some(seller_sid))?;
        if claims.t {
            return Err(invalid());
        }
        let mut policy = match (
            claims.acc,
            claims.target.as_deref(),
            service_id,
            client_secret,
        ) {
            (1, None, None, None) => claims.bind(Tier::Base),
            (1, None, Some(_), Some(_)) => claims.bind(Tier::RegisteredBase),
            (4, Some(target), Some(id), Some(_)) if target.strip_prefix("asid:") == Some(id) => {
                claims.bind(Tier::Service)
            }
            _ => return Err(invalid()),
        };
        if let (Some(id), Some(secret)) = (service_id, client_secret) {
            policy.register(id, secret)?;
        }
        Ok(Self {
            credentials: WbCredentials { token },
            policy,
        })
    }

    pub fn sandbox(token: String) -> Result<Self, WbError> {
        let claims = SellerClaims::parse(&token, None)?;
        if claims.acc != 2 || !claims.t || claims.target.is_some() {
            return Err(invalid());
        }
        Ok(Self {
            credentials: WbCredentials { token },
            policy: claims.bind(Tier::Sandbox),
        })
    }
}

impl WbClient {
    /// Local expiry and missing category bits only. These claims cannot grant
    /// privileges, confirm a subscription or replace marketplace authentication.
    #[must_use]
    pub fn token_diagnostics(
        &self,
        account: &str,
    ) -> Option<(chrono::DateTime<Utc>, Vec<&'static str>)> {
        use super::ApiHost;
        let policy = self.access.get(account)?;
        let expiry = chrono::DateTime::from_timestamp(policy.expires_at, 0)?;
        let missing = [
            (ApiHost::Content, "content"),
            (ApiHost::Analytics, "analytics"),
            (ApiHost::Prices, "prices"),
            (ApiHost::Marketplace, "marketplace"),
            (ApiHost::Promotion, "promotion"),
            (ApiHost::Feedbacks, "feedbacks"),
            (ApiHost::Supplies, "supplies"),
            (ApiHost::Returns, "returns"),
            (ApiHost::Finance, "finance"),
        ]
        .into_iter()
        .filter_map(|(host, label)| (policy.mask & dispatch::category(host) == 0).then_some(label))
        .collect();
        Some((expiry, missing))
    }

    pub fn from_access(
        timeout: Duration,
        accounts: BTreeMap<String, WbAccess>,
    ) -> Result<Self, WbError> {
        let mut ids = BTreeSet::new();
        let mut deployment = None;
        for binding in accounts.values() {
            let policy = &binding.policy;
            let mode = (
                policy.tier == Tier::Sandbox,
                policy.tier == Tier::Personal,
                policy.service_id(),
            );
            if !ids.insert(&policy.sid) || deployment.replace(mode).is_some_and(|prev| prev != mode)
            {
                return Err(invalid());
            }
        }
        let mut rules = BTreeMap::new();
        let credentials = accounts
            .into_iter()
            .map(|(name, binding)| {
                rules.insert(name.clone(), binding.policy);
                (name, binding.credentials)
            })
            .collect();
        let mut client = Self::new(timeout, credentials);
        // Registered services use one WB quota across seller tokens.
        let mut service_limiters = BTreeMap::new();
        for (name, rule) in &rules {
            if let Some(asid) = rule.service_id() {
                let limiter = service_limiters
                    .entry(asid)
                    .or_insert_with(|| std::sync::Arc::new(TokenLimiter::new()));
                std::sync::Arc::make_mut(&mut client.limiters)
                    .insert(name.clone(), std::sync::Arc::clone(limiter));
            }
        }
        client.access = rules.into();
        Ok(client)
    }
}
