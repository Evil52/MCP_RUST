use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex},
    time::Duration,
};

use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use chrono::Utc;
use mcp_marketplace_types::StoreId;
use reqwest::Url;
use serde_json::{Value, json};

use super::{OAuthApp, OAuthError, STATE_TTL, SellerGrant, TokenStore};
use crate::{
    origin::Origin,
    ozon::{OzonClient, OzonError},
    ozon_performance::{PerformanceClient, PerformanceError},
    test_support::mock_http,
};

const SCOPE: &str = "seller-api.product-read-only";
const TIMEOUT: Duration = Duration::from_secs(3);

#[tokio::test]
async fn https_only_seller_token_exchange() {
    let app = OAuthApp::new(
        "app".into(),
        "synthetic-secret".into(),
        "https://example.test/ozon/callback".into(),
        vec![SCOPE.into()],
    )
    .unwrap();
    crate::assert_https_only(&app.0.http, reqwest::Method::POST, "/oauth/token").await;
}

#[derive(Default)]
struct Memory(Mutex<BTreeMap<String, String>>);

impl TokenStore for Memory {
    fn load(&self, key: &str) -> Result<Option<String>, OAuthError> {
        Ok(self.0.lock().unwrap().get(key).cloned())
    }

    fn save(&self, key: &str, value: Option<&str>) -> Result<(), OAuthError> {
        let mut data = self.0.lock().unwrap();
        if let Some(value) = value {
            data.insert(key.to_owned(), value.to_owned());
        } else {
            data.remove(key);
        }
        drop(data);
        Ok(())
    }
}

fn app(origin: &str) -> OAuthApp {
    OAuthApp::at(
        Origin::fixture(origin).unwrap(),
        "app".into(),
        "synthetic-secret".into(),
        "https://example.test/ozon/callback".into(),
        vec![SCOPE.into()],
    )
    .unwrap()
}

fn store() -> StoreId {
    StoreId("test-shop".into())
}

fn grant(app: &OAuthApp, tenant: &str, storage: Arc<Memory>) -> SellerGrant {
    app.grant(tenant, store(), "123", storage).unwrap()
}

fn state(grant: &SellerGrant) -> String {
    let url = Url::parse(&grant.begin().unwrap()).unwrap();
    assert_eq!(url.host_str(), Some("seller.ozon.ru"));
    assert!(!url.as_str().contains("synthetic-secret"));
    let query: BTreeMap<_, _> = url.query_pairs().collect();
    assert_eq!(query["scope"], SCOPE);
    assert_eq!(query["response_type"], "code");
    assert_eq!(query["access_type"], "offline");
    assert_eq!(query["prompt"], "select_company");
    query["state"].to_string()
}

fn reply(seller: &str, aud: &str, scope: &str, rotation: usize) -> Value {
    let claims = json!({
        "aud": aud, "sub": seller, "exp": Utc::now().timestamp() + 7200,
        "scope": [scope], "jti": rotation
    });
    let encoded = URL_SAFE_NO_PAD.encode(serde_json::to_vec(&claims).unwrap());
    json!({
        "access_token": format!("header.{encoded}.signature"),
        "refresh_token": format!("refresh-{rotation}"),
        "token_type": "bearer", "scope": [SCOPE], "expires_in": 7200
    })
}

fn success(rotation: usize) -> (u16, String) {
    (200, reply("123", "app", SCOPE, rotation).to_string())
}

#[test]
fn ownership_grants_share_one_application_secret() {
    let app = app("http://127.0.0.1:1");
    let first = grant(&app, "a", Arc::default());
    let second = app
        .grant(
            "a",
            StoreId("other-shop".into()),
            "456",
            Arc::new(Memory::default()),
        )
        .unwrap();
    assert!(
        std::ptr::eq(
            first.0.app.client_secret.as_str(),
            second.0.app.client_secret.as_str(),
        ),
        "one application secret must back both grants"
    );
    let weak = Arc::downgrade(&app.0);
    drop(app);
    drop(first);
    assert!(weak.upgrade().is_some());
    drop(second);
    assert!(weak.upgrade().is_none());
}

#[tokio::test]
async fn ownership_cached_bearer_debug_does_not_expose_a_token() {
    let memory = Arc::new(Memory::default());
    let grant = grant(&app("http://127.0.0.1:1"), "a", Arc::clone(&memory));
    let reply = reply("123", "app", SCOPE, 1);
    let record = json!({
        "binding":grant.0.key,
        "access_token":reply["access_token"],
        "refresh_token":reply["refresh_token"],
        "expires_at":Utc::now().timestamp() + 7200,
    });
    memory
        .save(&grant.0.key, Some(&record.to_string()))
        .unwrap();
    let token = grant.access_token().await.unwrap();
    assert!(
        !format!("{token:?}").contains("header."),
        "bearer debug leaked a token"
    );
}

#[test]
fn rejects_insecure_app_and_foreign_bindings() {
    for (uri, scope) in [
        ("http://example.test/impostor", SCOPE),
        ("https://user@example.test", SCOPE),
        ("https://example.test", "seller-api.product"),
        ("https://example.test", "write seller-api.product-read-only"),
    ] {
        assert!(
            OAuthApp::new(
                "app".into(),
                "secret".into(),
                uri.into(),
                vec![scope.into()]
            )
            .is_err()
        );
    }
    let app = app("http://127.0.0.1:1");
    let storage = Arc::new(Memory::default());
    let a = grant(&app, "a", storage.clone());
    assert!(app.grant("a", store(), "0123", storage).is_err());
    let aliases = BTreeMap::from([(StoreId("other".into()), a)]);
    assert!(OzonClient::new_oauth(TIMEOUT, aliases.clone()).is_err());
    assert!(PerformanceClient::new_oauth(TIMEOUT, aliases).is_err());
    assert!(OzonClient::new_oauth(TIMEOUT, BTreeMap::new()).is_ok());
    assert!(PerformanceClient::new_oauth(TIMEOUT, BTreeMap::new()).is_ok());
}

#[tokio::test]
async fn state_is_single_use_expires_and_is_bound_to_a_tenant() {
    let (url, requests) = mock_http(vec![success(1)]);
    let app = app(&url);
    let storage = Arc::new(Memory::default());
    let a = grant(&app, "a", storage.clone());
    let b = grant(&app, "b", storage.clone());
    tokio::time::pause();
    let stale = state(&a);
    tokio::time::advance(STATE_TTL + Duration::from_secs(1)).await;
    assert_eq!(a.exchange(&stale, "code").await, Err(OAuthError::State));
    tokio::time::resume();
    let nonce = state(&a);
    assert_eq!(b.exchange(&nonce, "code").await, Err(OAuthError::State));
    a.exchange(&nonce, "sensitive+code&").await.unwrap();
    assert_eq!(a.exchange(&nonce, "code").await, Err(OAuthError::State));
    let request = requests.try_recv().unwrap();
    assert!(request.starts_with("POST /oauth/token "));
    assert!(request.contains("grant_type=authorization_code"));
    assert!(request.contains("code=sensitive%2Bcode%26"));
    assert!(request.contains("client_secret=synthetic-secret"));
    assert_eq!(b.access_token().await, Err(OAuthError::ConsentRequired));
    let record = storage.load(&a.0.key).unwrap().unwrap();
    storage.save(&b.0.key, Some(&record)).unwrap();
    assert_eq!(b.access_token().await, Err(OAuthError::InvalidToken));
    let restored = grant(&app, "a", storage);
    assert!(restored.access_token().await.is_ok());
    let pending = state(&a);
    a.revoke().await.unwrap();
    assert_eq!(a.exchange(&pending, "code").await, Err(OAuthError::State));
    assert_eq!(
        restored.access_token().await,
        Err(OAuthError::ConsentRequired)
    );
}

#[tokio::test]
async fn rejects_wrong_subject_audience_scope_and_lifetime() {
    let mut short = reply("123", "app", SCOPE, 1);
    short["expires_in"] = json!(2);
    let expired = json!({"sub":"123", "aud":"app", "exp":1, "scope":[SCOPE]});
    let encoded = URL_SAFE_NO_PAD.encode(serde_json::to_vec(&expired).unwrap());
    let mut stale_token = reply("123", "app", SCOPE, 4);
    stale_token["access_token"] = json!(format!("header.{encoded}.signature"));
    let mut more_rights = reply("123", "app", SCOPE, 5);
    more_rights["scope"] = json!([SCOPE, "seller-api.product"]);
    for invalid in [
        stale_token,
        more_rights,
        reply("456", "app", SCOPE, 1),
        reply("123", "other", SCOPE, 2),
        reply("123", "app", "seller-api.product", 3),
        short,
    ] {
        let (url, _) = mock_http(vec![(200, invalid.to_string())]);
        let grant = grant(&app(&url), "a", Arc::default());
        let err = grant.exchange(&state(&grant), "code").await.unwrap_err();
        assert_eq!(err, OAuthError::InvalidToken);
        assert_eq!(grant.access_token().await, Err(OAuthError::ConsentRequired));
        assert_eq!(format!("{grant:?}"), "SellerGrant([REDACTED])");
    }
}

#[tokio::test]
async fn concurrent_refresh_rotates_once_and_never_replays_on_failure() {
    let (url, requests) = mock_http(vec![
        success(1),
        success(2),
        (400, "secret vendor error".into()),
    ]);
    let grant = grant(&app(&url), "a", Arc::default());
    grant.exchange(&state(&grant), "code").await.unwrap();
    let first = grant.access_token().await.unwrap();
    grant.invalidate(first.as_str()).await.unwrap();
    let clone = grant.clone();
    let (left, right) = tokio::join!(grant.access_token(), clone.access_token());
    let next = left.unwrap();
    assert_eq!(next, right.unwrap());
    assert_ne!(first, next);
    grant.invalidate(first.as_str()).await.unwrap();
    assert_eq!(grant.access_token().await.unwrap(), next);
    grant.invalidate(next.as_str()).await.unwrap();
    assert_eq!(grant.access_token().await, Err(OAuthError::ConsentRequired));
    assert_eq!(grant.access_token().await, Err(OAuthError::ConsentRequired));
    let requests = requests.try_iter().collect::<Vec<_>>();
    assert_eq!(requests.len(), 3);
    assert!(requests[1].contains("grant_type=refresh_token&refresh_token=refresh-1"));
    assert!(requests[2].contains("grant_type=refresh_token&refresh_token=refresh-2"));
}

#[tokio::test]
async fn both_clients_share_bearer_and_disconnect_without_legacy_fallback() {
    let (url, auth) = mock_http(vec![success(1), success(2)]);
    let grant = grant(&app(&url), "a", Arc::default());
    grant.exchange(&state(&grant), "code").await.unwrap();
    let (origin, requests) = mock_http(vec![
        (200, "{}".into()),
        (401, "{}".into()),
        (200, "{}".into()),
        (403, "{}".into()),
    ]);
    let grants = BTreeMap::from([(store(), grant.clone())]);
    let local = Origin::fixture(&origin).unwrap();
    let seller = OzonClient::oauth_at(local, TIMEOUT, grants.clone()).unwrap();
    let performance = PerformanceClient::oauth_at(local, TIMEOUT, grants).unwrap();
    seller
        .post(&store(), "/v3/product/list", json!({}))
        .await
        .unwrap();
    performance.limits(&store()).await.unwrap();
    let err = seller
        .post(&store(), "/v3/product/list", json!({}))
        .await
        .unwrap_err();
    assert!(matches!(err, OzonError::Forbidden { .. }));
    assert_eq!(auth.try_iter().count(), 2);
    let attempts = requests.try_iter().collect::<Vec<_>>();
    assert_eq!(attempts.len(), 4);
    for request in &attempts {
        let lower = request.to_ascii_lowercase();
        assert!(lower.contains("authorization: bearer header."));
        assert!(!lower.contains("client-id:") && !lower.contains("api-key:"));
        assert!(!lower.contains("secret") && !lower.contains("refresh-"));
    }
    grant.revoke().await.unwrap();
    assert!(matches!(
        seller.post(&store(), "/v3/product/list", json!({})).await,
        Err(OzonError::ConsentUnavailable)
    ));
    assert!(matches!(
        performance.limits(&store()).await,
        Err(PerformanceError::ConsentUnavailable)
    ));
}

#[tokio::test]
async fn rotation_needs_durable_retirement_before_any_http_exchange() {
    struct Frozen(String);
    impl TokenStore for Frozen {
        fn load(&self, _: &str) -> Result<Option<String>, OAuthError> {
            Ok(Some(self.0.clone()))
        }
        fn save(&self, _: &str, _: Option<&str>) -> Result<(), OAuthError> {
            Err(OAuthError::Storage)
        }
    }

    let (url, requests) = mock_http(vec![success(1), success(2)]);
    let app = app(&url);
    let memory = Arc::new(Memory::default());
    let original = grant(&app, "a", memory.clone());
    original.exchange(&state(&original), "code").await.unwrap();
    let mut record: Value =
        serde_json::from_str(&memory.load(&original.0.key).unwrap().unwrap()).unwrap();
    record["expires_at"] = json!(Utc::now().timestamp() + 15);
    let frozen = app
        .grant("a", store(), "123", Arc::new(Frozen(record.to_string())))
        .unwrap();
    assert_eq!(frozen.access_token().await, Err(OAuthError::Storage));
    assert_eq!(requests.try_iter().count(), 1);
    memory
        .save(&original.0.key, Some(&record.to_string()))
        .unwrap();
    original.access_token().await.unwrap();
    assert!(
        requests
            .try_recv()
            .unwrap()
            .contains("refresh_token=refresh-1")
    );
}

#[tokio::test]
async fn token_endpoint_failures_never_include_opaque_values_or_retry() {
    for (status, body) in [
        (403, "vendor-sensitive-text".to_owned()),
        (502, "vendor-sensitive-text".to_owned()),
        (200, "x".repeat(70_000)),
        (200, "not json".to_owned()),
    ] {
        let (url, requests) = mock_http(vec![(status, body)]);
        let grant = grant(&app(&url), "a", Arc::default());
        let err = grant
            .exchange(&state(&grant), "sensitive-code")
            .await
            .unwrap_err();
        let message = format!("{err} {err:?}");
        assert!(!message.contains("secret") && !message.contains("sensitive"));
        assert_eq!(requests.try_iter().count(), 1);
        assert_eq!(grant.access_token().await, Err(OAuthError::ConsentRequired));
    }
}

#[tokio::test]
#[ignore = "requires the isolated reporting PostgreSQL fixture"]
async fn cooldown_arriving_during_oauth_refresh_prevents_dispatch() {
    use mcp_transport::{
        marketplace_quota::{QuotaError, QuotaKey, SharedQuota},
        test_support::mock_http_with_hook,
    };
    let db = std::env::var("POSITION_REPOSITORY_TEST_COLLECTOR_URL").unwrap();
    let peer = SharedQuota::from_database_url(&db);
    peer.preflight().await.unwrap();
    let (release, wait) = std::sync::mpsc::channel();
    let (entered, refresh) = tokio::sync::oneshot::channel();
    let mut entered = Some(entered);
    let (url, auth) = mock_http_with_hook(vec![success(1), success(2)], move |index| {
        if index == 1 {
            entered.take().unwrap().send(()).unwrap();
            wait.recv_timeout(TIMEOUT).unwrap();
        }
    });
    let grant = grant(&app(&url), "a", Arc::default());
    grant.exchange(&state(&grant), "code").await.unwrap();
    grant
        .invalidate(grant.access_token().await.unwrap().as_str())
        .await
        .unwrap();
    let wire = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let local = Origin::fixture(&format!("http://{}", wire.local_addr().unwrap())).unwrap();
    let seller = OzonClient::oauth_at(local, TIMEOUT, BTreeMap::from([(store(), grant)]))
        .unwrap()
        .with_shared_quota(SharedQuota::from_database_url(&db));
    let key = QuotaKey::ozon_seller("123", "api").unwrap();
    let change = async {
        tokio::time::timeout(TIMEOUT, refresh)
            .await
            .unwrap()
            .unwrap();
        peer.defer(&key, Duration::from_secs(10)).await.unwrap();
        release.send(()).unwrap();
    };
    let id = store();
    let request = async {
        tokio::select! {
            response=seller.post(&id,"/v3/product/list",json!({}))=>response,
            _=wire.accept()=>panic!("request ignored a cooldown installed during token refresh"),
        }
    };
    let (result, ()) = tokio::join!(request, change);
    assert!(matches!(
        result,
        Err(OzonError::SharedQuota(QuotaError::Limited { .. }))
    ));
    assert_eq!(auth.try_iter().count(), 2);
}

#[tokio::test]
async fn versioned_token_store_caches_valid_tokens_and_invalidates_on_revoke() {
    use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};

    struct VersionedStore {
        entries: Mutex<BTreeMap<String, String>>,
        generation: AtomicU64,
        loads: AtomicUsize,
    }
    impl TokenStore for VersionedStore {
        fn load(&self, key: &str) -> Result<Option<String>, OAuthError> {
            self.loads.fetch_add(1, Ordering::SeqCst);
            Ok(self.entries.lock().unwrap().get(key).cloned())
        }
        fn save(&self, key: &str, value: Option<&str>) -> Result<(), OAuthError> {
            let mut map = self.entries.lock().unwrap();
            match value {
                Some(v) => {
                    map.insert(key.to_owned(), v.to_owned());
                }
                None => {
                    map.remove(key);
                }
            }
            drop(map);
            self.generation.fetch_add(1, Ordering::AcqRel);
            Ok(())
        }
        fn version(&self, _key: &str) -> Option<u64> {
            Some(self.generation.load(Ordering::Acquire))
        }
    }

    let (url, _mock) = mock_http(vec![success(1)]);
    let storage = Arc::new(VersionedStore {
        entries: Mutex::new(BTreeMap::new()),
        generation: AtomicU64::new(1),
        loads: AtomicUsize::new(0),
    });
    let oauth = app(&url);
    let primary = oauth
        .grant(
            "north",
            store(),
            "123",
            Arc::clone(&storage) as Arc<dyn TokenStore>,
        )
        .unwrap();
    let sibling = oauth
        .grant(
            "north",
            store(),
            "123",
            Arc::clone(&storage) as Arc<dyn TokenStore>,
        )
        .unwrap();
    primary.exchange(&state(&primary), "code").await.unwrap();

    // Repeated concurrent reads must hit the in-memory cache without re-reading storage.
    let first = primary.access_token().await.unwrap();
    for _ in 0..8 {
        let next = primary.access_token().await.unwrap();
        assert_eq!(next.as_str(), first.as_str());
    }
    assert!(
        storage.loads.load(Ordering::SeqCst) <= 1,
        "expected <= 1 storage load for cached valid token, got {}",
        storage.loads.load(Ordering::SeqCst)
    );

    // Revoking through a sibling grant sharing the same store must immediately invalidate
    // and drop the cached Arc<SecretToken> on the failed lookup so it is zeroized.
    let weak = Arc::downgrade(&first);
    drop(first);
    sibling.revoke().await.unwrap();
    assert_eq!(
        primary.access_token().await,
        Err(OAuthError::ConsentRequired)
    );
    assert!(
        weak.upgrade().is_none(),
        "revoked SecretToken must be evicted from cached_token on miss"
    );
}

#[tokio::test]
async fn issue_does_not_cache_token_when_concurrent_revocation_advances_version() {
    use std::sync::atomic::{AtomicU64, Ordering};

    struct RacingRevokeStore {
        generation: AtomicU64,
    }
    impl TokenStore for RacingRevokeStore {
        fn load(&self, _key: &str) -> Result<Option<String>, OAuthError> {
            Ok(None)
        }
        fn save(&self, _key: &str, _value: Option<&str>) -> Result<(), OAuthError> {
            // Simulate save (+1) immediately followed by a concurrent external revoke (+1).
            self.generation.fetch_add(2, Ordering::AcqRel);
            Ok(())
        }
        fn version(&self, _key: &str) -> Option<u64> {
            Some(self.generation.load(Ordering::Acquire))
        }
    }

    let (url, _mock) = mock_http(vec![success(1)]);
    let storage = Arc::new(RacingRevokeStore {
        generation: AtomicU64::new(1),
    });
    let grant = app(&url)
        .grant(
            "north",
            store(),
            "123",
            Arc::clone(&storage) as Arc<dyn TokenStore>,
        )
        .unwrap();
    grant.exchange(&state(&grant), "code").await.unwrap();

    // Because an external revocation raced with save(), the token must not be
    // cached under the post-revocation generation.
    assert_eq!(grant.access_token().await, Err(OAuthError::ConsentRequired));
}

mod storage;
