use super::*;
use crate::wb::{
    BaseUrls, EndpointPolicy, Method, PRODUCT_CARDS_PATH, PRODUCT_PRICES_PATH, RequestClass,
    SELLER_WAREHOUSES_PATH,
    test_support::{raw_http, raw_response},
};
use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use serde_json::{Value, json};
use std::sync::Arc;

const SID: &str = "11111111-1111-4111-8111-111111111111";
const OTHER: &str = "22222222-2222-4222-8222-222222222222";
const ASID: &str = "33333333-3333-7333-8333-333333333333";
const EXP: i64 = 4_102_444_800;

fn jwt(claims: &Value) -> String {
    format!(
        "{}.{}.{}",
        URL_SAFE_NO_PAD.encode(br#"{"alg":"ES256","typ":"JWT"}"#),
        URL_SAFE_NO_PAD.encode(claims.to_string()),
        URL_SAFE_NO_PAD.encode([0_u8; 64])
    )
}

fn seller(acc: u8) -> Value {
    let mut claims = json!({"sid": SID, "exp": EXP,"acc":acc, "s":READ_ONLY | 0x3ffe, "t":acc==2});
    if acc == 3 {
        claims["for"] = json!("self");
    }
    if acc == 4 {
        claims["for"] = json!(format!("asid:{ASID}"));
    }
    claims
}

fn secret() -> String {
    jwt(&json!({"typ":2, "asid":ASID, "exp":EXP-100}))
}

fn binding(acc: u8) -> WbAccess {
    binding_for(acc, SID)
}

fn binding_for(acc: u8, sid: &str) -> WbAccess {
    let mut claims = seller(acc);
    claims["sid"] = json!(sid);
    let token = jwt(&claims);
    match acc {
        1 => WbAccess::cloud(token, sid, None, None),
        2 => WbAccess::sandbox(token),
        3 => WbAccess::personal(token, sid),
        _ => WbAccess::cloud(token, sid, Some(ASID), Some(&secret())),
    }
    .unwrap()
}

fn client(access: WbAccess) -> WbClient {
    WbClient::from_access(
        Duration::from_secs(3),
        BTreeMap::from([("store".into(), access)]),
    )
    .unwrap()
}

#[test]
fn local_diagnostics_disclose_only_expiration_and_missing_categories() {
    let mut claims = seller(3);
    claims["s"] = json!(READ_ONLY | (1 << 1));
    let client = client(WbAccess::personal(jwt(&claims), SID).unwrap());
    let (expiry, missing) = client.token_diagnostics("store").unwrap();
    assert_eq!(expiry.timestamp(), EXP);
    assert!(missing.contains(&"finance"));
    assert!(!missing.contains(&"content"));
    assert!(client.token_diagnostics("other").is_none());
}

#[test]
fn no_cross_deployment_downgrades_or_token_confusion() {
    for acc in 1..=5 {
        let token = jwt(&seller(acc));
        assert_eq!(WbAccess::personal(token.clone(), SID).is_ok(), acc == 3);
        assert_eq!(
            WbAccess::cloud(token.clone(), SID, None, None).is_ok(),
            acc == 1
        );
        assert_eq!(
            WbAccess::cloud(token.clone(), SID, Some(ASID), Some(&secret())).is_ok(),
            matches!(acc, 1 | 4)
        );
        assert_eq!(WbAccess::sandbox(token.clone()).is_ok(), acc == 2);
        let legacy = WbClient::new(
            Duration::from_secs(1),
            BTreeMap::from([("store".into(), WbCredentials { token })]),
        );
        let endpoint = EndpointPolicy::for_request(&Method::GET, SELLER_WAREHOUSES_PATH).unwrap();
        assert_eq!(legacy.endpoint_base("store", endpoint).is_ok(), acc == 3);
    }
    for (first, second) in [(1, 2), (2, 3), (3, 4), (1, 4), (3, 3)] {
        let sid = if first == second { SID } else { OTHER };
        let accounts = BTreeMap::from([
            ("a".into(), binding(first)),
            ("b".into(), binding_for(second, sid)),
        ]);
        assert!(WbClient::from_access(Duration::from_secs(1), accounts).is_err());
    }
}

#[test]
fn malformed_expired_writable_or_conflicting_claims_fail_closed() {
    let token = jwt(&seller(3));
    assert!(WbAccess::validate_personal(&token, None).is_ok());
    assert!(WbAccess::validate_personal(&token, Some(OTHER)).is_err());
    for bad in [
        "opaque".to_owned(),
        format!("{token}."),
        format!("{token}\r\n"),
        "a".repeat(16_385),
    ] {
        assert!(WbAccess::personal(bad, SID).is_err());
    }
    for (key, value) in [
        ("t", json!(true)),
        ("s", json!(16)),
        ("sid", json!("invalid")),
        ("exp", json!(0)),
        ("for", json!("other")),
    ] {
        let mut bad = seller(3);
        bad[key] = value;
        assert!(WbAccess::validate_personal(&jwt(&bad), None).is_err());
        bad.as_object_mut().unwrap().remove(key);
        assert!(WbAccess::validate_personal(&jwt(&bad), None).is_err());
    }
    let mut test = seller(2);
    test["t"] = json!(false);
    assert!(WbAccess::sandbox(jwt(&test)).is_err());
    let mut base = seller(1);
    base["for"] = Value::Null;
    assert!(WbAccess::cloud(jwt(&base), SID, None, None).is_err());
}

#[test]
fn cloud_checks_both_credentials_before_dispatch_and_retries() {
    assert!(WbAccess::validate_service_secret(ASID, &secret()).is_ok());
    assert!(WbAccess::validate_service_secret(OTHER, &secret()).is_err());
    let token = jwt(&seller(4));
    for acc in [1, 4] {
        let t = jwt(&seller(acc));
        assert!(WbAccess::cloud(t.clone(), SID, Some(ASID), None).is_err());
        assert!(WbAccess::cloud(t.clone(), SID, None, Some(&secret())).is_err());
        assert!(WbAccess::cloud(t, OTHER, Some(ASID), Some(&secret())).is_err());
    }
    let mut bad = seller(4);
    bad["for"] = json!(format!("asid:{OTHER}"));
    assert!(WbAccess::cloud(jwt(&bad), SID, Some(ASID), Some(&secret())).is_err());
    for claims in [
        json!({"typ":1,"asid":ASID,"exp":EXP}),
        json!({"typ":2,"asid":OTHER,"exp":EXP}),
        json!({"typ":2,"asid":ASID,"exp":0}),
    ] {
        let bad = jwt(&claims);
        let err = WbAccess::cloud(token.clone(), SID, Some(ASID), Some(&bad)).unwrap_err();
        assert!(!format!("{err:?}").contains(&bad));
    }
    let mut access = binding(4);
    assert_eq!(access.policy.expires_at, EXP - 100);
    assert!(
        access
            .policy
            .service
            .as_ref()
            .unwrap()
            .secret
            .is_sensitive()
    );
    access.policy.expires_at = 0;
    let c = client(access);
    let request = c.http.get("http://127.0.0.1:1");
    assert!(c.authorize_attempt("store", request).is_err());
}

#[test]
fn sandbox_cannot_fall_back_to_production_and_base_has_reduced_scope() {
    let sandbox = client(binding(2));
    for (method, path, host) in [
        (
            Method::GET,
            SELLER_WAREHOUSES_PATH,
            "https://marketplace-api-sandbox.wildberries.ru",
        ),
        (
            Method::POST,
            "/api/v3/stocks/123",
            "https://marketplace-api-sandbox.wildberries.ru",
        ),
        (
            Method::GET,
            PRODUCT_PRICES_PATH,
            "https://discounts-prices-api-sandbox.wildberries.ru",
        ),
        (
            Method::POST,
            PRODUCT_CARDS_PATH,
            "https://content-api-sandbox.wildberries.ru",
        ),
    ] {
        let policy = EndpointPolicy::for_request(&method, path).unwrap();
        assert_eq!(sandbox.endpoint_base("store", policy).unwrap(), host);
    }
    let ping = EndpointPolicy::for_request(&Method::GET, "/ping").unwrap();
    assert!(sandbox.endpoint_base("store", ping).is_err());
    assert!(client(binding(1)).endpoint_base("store", ping).is_err());
    let mut restricted = seller(4);
    restricted["s"] = json!(READ_ONLY | (1 << 4));
    let c = client(WbAccess::cloud(jwt(&restricted), SID, Some(ASID), Some(&secret())).unwrap());
    assert!(c.endpoint_base("store", ping).is_err());
}

#[test]
fn pacing_is_bound_to_registration_and_service_not_to_each_seller() {
    let class = RequestClass::SellerInventory;
    for (acc, ms) in [(1, 5000), (2, 1000), (3, 250), (4, 2000)] {
        let interval =
            client(binding(acc)).access_interval("store", class, Duration::from_millis(250));
        assert_eq!(interval, Duration::from_millis(ms));
    }
    let mut claims = seller(1);
    claims["sid"] = json!(OTHER);
    let registered = WbAccess::cloud(jwt(&claims), OTHER, Some(ASID), Some(&secret())).unwrap();
    let accounts = BTreeMap::from([("a".into(), binding(4)), ("b".into(), registered)]);
    let c = WbClient::from_access(Duration::from_secs(1), accounts).unwrap();
    assert!(Arc::ptr_eq(&c.limiters["a"], &c.limiters["b"]));
}

#[tokio::test]
async fn wire_headers_are_sensitive_and_bound_to_registered_service_only() {
    for (acc, registered) in [(1, false), (1, true), (3, false), (4, true)] {
        let token = jwt(&seller(acc));
        let secret = secret();
        let access = if registered {
            WbAccess::cloud(token.clone(), SID, Some(ASID), Some(&secret)).unwrap()
        } else {
            binding(acc)
        };
        let mut c = client(access);
        let debug = format!("{c:?}");
        assert!(!debug.contains(&token) && !debug.contains(&secret));
        let (base, requests, task) = raw_http(vec![raw_response(200, "", b"[]")]);
        c.base_urls = BaseUrls::for_test(&base, &base);
        c.seller_warehouses("store").await.unwrap();
        let wire = String::from_utf8(requests.recv().unwrap()).unwrap();
        assert!(wire.contains(&format!("authorization: Bearer {token}\r\n")));
        assert_eq!(
            wire.contains(&format!("x-client-secret: {secret}\r\n")),
            registered
        );
        assert_eq!(
            wire.matches("x-client-secret:").count(),
            usize::from(registered)
        );
        task.join().unwrap();
    }
}

#[tokio::test]
#[ignore = "requires the isolated reporting PostgreSQL fixture"]
async fn denied_order_feed_leaves_the_service_slot_for_another_seller() {
    use mcp_transport::{
        marketplace_quota::SharedQuota,
        meter::{Admission, Budget},
    };
    struct Limit(bool);
    impl Admission for Limit {
        fn admit(&self, _: &str, _: &str, _: &str) -> bool {
            self.0
        }
    }
    let db = std::env::var("POSITION_REPOSITORY_TEST_COLLECTOR_URL").unwrap();
    let (base, requests, task) = raw_http(vec![raw_response(200, "", b"{}")]);
    let build = |sid, allow| {
        let mut c = client(binding_for(4, sid));
        c.base_urls = BaseUrls::for_test(&base, &base);
        c.with_shared_quota(SharedQuota::from_database_url(&db))
            .with_budget(Budget::new(Arc::new(Limit(allow))))
    };
    let a = build(SID, false);
    let b = build(OTHER, true);
    let now = chrono::Utc::now();
    let query = serde_json::from_value(json!({
        "date_from":(now-chrono::Duration::hours(2)).to_rfc3339(),
        "date_to":(now-chrono::Duration::hours(1)).to_rfc3339()
    }))
    .unwrap();
    assert!(matches!(
        a.order_feed("store", &query).await,
        Err(WbError::InvalidArguments {
            field: "wb_budget_denied"
        })
    ));
    assert!(requests.try_recv().is_err());
    b.order_feed("store", &query).await.unwrap();
    task.join().unwrap();
    assert_eq!(requests.try_iter().count(), 1);
    assert!(matches!(
        a.order_feed("store", &query).await,
        Err(WbError::LocalRateLimited { .. })
    ));
}

#[tokio::test]
async fn expired_access_at_dispatch_keeps_the_budget_and_local_interval_free() {
    use crate::wb::{AttemptContext, TokioInstant, bearer_authorization};
    use mcp_transport::meter::{Admission, Budget, Reservation};
    use std::sync::atomic::{AtomicUsize, Ordering};

    struct Charges(AtomicUsize);
    impl Admission for Charges {
        fn admit(&self, _: &str, _: &str, _: &str) -> bool {
            self.0.fetch_add(1, Ordering::SeqCst);
            true
        }

        fn prepare(
            self: Arc<Self>,
            market: &'static str,
            account: Box<str>,
            endpoint: &'static str,
        ) -> Option<Reservation> {
            self.admit(market, &account, endpoint).then(|| {
                Reservation::reversible(move || {
                    self.0.fetch_sub(1, Ordering::SeqCst);
                    true
                })
            })
        }
    }

    // Model an already validated request whose authorization expired while waiting.
    let mut access = binding(4);
    access.policy.expires_at = 0;
    let charges = Arc::new(Charges(AtomicUsize::new(0)));
    let c = client(access).with_budget(Budget::new(Arc::clone(&charges) as Arc<dyn Admission>));
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    listener.set_nonblocking(true).unwrap();
    let url = format!(
        "http://{}{SELLER_WAREHOUSES_PATH}",
        listener.local_addr().unwrap()
    );
    let policy = EndpointPolicy::for_request(&Method::GET, SELLER_WAREHOUSES_PATH).unwrap();
    let context = AttemptContext {
        account: "store",
        deadline: TokioInstant::now() + Duration::from_secs(3),
        method: &Method::GET,
        endpoint: policy.label,
        request_class: policy.request_class,
        limiter: &c.limiters["store"],
        url: &url,
        authorization: &bearer_authorization(&c.accounts["store"].token).unwrap(),
        payload: None,
    };
    assert!(matches!(
        c.request_attempt(context, 1, false).await,
        Err(WbError::InvalidArguments { field: "wb_access" })
    ));
    assert_eq!(
        listener.accept().unwrap_err().kind(),
        std::io::ErrorKind::WouldBlock
    );
    assert_eq!(charges.0.load(Ordering::SeqCst), 0);
    assert_eq!(
        context.limiter.ready_in(context.request_class).await,
        Duration::ZERO
    );
}
