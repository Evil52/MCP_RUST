use super::*;
use crate::{config::RegistrySource, http::build_router, server::OzonMcp};
use axum::{
    Router,
    body::Body,
    http::{Request, StatusCode},
};
use mcp_ozon_client::ozon::OzonClient;
use mcp_transport::{marketplace_quota::SharedQuota, meter::Budget};
use std::{num::NonZeroUsize, time::Duration};
use tower::ServiceExt as _;

fn router(meter: &Arc<Meter>, quota: SharedQuota) -> Router {
    let path = meter.vault.dir().join("access.json");
    fs::write(
        &path,
        include_bytes!("../../../../config/access.commercial.example.json"),
    )
    .unwrap();
    let client = OzonClient::new_for_test(
        "http://127.0.0.1:1",
        Duration::from_secs(2),
        BTreeMap::new(),
    )
    .unwrap()
    .with_shared_quota(quota)
    .with_budget(Budget::new(Arc::clone(meter) as Arc<dyn Admission>));
    let server = OzonMcp::new(client, "admin".into(), RegistrySource::new(&path).unwrap());
    build_router(server, NonZeroUsize::new(4).unwrap())
}

async fn probe(app: &Router, path: &str) -> StatusCode {
    app.clone()
        .oneshot(
            Request::builder()
                .uri(path)
                .header("host", "localhost")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap()
        .status()
}

#[tokio::test]
async fn ledger_io_failure_withdraws_readiness_but_normal_budget_denials_do_not() {
    let f = Fixture::new();
    let meter = Arc::new(provision(&f, policy()));
    let app = router(&meter, SharedQuota::from_env());
    assert!(!meter.admit("wb", "one", PAID));
    assert!(meter.admit("wb", "one", FREE));
    assert_eq!(probe(&app, "/readyz").await, StatusCode::OK);
    let path = f.record(SLOT);
    let saved = path.with_extension("saved");
    fs::rename(&path, &saved).unwrap();
    fs::create_dir(&path).unwrap();
    assert!(!meter.admit("wb", "one", FREE));
    fs::remove_dir(&path).unwrap();
    fs::rename(saved, &path).unwrap();
    assert_eq!(probe(&app, "/livez").await, StatusCode::OK);
    for route in ["/readyz", "/health"] {
        assert_eq!(probe(&app, route).await, StatusCode::SERVICE_UNAVAILABLE);
    }
    drop(app);
    drop(meter);
    let restarted = Arc::new(Meter::open(policy(), accounts(), Arc::new(f.open())).unwrap());
    assert_eq!(persisted(&restarted).entries[0].total.requests, 1);
    let app = router(&restarted, SharedQuota::from_env());
    assert_eq!(probe(&app, "/readyz").await, StatusCode::OK);
}

#[tokio::test]
async fn missing_snapshot_withdraws_readiness_before_any_attempt_without_writing() {
    let f = Fixture::new();
    let meter = Arc::new(provision(&f, policy()));
    let app = router(&meter, SharedQuota::from_env());
    assert_eq!(probe(&app, "/readyz").await, StatusCode::OK);
    let path = f.record(SLOT);
    let saved = path.with_extension("saved");
    fs::rename(&path, &saved).unwrap();
    assert_eq!(probe(&app, "/livez").await, StatusCode::OK);
    for route in ["/readyz", "/health"] {
        assert_eq!(probe(&app, route).await, StatusCode::SERVICE_UNAVAILABLE);
    }
    assert!(!path.exists());
    fs::rename(saved, &path).unwrap();
    assert_eq!(probe(&app, "/readyz").await, StatusCode::OK);
    assert!(persisted(&meter).entries.is_empty());
}

#[tokio::test]
async fn shortened_snapshot_is_detected_before_dispatch_and_never_replaced() {
    let f = Fixture::new();
    let meter = Arc::new(provision(&f, policy()));
    let app = router(&meter, SharedQuota::from_env());
    assert!(meter.admit("wb", "one", FREE));
    let path = f.record(SLOT);
    let len = fs::metadata(&path).unwrap().len() - 1;
    fs::OpenOptions::new()
        .write(true)
        .open(&path)
        .unwrap()
        .set_len(len)
        .unwrap();
    assert_eq!(
        probe(&app, "/readyz").await,
        StatusCode::SERVICE_UNAVAILABLE
    );
    assert!(!meter.admit("wb", "one", FREE));
    assert_eq!(fs::metadata(path).unwrap().len(), len);
}

#[test]
fn missing_snapshot_is_never_recreated_by_a_reservation() {
    let f = Fixture::new();
    let meter = provision(&f, policy());
    assert!(meter.admit("wb", "one", FREE));
    let path = f.record(SLOT);
    let saved = path.with_extension("saved");
    fs::rename(&path, &saved).unwrap();
    assert!(!meter.admit("wb", "one", FREE));
    assert!(!path.exists());
    fs::rename(saved, &path).unwrap();
    assert!(!meter.is_available());
    assert_eq!(persisted(&meter).entries[0].total.requests, 1);
}

#[tokio::test]
async fn unavailable_quota_withdraws_readiness_without_a_reservation() {
    let f = Fixture::new();
    let meter = Arc::new(provision(&f, policy()));
    let app = router(&meter, SharedQuota::from_database_url("invalid-quota-url"));
    assert_eq!(probe(&app, "/livez").await, StatusCode::OK);
    assert_eq!(
        probe(&app, "/readyz").await,
        StatusCode::SERVICE_UNAVAILABLE
    );
    assert!(persisted(&meter).entries.is_empty());
}

#[test]
fn separate_wb_rates_do_not_reprice_or_reset_historical_downloads() {
    const LEGACY: &str = "analytics:/api/v2/nm-report/downloads";
    const STATUS: &str = "analytics:GET:/api/v2/nm-report/downloads";
    const CREATE: &str = "analytics:POST:/api/v2/nm-report/downloads";
    let f = Fixture::new();
    let mut p = policy();
    p.allow_paid = true;
    let rate = |price| Rate {
        units_per_request: 1,
        kopecks_per_unit: Some(price),
    };
    p.rates.insert(format!("wb:{LEGACY}"), rate(12));
    let m = provision(&f, p);
    let date = day("2026-03-08");
    assert!(m.reserve_at(date, "wb", "one", LEGACY).is_some());
    for operation in [STATUS, CREATE] {
        assert!(m.reserve_at(date, "wb", "one", operation).is_none());
    }
    drop(m);
    let mut next = policy();
    next.version = "split".to_owned();
    next.allow_paid = true;
    next.max_daily_kopecks = 19;
    next.rates.insert(format!("wb:{STATUS}"), rate(2));
    next.rates.insert(format!("wb:{CREATE}"), rate(5));
    let m = Meter::open(next, accounts(), Arc::new(f.open())).unwrap();
    assert!(m.reserve_at(date, "wb", "one", STATUS).is_some());
    assert!(m.reserve_at(date, "wb", "one", CREATE).is_some());
    assert!(m.reserve_at(date, "wb", "one", STATUS).is_none());
    let ledger = persisted(&m);
    assert_eq!(
        ledger
            .entries
            .iter()
            .map(|b| b.total.kopecks)
            .collect::<Vec<_>>(),
        [12, 2, 5]
    );
    assert_eq!(ledger.totals(date).unwrap().1.kopecks, 19);
}

#[test]
fn usage_warns_before_capacity_and_an_oversized_write_preserves_the_last_snapshot() {
    let f = Fixture::new();
    let date = day("2026-03-08");
    let vault = Arc::new(f.open());
    let mut ledger = Ledger::default();
    let historical = |id| Bucket {
        day: day("2026-02-01"),
        account: format!("store-{id:06}"),
        route: "wb:/demo/previous".into(),
        version: "v1".into(),
        total: Totals {
            requests: 1,
            units: 1,
            kopecks: 3,
        },
    };
    let bytes_per_entry = serde_json::to_vec(&historical(0)).unwrap().len() + 1;
    let limit = 8 * 1024 * 1024;
    let count = (limit - serde_json::to_vec(&ledger).unwrap().len()) / bytes_per_entry;
    ledger.entries = (0..count).map(historical).collect();
    let bytes = serde_json::to_vec(&ledger).unwrap();
    vault.put(SLOT, &bytes).unwrap();
    let mut current = policy();
    let endpoint = format!("analytics:/{}", "x".repeat(215));
    current.rates.insert(
        format!("wb:{endpoint}"),
        Rate {
            units_per_request: 1,
            kopecks_per_unit: Some(0),
        },
    );
    let meter = Meter::open(current, accounts(), vault).unwrap();
    let snapshot = snapshot_at(&f, &policy(), date);
    assert_eq!(snapshot["ledger_bytes"], bytes.len());
    assert_eq!(snapshot["ledger_limit_bytes"], limit);
    assert_eq!(snapshot["ledger_at_least_80_percent"], true);
    drop(snapshot);
    assert!(meter.reserve_at(date, "wb", "one", &endpoint).is_none());
    assert!(!meter.is_available());
    assert!(meter.vault.load_bytes(SLOT).unwrap().unwrap().as_slice() == bytes.as_slice());
}

#[tokio::test]
#[ignore = "requires isolated position PostgreSQL"]
async fn readiness_during_reservation_does_not_wait_for_billing_storage() {
    use mcp_transport::marketplace_quota::QuotaKey;
    use std::sync::mpsc;
    use tokio::{sync::Notify, time::timeout};
    struct Barrier {
        entered: Notify,
        resume: Mutex<mpsc::Receiver<()>>,
        actual: Arc<Meter>,
    }
    impl Admission for Barrier {
        fn admit(&self, market: &str, account: &str, endpoint: &str) -> bool {
            self.entered.notify_one();
            self.resume
                .lock()
                .unwrap()
                .recv_timeout(Duration::from_secs(5))
                .unwrap();
            self.actual.admit(market, account, endpoint)
        }
    }
    let db = std::env::var("POSITION_REPOSITORY_TEST_COLLECTOR_URL").unwrap();
    let first = SharedQuota::from_database_url(&db);
    let other = SharedQuota::from_database_url(&db);
    let f = Fixture::new();
    let meter = Arc::new(provision(&f, policy()));
    let app = router(&meter, first.clone());
    let control = router(&meter, other);
    let before = probe(&app, "/readyz").await;
    assert_eq!(before, StatusCode::OK);
    assert_eq!(probe(&control, "/readyz").await, StatusCode::OK);
    let (release, rx) = mpsc::channel();
    let barrier = Arc::new(Barrier {
        entered: Notify::new(),
        resume: Mutex::new(rx),
        actual: Arc::clone(&meter),
    });
    let budget = Budget::new(Arc::clone(&barrier) as Arc<dyn Admission>);
    let key = QuotaKey::wb_service("55555555-5555-4555-8555-555555555555", "api").unwrap();
    let slots = [(&key, Duration::from_secs(1))];
    let (admitted, (delayed, healthy)) = tokio::join!(
        first.admit_metered(&slots, budget.charge("wb", "one", FREE)),
        async {
            timeout(Duration::from_secs(3), barrier.entered.notified())
                .await
                .unwrap();

            let (delayed, healthy) =
                tokio::join!(probe(&app, "/readyz"), probe(&control, "/readyz"));

            release.send(()).unwrap();
            (delayed, healthy)
        }
    );
    assert!(admitted.unwrap());
    assert_eq!(healthy, StatusCode::OK);
    assert_eq!(delayed, StatusCode::OK);
}

#[tokio::test]
async fn confirmed_veto_reverses_one_exact_charge_and_preserves_other_buckets() {
    let f = Fixture::new();
    let mut paid = policy();
    paid.allow_paid = true;
    let meter = Arc::new(provision(&f, paid));
    let budget = Budget::new(Arc::clone(&meter) as Arc<dyn Admission>);
    assert!(budget.reserve("wb", "one", PAID).await);
    assert!(budget.reserve("wb", "two", FREE).await);
    let reversed = {
        let receipt = budget.charge("wb", "one", PAID).prepare().await.unwrap();
        assert_eq!(persisted(&meter).entries[0].total.requests, 2);
        receipt.cancel_before_send().await
    };
    assert!(reversed);
    let ledger = persisted(&meter);
    assert_eq!(ledger.entries.len(), 2);
    let remaining = ledger.entries[0].total;
    assert_eq!(
        (remaining.requests, remaining.units, remaining.kopecks),
        (1, 2, 10)
    );
    assert_eq!(ledger.entries[1].account, "two");
    assert!(
        budget
            .charge("ozon", "three", FREE)
            .prepare()
            .await
            .unwrap()
            .cancel_before_send()
            .await
    );
    assert_eq!(persisted(&meter).entries.len(), 2);
    // An ambiguous outcome must stay charged, including across restart.
    drop(budget.charge("wb", "one", PAID).prepare().await.unwrap());
    drop(budget);
    drop(meter);
    let restarted = Meter::open(policy(), accounts(), Arc::new(f.open())).unwrap();
    assert_eq!(persisted(&restarted).entries[0].total.kopecks, 20);
}

#[tokio::test]
async fn failed_reversal_withdraws_readiness_and_keeps_the_last_durable_charge() {
    let f = Fixture::new();
    let meter = Arc::new(provision(&f, policy()));
    let budget = Budget::new(Arc::clone(&meter) as Arc<dyn Admission>);
    let path = f.record(SLOT);
    let saved = path.with_extension("saved");
    let reversed = {
        let receipt = budget.charge("wb", "one", FREE).prepare().await.unwrap();
        fs::rename(&path, &saved).unwrap();
        fs::create_dir(&path).unwrap();
        receipt.cancel_before_send().await
    };
    assert!(!reversed);
    fs::remove_dir(&path).unwrap();
    fs::rename(saved, &path).unwrap();
    assert!(!budget.is_available());
    assert!(!budget.reserve("wb", "one", FREE).await);
    assert_eq!(persisted(&meter).entries[0].total.requests, 1);
}
