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
