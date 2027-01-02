use std::{fs, sync::Barrier, thread};

use serde_json::json;

use super::super::vault::tests::Fixture;
use super::*;

const PAID: &str = "/demo/paid";
const FREE: &str = "/demo/free";

fn policy() -> Policy {
    serde_json::from_value(json!({
        "version": "test-1",
        "max_daily_requests": 100,
        "max_monthly_requests": 1000,
        "max_daily_kopecks": 1000,
        "max_monthly_kopecks": 10000,
        "rates": {
            "wb:/demo/paid": {"units_per_request":2, "kopecks_per_unit":5},
            "wb:/demo/free": {"units_per_request":1, "kopecks_per_unit":0},
            "wb:/demo/missing": {"units_per_request":1},
            "wb:/demo/unknown": {"units_per_request":2, "kopecks_per_unit":null},
            "ozon:/demo/free": {"units_per_request":3, "kopecks_per_unit":0}
        }
    }))
    .unwrap()
}

fn accounts() -> Accounts {
    Accounts::from([
        ("wb", BTreeSet::from(["one".to_owned(), "two".to_owned()])),
        ("ozon", BTreeSet::from(["three".to_owned()])),
    ])
}

fn provision(f: &Fixture, policy: Policy) -> Meter {
    let v = Arc::new(f.open());
    Meter::initialize(&v).unwrap();
    Meter::open(policy, accounts(), v).unwrap()
}

fn persisted(meter: &Meter) -> Ledger {
    let bytes = meter.vault.load_bytes(SLOT).unwrap().unwrap();
    serde_json::from_slice(&bytes).unwrap()
}

fn day(ymd: &str) -> NaiveDate {
    ymd.parse().unwrap()
}

#[test]
fn no_paid_calls_by_default_and_no_implicit_free_price() {
    for paid in [false, true] {
        let f = Fixture::new();
        let mut p = policy();
        assert!(!p.allow_paid);
        p.allow_paid = paid;
        let m = provision(&f, p);
        for endpoint in [
            "/demo/missing",
            "/demo/unknown",
            "/not-configured",
            "/demo/free?key=x",
        ] {
            assert!(!m.admit("wb", "one", endpoint));
        }
        assert!(!m.admit("wb", "three", FREE));
        assert!(!m.admit("ozon", "one", FREE));
        assert!(!m.admit("wb", "other", FREE));
        assert!(persisted(&m).entries.is_empty());
        assert_eq!(m.admit("wb", "one", PAID), paid);
        assert!(m.admit("ozon", "three", FREE));
        let ledger = persisted(&m);
        assert_eq!(ledger.entries.len(), 1 + usize::from(paid));
        let free = ledger.entries.last().unwrap();
        assert_eq!(free.total.kopecks, 0);
        assert_eq!(free.total.units, 3);
    }
}

#[test]
fn daily_and_monthly_request_limits_are_shared_by_stores_and_reset_at_utc_boundaries() {
    let f = Fixture::new();
    let mut p = policy();
    p.max_daily_requests = 2;
    p.max_monthly_requests = 3;
    let m = provision(&f, p);
    let today = day("2025-12-30");
    let next = day("2025-12-31");
    let first = day("2026-01-01");
    assert!(m.reserve_at(today, "wb", "one", FREE).is_some());
    assert!(m.reserve_at(today, "ozon", "three", FREE).is_some());
    assert!(m.reserve_at(today, "wb", "two", FREE).is_none());
    assert!(m.reserve_at(next, "wb", "two", FREE).is_some());
    assert!(m.reserve_at(next, "ozon", "three", FREE).is_none());
    assert!(m.reserve_at(first, "wb", "one", FREE).is_some());
    assert!(m.reserve_at(next, "wb", "one", FREE).is_none());
    let ledger = persisted(&m);
    assert_eq!(ledger.entries.len(), 4);
    let (daily, monthly) = ledger.totals(first).unwrap();
    assert_eq!((daily.requests, monthly.requests), (1, 1));
    let february = day("2026-02-01");
    assert!(m.reserve_at(february, "wb", "one", FREE).is_some());
    assert_eq!(persisted(&m).entries.len(), 2);
}

#[test]
fn retry_and_tariff_change_after_restart_spend_the_same_budget() {
    let f = Fixture::new();
    let paid = || {
        let mut p = policy();
        p.allow_paid = true;
        p.max_daily_kopecks = 20;
        p.max_monthly_kopecks = 30;
        p
    };
    let m = provision(&f, paid());
    let today = day("2026-02-01");
    let next = day("2026-02-02");
    // A request that times out after admission can still be billed by the provider.
    for _ in 0..2 {
        assert!(m.reserve_at(today, "wb", "one", PAID).is_some());
    }
    let ledger = persisted(&m);
    assert_eq!(ledger.entries.len(), 1);
    let total = ledger.entries[0].total;
    assert_eq!((total.requests, total.units, total.kopecks), (2, 4, 20));
    drop(m);
    let mut p = paid();
    p.version = "test-2".to_owned();
    let reopened = Meter::open(p, accounts(), Arc::new(f.open())).unwrap();
    assert!(reopened.reserve_at(today, "wb", "one", PAID).is_none());
    assert!(reopened.reserve_at(next, "wb", "two", PAID).is_some());
    assert!(reopened.reserve_at(next, "wb", "one", PAID).is_none());
    let ledger = persisted(&reopened);
    assert_eq!(ledger.entries[0].version, "test-1");
    assert_eq!(ledger.entries[1].version, "test-2");
    let (daily, monthly) = ledger.totals(next).unwrap();
    assert_eq!((daily.kopecks, monthly.kopecks), (10, 30));
}

#[test]
fn warning_starts_at_eighty_percent_and_is_not_a_hard_limit() {
    let f = Fixture::new();
    let mut p = policy();
    p.allow_paid = true;
    p.max_monthly_kopecks = 50;
    let m = provision(&f, p);
    let date = day("2024-02-03");
    for n in 1..=5_u64 {
        assert!(m.reserve_at(date, "wb", "one", PAID).is_some());
        let usage = m.usage_at(date).unwrap();
        assert_eq!(usage["at_least_80_percent"], n >= 4);
        assert_eq!(usage["monthly"]["kopecks"], n * 10);
        assert_eq!(usage["daily"]["units"], n * 2);
        assert_eq!(usage["projected_month_kopecks"], (n * 10 * 29).div_ceil(3));
    }
    assert!(m.reserve_at(date, "wb", "one", PAID).is_none());
    assert!(m.reserve_at(date, "wb", "two", FREE).is_some());
    assert_eq!(m.usage_at(date).unwrap()["monthly"]["kopecks"], 50);
    assert!(m.usage_at(day("2024-02-02")).is_err());
}

#[test]
fn concurrent_reservations_cannot_overspend_the_last_few_calls() {
    const WORKERS: usize = 12;
    let f = Fixture::new();
    let mut p = policy();
    p.allow_paid = true;
    p.max_daily_kopecks = 35;
    let m = Arc::new(provision(&f, p));
    let gate = Arc::new(Barrier::new(WORKERS));
    let date = day("2026-01-01");
    let workers: [_; WORKERS] = std::array::from_fn(|_| {
        let m = Arc::clone(&m);
        let gate = Arc::clone(&gate);
        thread::spawn(move || {
            gate.wait();
            m.reserve_at(date, "wb", "one", PAID).is_some()
        })
    });
    let admitted: usize = workers
        .into_iter()
        .map(|worker| usize::from(worker.join().unwrap()))
        .sum();
    assert_eq!(admitted, 3);
    let (daily, _) = persisted(&m).totals(date).unwrap();
    assert_eq!((daily.requests, daily.kopecks), (3, 30));
}

#[test]
fn missing_invalid_or_already_initialized_ledger_is_not_reset() {
    let f = Fixture::new();
    let v = Arc::new(f.open());
    let open = || Meter::open(policy(), accounts(), Arc::clone(&v));
    assert!(open().is_err());
    Meter::initialize(&v).unwrap();
    assert!(Meter::initialize(&v).is_err());
    v.put(SLOT, br#"{"entries":[],"unexpected":1}"#).unwrap();
    assert!(open().is_err());
    assert!(Meter::initialize(&v).is_err());
    fs::write(f.record(SLOT), b"truncated").unwrap();
    assert!(open().is_err());
    assert!(Meter::initialize(&v).is_err());
}

#[test]
fn disable_marker_and_failed_writes_deny_even_free_requests() {
    let f = Fixture::new();
    let m = provision(&f, policy());
    let disabled = m.vault.dir().join("DISABLED");
    fs::write(&disabled, b"maintenance").unwrap();
    assert!(!m.admit("wb", "one", FREE));
    assert!(persisted(&m).entries.is_empty());
    fs::remove_file(disabled).unwrap();
    assert!(m.admit("wb", "one", FREE));
    // A directory cannot be replaced by a file, even when running as root.
    let path = f.record(SLOT);
    fs::remove_file(&path).unwrap();
    fs::create_dir(&path).unwrap();
    assert!(!m.admit("wb", "one", FREE));
    fs::remove_dir(&path).unwrap();
    assert!(!m.admit("wb", "one", FREE));
    assert!(m.usage().is_err());
}

#[test]
fn dangling_disable_marker_still_stops_the_worker() {
    let f = Fixture::new();
    let m = provision(&f, policy());
    let disabled = m.vault.dir().join("DISABLED");
    std::os::unix::fs::symlink("missing-file", disabled).unwrap();
    assert!(!m.admit("wb", "one", FREE));
    assert!(persisted(&m).entries.is_empty());
}

#[test]
fn invalid_policy_and_arithmetic_overflow_do_not_grant_requests() {
    let mut p = policy();
    p.allow_paid = true;
    p.rates.get_mut("wb:/demo/paid").unwrap().units_per_request = u64::MAX;
    assert!(p.charge("wb:/demo/paid").is_none());
    p.rates.get_mut("wb:/demo/paid").unwrap().units_per_request = 0;
    assert!(p.validate().is_err());
    for name in ["wb:*", "wb:key?value", "ozon:data#fragment", "unknown:/foo"] {
        let mut p = policy();
        p.rates.insert(
            name.to_owned(),
            Rate {
                units_per_request: 1,
                kopecks_per_unit: Some(0),
            },
        );
        assert!(p.validate().is_err());
    }
    let mut invalid = policy();
    invalid.version = String::new();
    assert!(invalid.validate().is_err());
    let f = Fixture::new();
    let mut p = policy();
    p.max_daily_requests = 0;
    let m = provision(&f, p);
    assert!(!m.admit("wb", "one", FREE));
}

fn snapshot_at(f: &Fixture, profile: &Policy, date: NaiveDate) -> serde_json::Value {
    usage_at(&f.snapshot(), profile, date).unwrap()
}

#[test]
fn usage_tracks_the_lease_owners_limits_even_when_the_version_is_unchanged() {
    let f = Fixture::new();
    let current = provision(&f, policy());
    let date = day("2026-03-12");
    for _ in 0..85 {
        assert!(current.reserve_at(date, "wb", "one", FREE).is_some());
    }
    let updated = || Policy {
        max_daily_requests: 200,
        ..policy()
    };
    let configured = updated();
    let before = snapshot_at(&f, &configured, date);
    assert_eq!(before["daily"]["requests"], 85);
    assert_eq!(before["at_least_80_percent"], true);
    assert_eq!(before["active_policy"]["max_daily_requests"], 100);
    assert_eq!(before["active_policy"]["version"], "test-1");
    assert_eq!(before["policy_matches_profile"], false);
    drop(current);
    let stopped = snapshot_at(&f, &configured, date);
    assert_eq!(stopped["daily"]["requests"], 85);
    assert_eq!(stopped["at_least_80_percent"], serde_json::Value::Null);
    assert_eq!(stopped["active_policy"], serde_json::Value::Null);
    assert_eq!(stopped["policy_matches_profile"], serde_json::Value::Null);
    let _next = Meter::open(updated(), accounts(), Arc::new(f.open())).unwrap();
    let after = snapshot_at(&f, &configured, date);
    assert_eq!(after["daily"]["requests"], 85);
    assert_eq!(after["at_least_80_percent"], false);
    assert_eq!(after["active_policy"]["max_daily_requests"], 200);
    assert_eq!(after["policy_matches_profile"], true);
}

#[test]
fn concurrent_usage_sees_a_whole_nonempty_ledger_across_each_replacement() {
    let f = Fixture::new();
    let configured = policy();
    let meter = provision(&f, policy());
    let date = day("2026-03-12");
    assert!(meter.reserve_at(date, "wb", "one", FREE).is_some());
    let gate = Barrier::new(2);
    for old in 1..=16 {
        let report = thread::scope(|scope| {
            let reader = scope.spawn(|| {
                gate.wait();
                snapshot_at(&f, &configured, date)
            });
            gate.wait();
            assert!(meter.reserve_at(date, "wb", "one", FREE).is_some());
            reader.join().unwrap()
        });
        let calls = report["daily"]["requests"].as_u64().unwrap();
        assert!(calls == old || calls == old + 1);
        assert_eq!(report["monthly"]["requests"], calls);
        assert_eq!(report["reservations"].as_array().unwrap().len(), 1);
        assert_eq!(report["reservations"][0]["total"]["requests"], calls);
        assert_eq!(report["reservations"][0]["total"]["units"], calls);
    }
    assert_eq!(snapshot_at(&f, &configured, date)["daily"]["requests"], 17);
}

mod departure;
mod perf;

#[test]
fn cold_restore_preserves_paid_reservations_without_reviving_the_old_writer() {
    let source = Fixture::new();
    let mut tariff = policy();
    tariff.allow_paid = true;
    tariff.max_daily_kopecks = 20;
    let writer = provision(&source, tariff);
    let date = day("2026-12-30");
    writer.reserve_at(date, "wb", "one", PAID).unwrap();
    writer.reserve_at(date, "wb", "two", PAID).unwrap();
    drop(writer);

    // Independent private state directory and separately provisioned test key.
    let restored = Fixture::new();
    for slot in [SLOT, POLICY_SLOT] {
        fs::copy(source.record(slot), restored.record(slot)).unwrap();
    }
    drop(source);
    let mut tariff = policy();
    tariff.allow_paid = true;
    tariff.max_daily_kopecks = 20;
    let report = usage_at(&restored.snapshot(), &tariff, date).unwrap();
    assert_eq!(
        report["monthly"],
        json!({"requests":2, "units":4, "kopecks":20})
    );
    assert!(report["active_policy"].is_null());
    let recovered = Meter::open(tariff, accounts(), Arc::new(restored.open())).unwrap();
    assert!(recovered.reserve_at(date, "wb", "one", PAID).is_none());
    assert_eq!(
        recovered.usage_at(date).unwrap()["reservations"],
        report["reservations"]
    );
}
