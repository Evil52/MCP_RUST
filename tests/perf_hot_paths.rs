use std::{
    hint::black_box,
    time::{Duration, Instant},
};

use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use mcp_ozon::config::{AccessRegistry, RegistrySource, StoreId};
use mcp_transport::marketplace_quota::QuotaKey;
use serde_json::{Value, json};

fn percentiles(samples: &mut [Duration]) -> (f64, f64, f64) {
    samples.sort_unstable();
    let pick = |num: usize, den: usize| -> f64 {
        let idx = ((samples.len().saturating_sub(1)) * num) / den;
        samples[idx].as_secs_f64() * 1_000_000.0
    };
    (pick(50, 100), pick(95, 100), pick(99, 100))
}

fn synthetic_registry_json(actors: usize, accounts: usize) -> Value {
    let mut actor_list = Vec::with_capacity(actors);
    let mut account_list = Vec::with_capacity(accounts);
    for i in 0..accounts {
        account_list.push(json!({
            "id": format!("acct-{i:03}"),
            "organization": format!("Org {i:03}"),
            "marketplace": "ozon",
            "seller_client_id": format!("seller-{i:03}"),
            "manager_id": format!("actor-{:03}", i % actors),
            "ozon": {
                "store_id": format!("store-{i:03}"),
                "client_id_env": format!("OZON_CLIENT_ID_{i:03}"),
                "api_key_env": format!("OZON_API_KEY_{i:03}")
            }
        }));
    }
    for i in 0..actors {
        actor_list.push(json!({
            "id": format!("actor-{i:03}"),
            "name": format!("Actor {i:03}"),
            "role": "manager",
            "oidc": {
                "subject": format!("sub-{i:03}")
            }
        }));
    }
    json!({
        "version": 1,
        "actors": actor_list,
        "accounts": account_list
    })
}

fn synthetic_wb_jwt() -> String {
    let header = URL_SAFE_NO_PAD.encode(br#"{"alg":"HS256","typ":"JWT"}"#);
    let payload = URL_SAFE_NO_PAD
        .encode(br#"{"sid":"12345678-1234-1234-1234-123456789abc","exp":9999999999}"#);
    format!("{header}.{payload}.sig")
}

#[test]
fn profile_public_hot_paths() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("access.json");
    let raw = serde_json::to_vec(&synthetic_registry_json(100, 100)).unwrap();
    std::fs::write(&path, &raw).unwrap();
    let source = RegistrySource::new(&path).unwrap();

    let registry: std::sync::Arc<AccessRegistry> = source.load().unwrap();
    let mut load_samples = Vec::with_capacity(200);
    for _ in 0..200 {
        let start = Instant::now();
        let loaded = source.load().unwrap();
        black_box(loaded);
        load_samples.push(start.elapsed());
    }
    let (p50, p95, p99) = percentiles(&mut load_samples);
    eprintln!("PERF registry_load_unchanged_100: p50={p50:.2}us p95={p95:.2}us p99={p99:.2}us");

    let store_tail = StoreId::from("store-099");
    let mut lookup_samples = Vec::with_capacity(500);
    for _ in 0..500 {
        let start = Instant::now();
        let actor = registry.actor("actor-099").unwrap();
        let account = registry.account_for_store_selector(&store_tail).unwrap();
        black_box((actor, account));
        lookup_samples.push(start.elapsed());
    }
    let (p50, p95, p99) = percentiles(&mut lookup_samples);
    eprintln!("PERF registry_lookup_tail_100: p50={p50:.2}us p95={p95:.2}us p99={p99:.2}us");

    let wb_jwt = synthetic_wb_jwt();
    let mut qk_wb_samples = Vec::with_capacity(500);
    for _ in 0..500 {
        let start = Instant::now();
        let key = QuotaKey::wb(&wb_jwt, "finance_report").unwrap();
        black_box(key);
        qk_wb_samples.push(start.elapsed());
    }
    let (p50, p95, p99) = percentiles(&mut qk_wb_samples);
    eprintln!("PERF quota_key_wb: p50={p50:.2}us p95={p95:.2}us p99={p99:.2}us");

    let mut qk_ozon_samples = Vec::with_capacity(500);
    for _ in 0..500 {
        let start = Instant::now();
        let key = QuotaKey::ozon_seller("client-123456", "analytics").unwrap();
        black_box(key);
        qk_ozon_samples.push(start.elapsed());
    }
    let (p50, p95, p99) = percentiles(&mut qk_ozon_samples);
    eprintln!("PERF quota_key_ozon_seller: p50={p50:.2}us p95={p95:.2}us p99={p99:.2}us");

    #[cfg(feature = "allocation-profiling")]
    {
        let reg_alloc = allocation_counter::measure(|| {
            let loaded = source.load().unwrap();
            black_box(loaded);
        });
        eprintln!(
            "ALLOC registry_load_unchanged_100: count={} bytes={} peak={}",
            reg_alloc.count_total, reg_alloc.bytes_total, reg_alloc.bytes_max
        );

        let qk_wb_alloc = allocation_counter::measure(|| {
            let key = QuotaKey::wb(&wb_jwt, "finance_report").unwrap();
            black_box(key);
        });
        eprintln!(
            "ALLOC quota_key_wb: count={} bytes={} peak={}",
            qk_wb_alloc.count_total, qk_wb_alloc.bytes_total, qk_wb_alloc.bytes_max
        );

        let qk_ozon_alloc = allocation_counter::measure(|| {
            let key = QuotaKey::ozon_seller("client-123456", "analytics").unwrap();
            black_box(key);
        });
        eprintln!(
            "ALLOC quota_key_ozon_seller: count={} bytes={} peak={}",
            qk_ozon_alloc.count_total, qk_ozon_alloc.bytes_total, qk_ozon_alloc.bytes_max
        );
    }
}

#[cfg(feature = "allocation-profiling")]
#[test]
fn registry_load_unchanged_reuses_read_buffer() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("access.json");
    let raw = serde_json::to_vec(&synthetic_registry_json(100, 100)).unwrap();
    std::fs::write(&path, &raw).unwrap();
    let source = RegistrySource::new(&path).unwrap();
    // Warmup allocates the reusable read buffer once.
    let _ = source.load().unwrap();

    let stats = allocation_counter::measure(|| {
        let loaded = source.load().unwrap();
        black_box(loaded);
    });
    assert!(
        stats.count_total <= 1,
        "expected <= 1 allocation on unchanged RegistrySource::load, got {}",
        stats.count_total
    );
    assert!(
        stats.bytes_total <= 512,
        "expected <= 512 allocated bytes on unchanged RegistrySource::load, got {}",
        stats.bytes_total
    );
}

#[cfg(feature = "allocation-profiling")]
#[test]
fn quota_key_construction_is_zero_allocation() {
    let wb_jwt = synthetic_wb_jwt();
    let wb_stats = allocation_counter::measure(|| {
        let key = QuotaKey::wb(&wb_jwt, "finance_report").unwrap();
        black_box(key);
    });
    assert_eq!(
        wb_stats.count_total, 0,
        "expected 0 heap allocations in QuotaKey::wb, got {}",
        wb_stats.count_total
    );

    let ozon_stats = allocation_counter::measure(|| {
        let key = QuotaKey::ozon_seller("client-123456", "analytics").unwrap();
        black_box(key);
    });
    assert_eq!(
        ozon_stats.count_total, 0,
        "expected 0 heap allocations in QuotaKey::ozon_seller, got {}",
        ozon_stats.count_total
    );
}
