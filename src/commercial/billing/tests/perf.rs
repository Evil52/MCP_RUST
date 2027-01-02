#[cfg(feature = "allocation-profiling")]
use std::hint::black_box;
use std::time::{Duration, Instant};

use super::*;

fn percentiles_us(samples: &mut [Duration]) -> (f64, f64, f64) {
    samples.sort_unstable();
    let pick = |num: usize, den: usize| -> f64 {
        let idx = ((samples.len().saturating_sub(1)) * num) / den;
        samples[idx].as_secs_f64() * 1_000_000.0
    };
    (pick(50, 100), pick(95, 100), pick(99, 100))
}

fn seeded_meter(bucket_count: usize, today: NaiveDate) -> (Fixture, Meter) {
    let fixture = Fixture::new();
    let mut p = policy();
    p.allow_paid = true;
    p.max_daily_requests = 10_000_000;
    p.max_monthly_requests = 10_000_000;
    p.max_daily_kopecks = 100_000_000;
    p.max_monthly_kopecks = 100_000_000;

    let yesterday = today.pred_opt().unwrap();
    let mut entries = Vec::with_capacity(bucket_count);
    for i in 0..bucket_count {
        entries.push(Bucket {
            day: yesterday,
            account: format!("acct-{i:05}"),
            route: "wb:/demo/paid".to_owned(),
            version: "test-1".to_owned(),
            total: Totals {
                requests: 1,
                units: 2,
                kopecks: 10,
            },
        });
    }
    let ledger = Ledger {
        entries,
        ..Ledger::default()
    };
    let raw = serde_json::to_vec(&ledger).unwrap();
    let vault = Arc::new(fixture.open());
    vault.put(SLOT, &raw).unwrap();
    let meter = Meter::open(p, accounts(), vault).unwrap();
    (fixture, meter)
}

#[test]
fn profile_billing_buckets_10_to_10000() {
    let today = day("2026-06-15");
    // In debug/CI runs keep iterations tiny; release runs measure 10..10_000 buckets cleanly.
    let sizes: &[usize] = if cfg!(debug_assertions) {
        &[10, 100]
    } else {
        &[10, 100, 1_000, 10_000]
    };
    let iters: u32 = if cfg!(debug_assertions) { 3 } else { 20 };

    for &bucket_count in sizes {
        let (_fixture, meter) = seeded_meter(bucket_count, today);
        // Warmup (creates today's bucket at the tail)
        assert!(meter.reserve_at(today, "wb", "one", PAID).is_some());

        let mut samples = Vec::with_capacity(iters as usize);
        let wall_start = Instant::now();
        for _ in 0..iters {
            let start = Instant::now();
            assert!(meter.reserve_at(today, "wb", "one", PAID).is_some());
            samples.push(start.elapsed());
        }
        let wall = wall_start.elapsed();
        let (p50, p95, p99) = percentiles_us(&mut samples);
        let ops_s = f64::from(iters) / wall.as_secs_f64();

        let ledger_bytes = meter
            .ledger
            .lock()
            .unwrap()
            .as_ref()
            .unwrap()
            .persisted_bytes;

        #[cfg(feature = "allocation-profiling")]
        {
            let alloc = allocation_counter::measure(|| {
                assert!(black_box(meter.reserve_at(today, "wb", "one", PAID)).is_some());
            });
            eprintln!(
                "PERF billing_reserve buckets={bucket_count} bytes={ledger_bytes}: \
                 p50={p50:.1}us p95={p95:.1}us p99={p99:.1}us ops/s={ops_s:.1} \
                 allocs={} alloc_bytes={} peak_bytes={}",
                alloc.count_total, alloc.bytes_total, alloc.bytes_max
            );
        }
        #[cfg(not(feature = "allocation-profiling"))]
        {
            eprintln!(
                "PERF billing_reserve buckets={bucket_count} bytes={ledger_bytes}: \
                 p50={p50:.1}us p95={p95:.1}us p99={p99:.1}us ops/s={ops_s:.1}"
            );
        }
    }
}

#[cfg(feature = "allocation-profiling")]
#[test]
fn billing_reserve_at_1000_buckets_avoids_linear_heap_reallocation() {
    let today = day("2026-06-15");
    let (_fixture, meter) = seeded_meter(1_000, today);
    // Warmup populates today's bucket and reusable buffers.
    assert!(meter.reserve_at(today, "wb", "one", PAID).is_some());
    assert!(meter.reserve_at(today, "wb", "one", PAID).is_some());

    let stats = allocation_counter::measure(|| {
        assert!(black_box(meter.reserve_at(today, "wb", "one", PAID)).is_some());
    });
    assert!(
        stats.count_total <= 8,
        "expected <= 8 allocations per steady-state reservation at 1,000 buckets, got {}",
        stats.count_total
    );
    assert!(
        stats.bytes_total <= 4_096,
        "expected <= 4,096 allocated bytes per steady-state reservation at 1,000 buckets, got {}",
        stats.bytes_total
    );
}

#[test]
fn cached_ledger_serialization_matches_serde_json_byte_for_byte() {
    let day1 = day("2026-01-15");
    let day2 = day("2026-01-16");
    let day3 = day("2026-03-01");
    let (_fixture, meter) = seeded_meter(25, day1);
    let check_parity = |meter: &Meter| {
        let mut guard = meter.ledger.lock().unwrap();
        let ledger = guard.as_mut().unwrap();
        let expected = serde_json::to_vec(&*ledger).unwrap();
        let len = ledger.serialize_into_scratch().unwrap();
        assert_eq!(&ledger.scratch[..len], expected.as_slice());
        drop(guard);
        let on_disk = meter.vault.load_bytes(SLOT).unwrap().unwrap();
        assert_eq!(&*on_disk, expected.as_slice());
    };

    check_parity(&meter);
    assert!(meter.reserve_at(day1, "wb", "one", PAID).is_some());
    check_parity(&meter);
    assert!(meter.reserve_at(day1, "wb", "two", FREE).is_some());
    check_parity(&meter);
    assert!(meter.reserve_at(day1, "wb", "one", PAID).is_some());
    check_parity(&meter);
    assert!(meter.reserve_at(day2, "wb", "one", PAID).is_some());
    check_parity(&meter);
    assert!(meter.retract(day2, "wb", "one", PAID));
    check_parity(&meter);
    assert!(meter.retract(day1, "wb", "two", FREE));
    check_parity(&meter);
    assert!(meter.reserve_at(day3, "ozon", "three", FREE).is_some());
    check_parity(&meter);
}
