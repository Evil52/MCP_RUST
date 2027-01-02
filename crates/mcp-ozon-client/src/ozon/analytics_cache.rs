//! Short-lived, coalesced cache for identical Seller Analytics requests.
//!
//! A single response is bounded at 2 MiB on the wire, but the parsed `Value`
//! tree is several times larger. Counting entries alone therefore allowed
//! hundreds of megabytes, so the cache also keeps an approximate byte budget.

use std::{
    collections::HashMap,
    sync::{Arc, Mutex as SyncMutex, PoisonError, RwLock, Weak},
    time::{Duration, Instant},
};

use mcp_marketplace_types::StoreId;
use serde_json::Value;
use tokio::sync::{Mutex, OwnedMutexGuard};

const TTL: Duration = Duration::from_secs(300);
const MAX_ENTRIES: usize = 256;
const MAX_BYTES: usize = 64 * 1024 * 1024;

pub(super) fn key(store: &StoreId, payload: &Value) -> String {
    format!("{store}\n{payload}")
}

#[derive(Debug, Clone)]
struct Entry {
    value: Arc<Value>,
    expires_at: Instant,
    bytes: usize,
    seq: u64,
}

#[derive(Debug, Default)]
struct CacheEntries {
    map: HashMap<String, Entry>,
    total_bytes: usize,
    next_seq: u64,
}

#[derive(Debug, Default)]
pub(super) struct AnalyticsCache {
    entries: RwLock<CacheEntries>,
    in_flight: SyncMutex<HashMap<Box<str>, Weak<Mutex<()>>>>,
}

pub(super) enum Lookup {
    Hit(Arc<Value>),
    Miss(OwnedMutexGuard<()>),
}

impl AnalyticsCache {
    // Only the leader holds the per-key lock during the request and insertion.
    // Followers release it before cloning a potentially large result.
    pub(super) async fn lookup(&self, key: &str) -> Lookup {
        if let Some(value) = self.get(key) {
            return Lookup::Hit(value);
        }
        let guard = self.coalescing_lock(key).lock_owned().await;
        self.get(key)
            .map_or_else(|| Lookup::Miss(guard), Lookup::Hit)
    }

    fn get(&self, key: &str) -> Option<Arc<Value>> {
        // Sweep expired entries on insertion. Hits only inspect their own key
        // under a synchronous read lock so concurrent hits never serialize.
        let entries = self.entries.read().unwrap_or_else(PoisonError::into_inner);
        let hit = entries
            .map
            .get(key)
            .filter(|entry| entry.expires_at > Instant::now())
            .map(|entry| Arc::clone(&entry.value));
        drop(entries);
        hit
    }

    pub(super) fn coalescing_lock(&self, key: &str) -> Arc<Mutex<()>> {
        let mut in_flight = self
            .in_flight
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        in_flight.retain(|_, lock| lock.strong_count() > 0);
        if let Some(lock) = in_flight.get(key).and_then(Weak::upgrade) {
            return lock;
        }
        let lock = Arc::new(Mutex::new(()));
        in_flight.insert(key.into(), Arc::downgrade(&lock));
        drop(in_flight);
        lock
    }

    /// Stores a fresh response, evicting the entries closest to expiry until
    /// both the entry count and the approximate byte budget hold. A response
    /// larger than the whole budget is simply not cached.
    pub(super) fn insert(&self, key: String, value: &Value) {
        let bytes = approximate_bytes(value).saturating_add(key.len());
        if bytes > MAX_BYTES {
            return;
        }
        // The MCP caller needs its own mutable response for redaction.
        // Copy only cacheable values, outside the shared lock.
        let value = Arc::new(value.clone());
        let now = Instant::now();
        let mut entries = self.entries.write().unwrap_or_else(PoisonError::into_inner);
        let mut expired_bytes = 0_usize;
        entries.map.retain(|_, entry| {
            let live = entry.expires_at > now;
            if !live {
                expired_bytes = expired_bytes.saturating_add(entry.bytes);
            }
            live
        });
        entries.total_bytes = entries.total_bytes.saturating_sub(expired_bytes);
        if let Some(replaced) = entries.map.remove(&key) {
            entries.total_bytes = entries.total_bytes.saturating_sub(replaced.bytes);
        }
        while entries.map.len() >= MAX_ENTRIES
            || entries.total_bytes.saturating_add(bytes) > MAX_BYTES
        {
            let Some(oldest) = entries
                .map
                .iter()
                .min_by_key(|(_, entry)| (entry.expires_at, entry.seq))
                .map(|(k, _)| k.clone())
            else {
                break;
            };
            if let Some(evicted) = entries.map.remove(&oldest) {
                entries.total_bytes = entries.total_bytes.saturating_sub(evicted.bytes);
            }
        }
        entries.total_bytes = entries.total_bytes.saturating_add(bytes);
        let seq = entries.next_seq;
        entries.next_seq = entries.next_seq.wrapping_add(1);
        entries.map.insert(
            key,
            Entry {
                value,
                expires_at: now + TTL,
                bytes,
                seq,
            },
        );
        drop(entries);
    }
}

/// Approximate heap footprint of a parsed JSON tree: one `Value` per node plus
/// owned string and key bytes. Parsing already bounds the nesting depth.
fn approximate_bytes(value: &Value) -> usize {
    const NODE: usize = std::mem::size_of::<Value>();
    let children = match value {
        Value::String(text) => text.len(),
        Value::Array(items) => items.iter().fold(0_usize, |total, item| {
            total.saturating_add(approximate_bytes(item))
        }),
        Value::Object(fields) => fields.iter().fold(0_usize, |total, (name, item)| {
            total
                .saturating_add(name.len())
                .saturating_add(NODE)
                .saturating_add(approximate_bytes(item))
        }),
        Value::Null | Value::Bool(_) | Value::Number(_) => 0,
    };
    NODE.saturating_add(children)
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    #[test]
    fn the_oldest_entry_is_evicted_at_the_entry_cap() {
        let cache = AnalyticsCache::default();
        for index in 0..=MAX_ENTRIES {
            cache.insert(format!("key-{index:03}"), &json!(index));
        }
        assert!(cache.get("key-000").is_none());
        assert_eq!(
            cache.get(&format!("key-{MAX_ENTRIES:03}")).as_deref(),
            Some(&json!(MAX_ENTRIES))
        );
    }

    #[test]
    fn large_responses_are_bounded_by_bytes_not_only_by_count() {
        let cache = AnalyticsCache::default();
        // Three values just under a third of the budget fit; the fourth must
        // evict the oldest even though the entry cap is far away.
        let third = "x".repeat(MAX_BYTES / 3 - 1024);
        for index in 0..4 {
            cache.insert(format!("large-{index}"), &json!(third));
        }
        assert!(cache.get("large-0").is_none());
        assert!(cache.get("large-3").is_some());
        let total = cache
            .entries
            .read()
            .unwrap()
            .map
            .values()
            .map(|entry| entry.bytes)
            .sum::<usize>();
        assert!(total <= MAX_BYTES);
        assert_eq!(total, cache.entries.read().unwrap().total_bytes);

        let oversized = "x".repeat(MAX_BYTES + 1);
        cache.insert("oversized".to_owned(), &json!(oversized));
        assert!(cache.get("oversized").is_none());
        assert!(
            cache.get("large-3").is_some(),
            "a refused insert evicts nothing"
        );
    }

    #[test]
    fn reinserting_a_key_replaces_its_accounting() {
        let cache = AnalyticsCache::default();
        cache.insert("same".to_owned(), &json!("a".repeat(1024)));
        cache.insert("same".to_owned(), &json!("b"));
        let entries = cache.entries.read().unwrap();
        assert_eq!(entries.map.len(), 1);
        assert!(entries.map["same"].bytes < 1024);
        assert_eq!(entries.total_bytes, entries.map["same"].bytes);
        drop(entries);
        assert_eq!(cache.get("same").as_deref(), Some(&json!("b")));
    }

    #[tokio::test]
    async fn hits_share_the_tree_and_ignore_expired_entries_until_insertion() {
        let cache = AnalyticsCache::default();
        cache.insert("ready".to_owned(), &json!([1, 2]));
        cache.insert("stale".to_owned(), &json!(3));
        cache
            .entries
            .write()
            .unwrap()
            .map
            .get_mut("stale")
            .unwrap()
            .expires_at = Instant::now();

        let Lookup::Hit(first) = cache.lookup("ready").await else {
            panic!("expected a cache hit");
        };
        let second = cache.get("ready").unwrap();
        assert!(Arc::ptr_eq(&first, &second));
        assert!(cache.get("stale").is_none());
        assert_eq!(cache.entries.read().unwrap().map.len(), 2);

        cache.insert("new".to_owned(), &json!(4));
        assert!(!cache.entries.read().unwrap().map.contains_key("stale"));
    }

    #[test]
    fn footprint_counts_nodes_strings_and_keys() {
        let node = std::mem::size_of::<Value>();
        assert_eq!(approximate_bytes(&json!(null)), node);
        assert_eq!(approximate_bytes(&json!("abcd")), node + 4);
        assert_eq!(approximate_bytes(&json!([1, true])), 3 * node);
        assert_eq!(approximate_bytes(&json!({"ab": 1})), node + 2 + node + node);
        assert_eq!(
            key(&StoreId::from("ofk"), &json!({"limit": 10})),
            "ofk\n{\"limit\":10}"
        );
    }

    #[tokio::test]
    async fn profile_analytics_cache_hot_path() {
        let cache = AnalyticsCache::default();
        let payload = json!({"date_from": "2026-01-01", "date_to": "2026-01-31", "metrics": ["revenue", "ordered_units"]});
        let value = json!({"result": {"data": (0..100).map(|i| json!({"sku": i, "v": [i, i + 1]})).collect::<Vec<_>>()}});
        for i in 0..MAX_ENTRIES {
            let k = key(&StoreId(format!("store-{i:03}")), &payload);
            cache.insert(k, &value);
        }
        let target_key = key(&StoreId::from("store-128"), &payload);
        let iters = if cfg!(debug_assertions) { 10 } else { 200 };
        let mut hit_samples = Vec::with_capacity(iters);
        for _ in 0..iters {
            let start = Instant::now();
            let hit = cache.lookup(&target_key).await;
            std::hint::black_box(matches!(hit, Lookup::Hit(_)));
            drop(hit);
            hit_samples.push(start.elapsed());
        }
        hit_samples.sort_unstable();
        let hit_p50 = hit_samples[hit_samples.len() / 2].as_secs_f64() * 1_000_000.0;

        let mut evict_samples = Vec::with_capacity(iters);
        for i in 0..iters {
            let k = format!("evict-{i:04}");
            let start = Instant::now();
            cache.insert(k, &value);
            evict_samples.push(start.elapsed());
        }
        evict_samples.sort_unstable();
        let evict_p50 = evict_samples[evict_samples.len() / 2].as_secs_f64() * 1_000_000.0;
        let evict_p95 =
            evict_samples[(evict_samples.len() - 1) * 95 / 100].as_secs_f64() * 1_000_000.0;
        eprintln!(
            "PERF analytics_cache_256: hit_p50={hit_p50:.2}us insert_evict_p50={evict_p50:.2}us insert_evict_p95={evict_p95:.2}us"
        );
    }
}
