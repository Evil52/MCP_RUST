//! Paginated Analytics inventory, independent of the active Content catalogue.
use super::{MAX_WB_SIGNED_ID, Method, Value, WbClient, WbError, validate_positive_unique_ids};
use serde::Deserialize;
use serde_json::json;

pub const SELLER_STOCK_REPORT_PATH: &str = "/api/analytics/v1/stocks-report/seller-warehouses";
pub const SELLER_STOCK_REPORT_LABEL: &str =
    "analytics:/api/analytics/v1/stocks-report/seller-warehouses";
pub const SELLER_STOCK_REPORT_PAGE_LIMIT: u32 = 1_000;

#[derive(Debug)]
pub struct SellerStockReportPage {
    pub data: Value,
    pub returned_rows: u32,
    pub next_offset: Option<u32>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct StockRow {
    nm_id: u64,
    chrt_id: u64,
    warehouse_id: u64,
    quantity: u64,
}

fn invalid_page() -> WbError {
    WbError::InvalidJson {
        request_id: None,
        source: serde::de::Error::custom("invalid seller stock report page"),
    }
}

impl WbClient {
    /// One bounded page. A terminal page says nothing about omitted pairs being zero.
    pub async fn seller_warehouses_stock_report(
        &self,
        account: &str,
        nm_ids: &[u64],
        chrt_ids: &[u64],
        limit: u32,
        offset: u32,
    ) -> Result<SellerStockReportPage, WbError> {
        for (field, values) in [("nm_ids", nm_ids), ("chrt_ids", chrt_ids)] {
            if !values.is_empty() {
                validate_positive_unique_ids(values, 1_000, field, Some(MAX_WB_SIGNED_ID))?;
            }
        }
        if !chrt_ids.is_empty() && nm_ids.is_empty() {
            return Err(WbError::InvalidArguments { field: "nm_ids" });
        }
        if !(1..=SELLER_STOCK_REPORT_PAGE_LIMIT).contains(&limit) {
            return Err(WbError::InvalidArguments { field: "limit" });
        }
        if offset > 1_000_000 {
            return Err(WbError::InvalidArguments { field: "offset" });
        }
        let data = self
            .request(
                account,
                Method::POST,
                SELLER_STOCK_REPORT_PATH,
                None,
                Some(
                    json!({"nmIds": nm_ids, "chrtIds": chrt_ids, "limit": limit, "offset": offset}),
                ),
            )
            .await?;
        let items = data
            .pointer("/data/items")
            .and_then(Value::as_array)
            .ok_or_else(invalid_page)?;
        let count = u32::try_from(items.len()).map_err(|_| invalid_page())?;
        if count > limit {
            return Err(invalid_page());
        }
        validate_items(items, nm_ids, chrt_ids)?;
        Ok(SellerStockReportPage {
            data,
            returned_rows: count,
            next_offset: (count == limit).then_some(offset + count),
        })
    }
}

pub(super) fn validate_items(
    items: &[Value],
    nm_ids: &[u64],
    chrt_ids: &[u64],
) -> Result<(), WbError> {
    use std::collections::HashSet;

    let mut seen = HashSet::with_capacity(items.len());
    let nm_filter = (nm_ids.len() > 8).then(|| {
        let mut set = HashSet::with_capacity(nm_ids.len());
        set.extend(nm_ids.iter().copied());
        set
    });
    let chrt_filter = (chrt_ids.len() > 8).then(|| {
        let mut set = HashSet::with_capacity(chrt_ids.len());
        set.extend(chrt_ids.iter().copied());
        set
    });
    for item in items {
        let row = StockRow::deserialize(item).map_err(|_| invalid_page())?;
        let nm_allowed = nm_ids.is_empty()
            || nm_filter.as_ref().map_or_else(
                || nm_ids.contains(&row.nm_id),
                |set| set.contains(&row.nm_id),
            );
        let chrt_allowed = chrt_ids.is_empty()
            || chrt_filter.as_ref().map_or_else(
                || chrt_ids.contains(&row.chrt_id),
                |set| set.contains(&row.chrt_id),
            );
        if [row.nm_id, row.chrt_id, row.warehouse_id]
            .iter()
            .any(|id| *id == 0 || *id > MAX_WB_SIGNED_ID)
            || row.quantity > MAX_WB_SIGNED_ID
            || !seen.insert((row.chrt_id, row.warehouse_id))
            || !nm_allowed
            || !chrt_allowed
        {
            return Err(invalid_page());
        }
    }
    Ok(())
}

#[cfg(test)]
mod perf_tests {
    use super::*;
    use std::time::Instant;

    #[test]
    fn profile_validate_items_1000x1000_filters() {
        let nm_ids: Vec<u64> = (1..=1_000).map(|i| 100_000 + i).collect();
        let chrt_ids: Vec<u64> = (1..=1_000).map(|i| 200_000 + i).collect();
        let items: Vec<Value> = (0..1_000)
            .map(|i| {
                // Reverse order hits worst-case linear scan in slice::contains.
                let idx = 999 - i;
                json!({
                    "nmId": nm_ids[idx],
                    "chrtId": chrt_ids[idx],
                    "warehouseId": 500 + (i % 10),
                    "quantity": i as u64,
                })
            })
            .collect();
        let iters = if cfg!(debug_assertions) { 3 } else { 50 };
        let mut samples = Vec::with_capacity(iters);
        for _ in 0..iters {
            let start = Instant::now();
            validate_items(&items, &nm_ids, &chrt_ids).unwrap();
            samples.push(start.elapsed());
        }
        samples.sort_unstable();
        let p50 = samples[samples.len() / 2].as_secs_f64() * 1_000_000.0;
        let p95 = samples[(samples.len() - 1) * 95 / 100].as_secs_f64() * 1_000_000.0;
        #[cfg(feature = "allocation-profiling")]
        {
            let stats = allocation_counter::measure(|| {
                validate_items(&items, &nm_ids, &chrt_ids).unwrap();
            });
            eprintln!(
                "PERF wb_validate_items_1000x1000: p50={p50:.1}us p95={p95:.1}us allocs={} bytes={} peak={}",
                stats.count_total, stats.bytes_total, stats.bytes_max
            );
        }
        #[cfg(not(feature = "allocation-profiling"))]
        eprintln!("PERF wb_validate_items_1000x1000: p50={p50:.1}us p95={p95:.1}us");
    }

    #[cfg(feature = "allocation-profiling")]
    #[test]
    fn validate_items_1000x1000_avoids_btree_node_churn() {
        let nm_ids: Vec<u64> = (1..=1_000).map(|i| 100_000 + i).collect();
        let chrt_ids: Vec<u64> = (1..=1_000).map(|i| 200_000 + i).collect();
        let items: Vec<Value> = (0..1_000)
            .map(|i| {
                let idx = 999 - i;
                json!({
                    "nmId": nm_ids[idx],
                    "chrtId": chrt_ids[idx],
                    "warehouseId": 500 + (i % 10),
                    "quantity": i as u64,
                })
            })
            .collect();
        let stats = allocation_counter::measure(|| {
            validate_items(&items, &nm_ids, &chrt_ids).unwrap();
        });
        assert!(
            stats.count_total <= 16,
            "expected <= 16 allocations for 1,000-row validate_items, got {}",
            stats.count_total
        );
    }
}
