pub mod http2;

/// Count allocations only inside the operation, excluding the fixture and logging.
#[cfg(feature = "allocation-profiling")]
pub fn profile(name: &str, mut operation: impl FnMut()) -> allocation_counter::AllocationInfo {
    operation();
    let mut samples = [std::time::Duration::ZERO; 7];
    for elapsed in &mut samples {
        let start = std::time::Instant::now();
        operation();
        *elapsed = start.elapsed();
    }
    samples.sort_unstable();
    let stats = allocation_counter::measure(operation);
    eprintln!(
        "{name}: median={:?}, allocations={}, total_bytes={}, peak_bytes={}",
        samples[3], stats.count_total, stats.bytes_total, stats.bytes_max
    );
    stats
}

pub fn wb_budget_response(campaign_id: u64, total: u64) -> serde_json::Value {
    serde_json::json!({"adverts":[{"advertId":campaign_id,"currency":"RUB","total":total}]})
}

pub use mcp_transport::test_support::{mock_http, mock_http_with_hook, read_request};
