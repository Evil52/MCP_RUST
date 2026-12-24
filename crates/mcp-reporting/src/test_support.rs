pub use mcp_transport::test_support::mock_http;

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

use crate::registry::{ReportAccount, ReportBinding, ReportRegistry};

/// Only the manager/account relationships used by mail delivery fixtures.
pub struct MailRegistry;

impl ReportRegistry for MailRegistry {
    fn is_manager(&self, actor_id: &str) -> anyhow::Result<bool> {
        anyhow::ensure!(matches!(actor_id, "diana" | "anna"), "unknown manager");
        Ok(true)
    }

    fn account(&self, account_id: &str) -> Option<ReportAccount<'_>> {
        let (manager_id, binding) = match account_id {
            "ozon" => ("diana", ReportBinding::Ozon { performance: false }),
            "wb" => ("anna", ReportBinding::Wildberries),
            _ => return None,
        };
        Some(ReportAccount {
            manager_id,
            binding,
        })
    }
}
