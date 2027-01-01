pub use mcp_transport::test_support::mock_http;

/// Keep every synthetic account, credential and artifact under a single
/// test-owned root, even when the process uses a shared temporary directory.
pub fn private_tempdir() -> tempfile::TempDir {
    let mut builder = tempfile::Builder::new();
    builder.prefix("mcp-reporting-");
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt as _;
        builder.permissions(std::fs::Permissions::from_mode(0o700));
    }
    builder.tempdir().unwrap()
}

pub fn private_file(dir: &tempfile::TempDir, name: &str, body: &[u8]) -> std::path::PathBuf {
    use std::io::Write as _;
    let path = dir.path().join(name);
    let mut options = std::fs::OpenOptions::new();
    options.create_new(true).write(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt as _;
        options.mode(0o600);
    }
    options.open(&path).unwrap().write_all(body).unwrap();
    path
}

pub fn gmail_directory(values: [(&str, &str); 3]) -> tempfile::TempDir {
    let directory = private_tempdir();
    for (name, value) in values {
        private_file(&directory, name, value.as_bytes());
    }
    directory
}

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
