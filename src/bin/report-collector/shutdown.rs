//! Poll the signal and work in one scope. Neither completion, error nor
//! cancellation can detach a signal listener from the collector.
use anyhow::Result;
use tokio::time::{Duration, error::Elapsed, timeout};
use tokio_util::sync::CancellationToken;

// Compose allows ten seconds. Leave time to drop connections and flush logs
// even if the database cannot acknowledge a fenced lease release.
const CLEANUP_BUDGET: Duration = Duration::from_secs(5);

pub async fn supervise(
    signal: impl Future<Output = ()>,
    cancellation: &CancellationToken,
    work: impl Future<Output = Result<()>>,
) -> Result<()> {
    tokio::pin!(work);
    tokio::select! {
        biased;
        () = signal => {
            cancellation.cancel();
            timeout(CLEANUP_BUDGET, work).await.unwrap_or_else(|_| {
                tracing::warn!("collector cleanup timed out, outstanding leases will expire");
                Ok(())
            })
        }
        result = &mut work => result,
    }
}

/// Drop the in-flight provider read before returning control to lease cleanup.
pub async fn collect<T>(
    cancellation: &CancellationToken,
    deadline: Duration,
    work: impl Future<Output = T>,
) -> Option<Result<T, Elapsed>> {
    tokio::select! {
        biased;
        () = cancellation.cancelled() => None,
        outcome = timeout(deadline, work) => Some(outcome),
    }
}
