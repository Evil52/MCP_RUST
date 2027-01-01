use super::claim_owner;
use anyhow::{Result, ensure};
use chrono::Utc;
use mcp_ozon::reporting::{
    collector_service::{ReportCollectorConfig, ReportCollectorMode},
    postgres_collector::PostgresSnapshotWriter,
    snapshot::Marketplace,
};
use std::sync::Arc;
use tokio::time::{Duration, MissedTickBehavior};
use tokio_util::sync::CancellationToken;

pub async fn run_independent_sources(
    config: &ReportCollectorConfig,
    writer: &Arc<PostgresSnapshotWriter>,
    cancellation: &CancellationToken,
) -> Result<()> {
    let owner = claim_owner("source");
    run_sources(
        cancellation,
        |now| mcp_ozon::reporting::source_collection::enqueue_recent(config, writer, now),
        || mcp_ozon::reporting::source_collection::run_quantum(config, writer, &owner),
    )
    .await
}

pub async fn run_sources(
    cancellation: &CancellationToken,
    plan: impl AsyncFn(chrono::DateTime<Utc>) -> Result<()>,
    quantum: impl AsyncFn() -> Result<bool>,
) -> Result<()> {
    let mut planned_at = Utc::now() - chrono::Duration::minutes(1);
    let mut timer = tokio::time::interval(Duration::from_secs(1));
    timer.set_missed_tick_behavior(MissedTickBehavior::Skip);
    loop {
        tokio::select! {
            biased;
            () = cancellation.cancelled() => break,
            _ = timer.tick() => {}
        }
        let now = Utc::now();
        if now - planned_at >= chrono::Duration::seconds(60) {
            let Some(result) = cancellation.run_until_cancelled(plan(now)).await else {
                break;
            };
            result?;
            planned_at = now;
        }
        // Cancellation drops the in-flight read; its short fenced lease can be
        // reclaimed after restart. Saved pages are unaffected.
        tokio::select! {
            biased;
            () = cancellation.cancelled() => break,
            result = quantum() => {
                if let Err(error) = result {
                    tracing::warn!(%error, "source collection quantum failed");
                }
            }
        }
    }
    Ok(())
}

pub async fn run_history(
    config: &ReportCollectorConfig,
    preflight: bool,
    cancellation: &CancellationToken,
) -> Result<()> {
    ensure!(
        config.mode() == ReportCollectorMode::Scheduled && config.policy().enabled,
        "history requires enabled scheduled collection"
    );
    ensure!(
        config
            .collection_plan()
            .iter()
            .any(|t| t.marketplace == Marketplace::Wildberries),
        "history policy has no WB accounts"
    );
    if preflight {
        mcp_ozon::reporting::advertising_history::HistoryRepository::connect_collector(
            config.database_config(),
        )
        .await?;
        return Ok(());
    }
    mcp_ozon::reporting::advertising_history::worker::run(config, cancellation.child_token()).await
}
