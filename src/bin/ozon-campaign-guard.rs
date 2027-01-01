#![forbid(unsafe_code)]

use anyhow::Result;
use mcp_ozon::{control::run_ozon_campaign_guard, runtime::runtime_arguments};

#[tokio::main]
async fn main() -> Result<()> {
    let Some(arguments) = runtime_arguments(env!("CARGO_BIN_NAME"))? else {
        return Ok(());
    };
    mcp_ozon::marketplace_quota::SharedQuota::from_env()
        .preflight()
        .await?;
    run_ozon_campaign_guard(&arguments).await
}
