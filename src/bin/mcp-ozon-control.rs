#![forbid(unsafe_code)]

use std::sync::Arc;

use anyhow::Result;
use mcp_ozon::{
    config::TransportMode,
    control::{ControlAppConfig, ControlAuthConfig, ControlMcp},
    http::build_router_for_server_with_cancellation_and_session_idle_timeout,
    runtime::{
        HTTP_CANCELLED_DRAIN_TIMEOUT, HTTP_HEADER_READ_TIMEOUT, HTTP_MAX_CONNECTIONS,
        HTTP_NATURAL_DRAIN_TIMEOUT, run_http_until_bounded_shutdown, runtime_arguments,
        serve_hardened_http, shutdown_signal,
    },
};
use rmcp::ServiceExt;
use tokio::sync::Semaphore;
use tokio_util::sync::CancellationToken;

#[tokio::main]
async fn main() -> Result<()> {
    let Some(_) = runtime_arguments(env!("CARGO_BIN_NAME"))? else {
        return Ok(());
    };
    mcp_ozon::runtime::init_logging()?;

    // ControlAppConfig never loads `.env`. A write token can only be read from
    // the explicitly mounted Control-only credential file when every gate is on.
    let config = ControlAppConfig::from_env()?;
    let ControlAppConfig {
        transport,
        bind,
        max_sessions,
        session_idle_timeout,
        ..
    } = config;
    if matches!(config.auth, ControlAuthConfig::Dev { .. }) {
        tracing::warn!("Control MCP работает в dev/no-auth режиме; marketplace writes fail-closed");
    }
    let server = ControlMcp::from_config(config);
    match transport {
        TransportMode::Http => {
            // Install once, before polling quota and policy store preflights.
            let mut shutdown = shutdown_signal()?;
            let server = tokio::select! {
                biased;
                () = &mut shutdown => return Ok(()),
                result = server => result?,
            };
            let cancellation_token = CancellationToken::new();
            let router = build_router_for_server_with_cancellation_and_session_idle_timeout(
                server,
                max_sessions,
                session_idle_timeout,
                cancellation_token.clone(),
            );
            let listener = tokio::net::TcpListener::bind(bind).await?;
            tracing::info!(target: "mcp_ozon::control", event = "control_started", transport = "http", %bind, "Control MCP запущен");
            let (graceful_tx, graceful_rx) = tokio::sync::oneshot::channel();
            let serve = serve_hardened_http(
                listener,
                router,
                graceful_rx,
                Arc::new(Semaphore::new(HTTP_MAX_CONNECTIONS)),
                HTTP_HEADER_READ_TIMEOUT,
            );
            let result = run_http_until_bounded_shutdown(
                Box::pin(serve),
                shutdown,
                graceful_tx,
                cancellation_token,
                HTTP_NATURAL_DRAIN_TIMEOUT,
                HTTP_CANCELLED_DRAIN_TIMEOUT,
            )
            .await;
            if let Some(result) = result {
                result?;
                tracing::info!(target: "mcp_ozon::control", event = "control_stopped", transport = "http", "Control MCP остановлен");
            } else {
                tracing::warn!(target: "mcp_ozon::control", event = "control_drain_timeout", transport = "http", "Control MCP не завершил запросы в отведённое время");
            }
            Ok(())
        }
        TransportMode::Stdio => {
            let service = server.await?.serve(rmcp::transport::stdio()).await?;
            tracing::info!(target: "mcp_ozon::control", event = "control_started", transport = "stdio", "Control MCP запущен");
            service.waiting().await?;
            tracing::info!(target: "mcp_ozon::control", event = "control_stopped", transport = "stdio", "Control MCP остановлен");
            Ok(())
        }
    }
}
