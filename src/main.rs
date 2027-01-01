#![forbid(unsafe_code)]

use std::{num::NonZeroUsize, sync::Arc, time::Duration};

use anyhow::Result;
use mcp_ozon::{
    auth::JwtAuthenticator,
    config::{AppConfig, AuthConfig, McpDataMode, TransportMode},
    http::build_router_with_cancellation_and_session_idle_timeout,
    ozon::OzonClient,
    ozon_performance::PerformanceClient,
    reporting::{mcp_read::ReportingReader, refresh_queue::RefreshRequestService},
    runtime::{
        HTTP_CANCELLED_DRAIN_TIMEOUT, HTTP_HEADER_READ_TIMEOUT, HTTP_MAX_CONNECTIONS,
        HTTP_NATURAL_DRAIN_TIMEOUT, ShutdownFuture, print_runtime_version_if_requested,
        run_http_until_bounded_shutdown, serve_hardened_http,
    },
    server::{OzonMcp, ToolTextContent},
    tool_groups::McpToolGroups,
    tool_telemetry::ToolTelemetryService,
    wb::WbClient,
};
use rmcp::ServiceExt;
use tokio::{signal, sync::Semaphore};
use tokio_util::sync::CancellationToken;
use tracing_subscriber::{layer::SubscriberExt, util::SubscriberInitExt};

#[tokio::main]
async fn main() -> Result<()> {
    let arguments = std::env::args().skip(1).collect::<Vec<_>>();
    if print_runtime_version_if_requested("mcp-ozon", &arguments)? {
        return Ok(());
    }
    let maintenance = arguments.first().is_some_and(|s| s == "tenant");
    let standby = arguments.iter().any(|arg| arg == "--standby");
    anyhow::ensure!(
        !standby || arguments.len() == 1,
        "unexpected tenant worker arguments"
    );
    let commercial = match std::env::var("MCP_DEPLOYMENT_MODE").as_deref() {
        Ok("saas") => true,
        Ok("on_premise") | Err(std::env::VarError::NotPresent) => false,
        _ => anyhow::bail!("MCP_DEPLOYMENT_MODE must be on_premise or saas"),
    };
    if standby || maintenance || commercial || std::env::var_os("MCP_TENANT_CONFIG").is_some() {
        anyhow::ensure!(
            commercial,
            "tenant configuration requires MCP_DEPLOYMENT_MODE=saas"
        );
        #[cfg(not(unix))]
        anyhow::bail!("SaaS workers currently require Unix file permissions");
        #[cfg(unix)]
        {
            if maintenance {
                return mcp_ozon::commercial::operate(&arguments[1..]).await;
            }
            anyhow::ensure!(
                std::env::var_os("MCP_DATA_POLICY").is_none(),
                "set data_policy in the tenant profile only"
            );
            anyhow::ensure!(
                arguments.is_empty() || standby,
                "unexpected tenant worker arguments"
            );
            tracing_subscriber::fmt()
                .with_target(false)
                .with_max_level(tracing::Level::WARN)
                .with_writer(std::io::stderr)
                .init();
            // PID 1 must install its handlers before waiting for a lease. Keep
            // the same signal streams across preflight, bind and HTTP drain.
            let mut shutdown = shutdown_signal()?;
            let (cfg, server) = tokio::select! {
                biased;
                () = &mut shutdown => return Ok(()),
                result = async {
                    if standby {
                        mcp_ozon::commercial::start_standby().await
                    } else {
                        mcp_ozon::commercial::start().await
                    }
                } => result?,
            };
            return serve_http(
                cfg.bind,
                cfg.max_sessions,
                cfg.session_idle_timeout,
                server,
                shutdown,
            )
            .await;
        }
    }
    tracing_subscriber::registry()
        .with(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "mcp_ozon=info,rmcp=info".into()),
        )
        .with(tracing_subscriber::fmt::layer().with_writer(std::io::stderr))
        .init();

    let config = AppConfig::from_env()?;
    anyhow::ensure!(
        matches!(
            std::env::var("MCP_DATA_POLICY").as_deref(),
            Err(std::env::VarError::NotPresent) | Ok("LOCAL_ONLY")
        ),
        "on-premise live access requires a local client; use mcp-marketplace-demo for synthetic data"
    );
    // A .env file cannot switch to commercial mode after legacy bootstrapping.
    anyhow::ensure!(
        std::env::var_os("MCP_TENANT_CONFIG").is_none()
            && matches!(
                std::env::var("MCP_DEPLOYMENT_MODE").as_deref(),
                Err(std::env::VarError::NotPresent) | Ok("on_premise")
            ),
        "set commercial mode in the process environment, outside .env"
    );
    mcp_ozon::marketplace_quota::SharedQuota::from_env()
        .preflight()
        .await?;
    let reporting_database_url = match std::env::var("MCP_REPORTING_DATABASE_URL") {
        Ok(value) => Some(value),
        Err(std::env::VarError::NotPresent) => None,
        Err(std::env::VarError::NotUnicode(_)) => {
            anyhow::bail!("MCP_REPORTING_DATABASE_URL содержит недопустимую кодировку")
        }
    };
    let reporting_reader =
        ReportingReader::connect_optional(reporting_database_url.as_deref()).await?;
    let refresh_database_url = match std::env::var("MCP_REPORT_REFRESH_DATABASE_URL") {
        Ok(value) => Some(value),
        Err(std::env::VarError::NotPresent) => None,
        Err(std::env::VarError::NotUnicode(_)) => {
            anyhow::bail!("MCP_REPORT_REFRESH_DATABASE_URL содержит недопустимую кодировку")
        }
    };
    let refresh_requests =
        RefreshRequestService::connect_optional(refresh_database_url.as_deref()).await?;
    let advertising_history =
        mcp_ozon::reporting::advertising_history::HistoryRepository::connect_optional(
            refresh_database_url.as_deref(),
        )
        .await?;
    let tool_text_content: ToolTextContent = match std::env::var("MCP_TOOL_TEXT_CONTENT") {
        Ok(value) => value.parse()?,
        Err(std::env::VarError::NotPresent) => ToolTextContent::default(),
        Err(std::env::VarError::NotUnicode(_)) => {
            anyhow::bail!("MCP_TOOL_TEXT_CONTENT содержит недопустимую кодировку")
        }
    };
    let tool_groups: McpToolGroups = match std::env::var("MCP_TOOL_GROUPS") {
        Ok(value) => value.parse()?,
        Err(std::env::VarError::NotPresent) => McpToolGroups::default(),
        Err(std::env::VarError::NotUnicode(_)) => {
            anyhow::bail!("MCP_TOOL_GROUPS содержит недопустимую кодировку")
        }
    };
    let tool_telemetry =
        ToolTelemetryService::connect_optional(refresh_database_url.as_deref()).await?;
    let client = OzonClient::new(
        &config.ozon_api_base_url,
        config.request_timeout,
        config.stores,
    )?;
    let registry = config.registry.clone();
    let server = match &config.auth {
        AuthConfig::Dev { actor_id } => OzonMcp::new(client, actor_id.clone(), registry),
        AuthConfig::Jwt(jwt_config) => {
            let authenticator = JwtAuthenticator::new(jwt_config.clone(), registry.clone())?;
            OzonMcp::new_authenticated(client, registry, authenticator)
        }
    };
    let server = match config.data_mode {
        McpDataMode::ReportingOnly => server.into_reporting_only()?,
        McpDataMode::LiveAnalytics => server
            .with_wildberries_client(WbClient::new(
                config.request_timeout,
                config.wildberries_accounts,
            ))
            .with_performance_client(PerformanceClient::new(
                config.request_timeout,
                config.performance_stores,
            )?),
    }
    .with_reporting_reader(reporting_reader)
    .with_refresh_requests(refresh_requests)
    .with_advertising_history(advertising_history)
    .with_tool_telemetry(tool_telemetry)
    .with_tool_text_content(tool_text_content)
    .with_tool_groups(&tool_groups)
    .with_preview_features(
        config.ozon_postings_vnext,
        config.ozon_finance_accruals_preview,
    );

    match config.transport {
        TransportMode::Http => {
            serve_http(
                config.bind,
                config.max_sessions,
                config.session_idle_timeout,
                server,
                shutdown_signal()?,
            )
            .await
        }
        TransportMode::Stdio => {
            if matches!(config.auth, AuthConfig::Jwt(_)) {
                anyhow::bail!("MCP_AUTH_MODE=jwt поддерживается только с MCP_TRANSPORT=http");
            }
            serve_stdio(server).await
        }
    }
}

async fn serve_http(
    bind: std::net::SocketAddr,
    max_sessions: NonZeroUsize,
    session_idle_timeout: Duration,
    server: OzonMcp,
    mut shutdown: ShutdownFuture,
) -> Result<()> {
    let cancellation_token = CancellationToken::new();
    let router = build_router_with_cancellation_and_session_idle_timeout(
        server,
        max_sessions,
        session_idle_timeout,
        cancellation_token.clone(),
    );
    let listener = tokio::select! {
        biased;
        () = &mut shutdown => return Ok(()),
        result = tokio::net::TcpListener::bind(bind) => result?,
    };
    tracing::info!(%bind, endpoint = %format!("http://{bind}/mcp"), "MCP Ozon запущен");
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
    } else {
        tracing::warn!("HTTP shutdown deadline reached; remaining futures were dropped");
    }
    Ok(())
}

async fn serve_stdio(server: OzonMcp) -> Result<()> {
    tracing::info!("MCP Ozon запущен через stdio");
    let service = server.serve(rmcp::transport::stdio()).await?;
    service.waiting().await?;
    Ok(())
}

fn shutdown_signal() -> Result<ShutdownFuture> {
    #[cfg(unix)]
    let wait = {
        use signal::unix::{SignalKind, signal};
        let mut interrupt = signal(SignalKind::interrupt())?;
        let mut terminate = signal(SignalKind::terminate())?;
        async move {
            tokio::select! {
                _ = interrupt.recv() => {}
                _ = terminate.recv() => {}
            }
        }
    };
    #[cfg(not(unix))]
    let wait = async {
        if signal::ctrl_c().await.is_err() {
            std::future::pending::<()>().await;
        }
    };
    Ok(Box::pin(wait))
}

#[cfg(test)]
mod tests {
    use chrono::NaiveDate;
    use mcp_ozon::{
        reporting::mcp_read::ReportingReadError,
        tool_telemetry::{ToolCallOutcome, ToolTelemetryError},
    };

    use super::*;

    #[tokio::test]
    async fn reporting_runtime_dependencies_execute_from_the_primary_binary() {
        let disabled = ToolTelemetryService::connect_optional(None).await.unwrap();
        assert!(!disabled.is_enabled());
        assert!(format!("{disabled:?}").contains("enabled: false"));

        let Ok(requester_url) = std::env::var("REPORT_REFRESH_TEST_REQUESTER_URL") else {
            return;
        };
        let telemetry = ToolTelemetryService::connect_optional(Some(&requester_url))
            .await
            .unwrap();
        assert!(telemetry.is_enabled());
        telemetry.probe().await.unwrap();
        let receipt = telemetry
            .begin("runtime_probe", "ofk_runtime_probe", None, None)
            .await
            .unwrap();
        assert_eq!(
            telemetry
                .finish(
                    receipt,
                    ToolCallOutcome::Failed,
                    Duration::from_millis(1),
                    Some("RUNTIME_PROBE")
                )
                .await,
            Ok(())
        );
        assert_eq!(
            telemetry.list(0).await,
            Err(ToolTelemetryError::InvalidRequest)
        );

        let reader_url = std::env::var("POSITION_REPOSITORY_TEST_READER_URL").unwrap();
        let reader = ReportingReader::connect_optional(Some(&reader_url))
            .await
            .unwrap();
        assert!(reader.is_enabled());
        reader.probe().await.unwrap();
        let date = NaiveDate::from_ymd_opt(2026, 8, 30).unwrap();
        assert_eq!(
            reader.weekly_marketplace_ranking(&[], date, date).await,
            Err(ReportingReadError::InvalidRequest)
        );
    }
}
