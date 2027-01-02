#![forbid(unsafe_code)]

use std::{num::NonZeroUsize, sync::Arc, time::Duration};

use anyhow::Result;
use mcp_ozon::{
    auth::JwtAuthenticator,
    config::{AppConfig, AuthConfig, McpDataMode, TransportMode},
    http::build_router_with_cancellation_and_session_idle_timeout,
    ozon::OzonClient,
    ozon_performance::PerformanceClient,
    reporting::{
        mcp_read::ReportingReader, refresh_queue::RefreshRequestService, rules::ReportRules,
    },
    runtime::{
        HTTP_CANCELLED_DRAIN_TIMEOUT, HTTP_HEADER_READ_TIMEOUT, HTTP_MAX_CONNECTIONS,
        HTTP_NATURAL_DRAIN_TIMEOUT, ShutdownFuture, run_http_until_bounded_shutdown,
        runtime_arguments, serve_hardened_http, shutdown_signal,
    },
    server::{OzonMcp, ToolTextContent},
    tool_groups::McpToolGroups,
    tool_telemetry::ToolTelemetryService,
    wb::WbClient,
};
use rmcp::ServiceExt;
use tokio::sync::Semaphore;
use tokio_util::sync::CancellationToken;

#[tokio::main]
async fn main() -> Result<()> {
    let Some(arguments) = runtime_arguments(env!("CARGO_BIN_NAME"))? else {
        return Ok(());
    };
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
            mcp_ozon::runtime::init_logging()?;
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
    mcp_ozon::runtime::init_logging()?;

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
    let rules = match std::env::var("MCP_REPORT_RULES") {
        Ok(value) => ReportRules::parse(&value)?,
        Err(std::env::VarError::NotPresent) => ReportRules::default(),
        Err(std::env::VarError::NotUnicode(_)) => {
            anyhow::bail!("MCP_REPORT_RULES содержит недопустимую кодировку")
        }
    };
    let reporting_reader =
        ReportingReader::connect_with_rules(reporting_database_url.as_deref(), rules).await?;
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
    tracing::info!(event = "http_started", %bind, "MCP Ozon запущен");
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
        tracing::info!(event = "http_stopped", "MCP Ozon остановлен");
    } else {
        tracing::warn!(
            event = "http_drain_timeout",
            "HTTP shutdown deadline reached"
        );
    }
    Ok(())
}

async fn serve_stdio(server: OzonMcp) -> Result<()> {
    tracing::info!("MCP Ozon запущен через stdio");
    let service = server.serve(rmcp::transport::stdio()).await?;
    service.waiting().await?;
    Ok(())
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
