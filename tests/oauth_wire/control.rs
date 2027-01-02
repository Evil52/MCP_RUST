use std::{
    os::unix::fs::{DirBuilderExt, OpenOptionsExt},
    path::Path,
};

use chrono::Utc;
use mcp_ozon::{
    control::{ControlAppConfig, ControlAuthConfig, ControlMcp, ControlMode},
    http::build_router_for_server_with_cancellation_and_session_idle_timeout,
};
use tokio_util::sync::CancellationToken;

use super::*;

const RESOURCE: &str = "https://localhost:8788/mcp";
const SID: &str = "123e4567-e89b-42d3-a456-426614174000";

fn private_file(path: &Path, contents: &[u8]) {
    fs::OpenOptions::new()
        .create_new(true)
        .write(true)
        .mode(0o600)
        .open(path)
        .unwrap()
        .write_all(contents)
        .unwrap();
}

fn profile(root: &Path, mode: ControlMode, writes: bool, proxy: &str) -> ControlAppConfig {
    for name in ["journal", "campaigns"] {
        fs::DirBuilder::new()
            .mode(0o700)
            .create(root.join(name))
            .unwrap();
    }
    let registry = root.join("access.json");
    private_file(&registry, &serde_json::to_vec(&json!({
        "version":1,"actors":[
            {"id":"admin","name":"Admin","role":"admin","oidc":{"subject":"wire-test-subject","username":"admin"}},
            {"id":"approver","name":"Finance","role":"finance","account_ids":["wb_one"],
             "oidc":{"subject":"approver-subject","username":"approver"}}
        ],
        "accounts":[{"id":"wb_one","organization":"WB Example","marketplace":"wildberries",
            "seller_client_id":"wb-seller","manager_id":"admin",
            "wildberries":{"api_token_env":"UNUSED_WB_TOKEN","seller_sid":SID}}]
    })).unwrap());
    let policy = root.join("policy.json");
    private_file(
        &policy,
        &serde_json::to_vec(&json!({"version":1,"revision":1,"mode":mode})).unwrap(),
    );
    let mut template: Value = serde_json::from_str(include_str!(
        "../../config/wb-campaign-robot-template.example.json"
    ))
    .unwrap();
    template["account_id"] = json!("wb_one");
    private_file(
        &root.join("robot-template.json"),
        &serde_json::to_vec(&template).unwrap(),
    );
    let reader = encode(
        &Header::new(Algorithm::RS256),
        &json!({
            "acc":3,"for":"self","t":false,"s":(1_u64<<6)|(1_u64<<30),
            "exp":Utc::now().timestamp()+3600,"sid":SID
        }),
        &test_key().encoding,
    )
    .unwrap();
    private_file(&root.join("read"), reader.as_bytes());
    private_file(&root.join("profile.json"), &serde_json::to_vec(&json!({
        "version":1,"account_id":"wb_one","actor_id":"admin","registry":registry,
        "reader_token":root.join("read"),"writer_token":root.join("absent-writer"),
        "reader_proxy":proxy,"writer_proxy":proxy,"allow_broad_reader":false,
        "robot_template":root.join("robot-template.json"),"journal_directory":root.join("journal"),
        "campaigns_directory":root.join("campaigns"),"max_initial_budget_rubles":2000,
        "manual_control":{"approver_actor_ids":["approver"],"max_delta_percent":25,
            "action_limits":{"max_actions_per_hour":4,"max_actions_per_day":12,
                "cooldown_seconds":300,"max_cumulative_abs_delta_kopecks_per_day":5000}}
    })).unwrap());
    ControlAppConfig::from_lookup(|key| {
        Some(match key {
            "CONTROL_MCP_ACCESS_CONFIG" => registry.display().to_string(),
            "CONTROL_MCP_POLICY" => policy.display().to_string(),
            "CONTROL_MCP_JWT_ISSUER" => "https://issuer.example".into(),
            "CONTROL_MCP_JWT_AUDIENCE" | "CONTROL_MCP_PUBLIC_URL" => RESOURCE.into(),
            "CONTROL_MCP_AUTH_MODE" => "jwt".into(),
            "CONTROL_MCP_WB_CAMPAIGN_ROOT" => root.display().to_string(),
            "CONTROL_MCP_WB_CAMPAIGN_ACCOUNT_ID" => "wb_one".into(),
            "CONTROL_MCP_MARKETPLACE_WRITES_ENABLED" => writes.to_string(),
            _ => return None,
        })
    })
    .unwrap()
}

async fn start(mut config: ControlAppConfig, jwks: &RunningServer) -> RunningServer {
    let ControlAuthConfig::Jwt(jwt) = &mut config.auth else {
        panic!("JWT required")
    };
    jwt.jwks_url = format!("{}/jwks", jwks.base_url);
    jwt.issuer = ISSUER.into();
    let ControlAppConfig {
        max_sessions,
        session_idle_timeout,
        ..
    } = config;
    let server = ControlMcp::from_config(config).await.unwrap();
    let router = build_router_for_server_with_cancellation_and_session_idle_timeout(
        server,
        max_sessions,
        session_idle_timeout,
        CancellationToken::new(),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base_url = format!("http://{}", listener.local_addr().unwrap());
    let task = tokio::spawn(async move {
        axum::serve(listener, router).await.unwrap();
    });
    RunningServer { base_url, task }
}

#[tokio::test]
async fn control_campaign_profile_prepares_locally_without_both_write_gates() {
    let jwks = start_jwks_server().await;
    let client = Client::builder()
        .no_proxy()
        .timeout(Duration::from_secs(5))
        .build()
        .unwrap();
    let bearer = token(RESOURCE, "mcp:ads-control");
    let proxy = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    proxy.set_nonblocking(true).unwrap();
    let proxy_url = format!("http://{}", proxy.local_addr().unwrap());
    for (mode, writes) in [(ControlMode::PlanOnly, true), (ControlMode::Enabled, false)] {
        let root = tempfile::Builder::new()
            .permissions(std::os::unix::fs::PermissionsExt::from_mode(0o700))
            .tempdir()
            .unwrap();
        let server = start(profile(root.path(), mode, writes, &proxy_url), &jwks).await;
        let endpoint = format!("{}/mcp", server.base_url);
        let init = post_rpc(
            &client,
            &endpoint,
            None,
            Some(&bearer),
            json!({
                "jsonrpc":"2.0","id":1,"method":"initialize","params":{
                    "protocolVersion":PROTOCOL_VERSION,"capabilities":{},
                    "clientInfo":{"name":"campaign-contract","version":"1"}}
            }),
        )
        .await;
        assert_eq!(init.status, StatusCode::OK, "{}", init.raw_body);
        let session = init.headers[SESSION_HEADER].to_str().unwrap();
        let rpc = |message| post_rpc(&client, &endpoint, Some(session), Some(&bearer), message);
        let ready =
            rpc(json!({"jsonrpc":"2.0","method":"notifications/initialized","params":{}})).await;
        assert_eq!(ready.status, StatusCode::ACCEPTED);
        let call = |id: u32, name: &str, arguments: Value| {
            rpc(json!({
                "jsonrpc":"2.0","id":id,"method":"tools/call","params":{"name":name,"arguments":arguments}
            }))
        };
        let now = Utc::now();
        let prepared = call(
            2,
            "wb_promotion_prepare_campaign",
            json!({
                "account_id":"wb_one","campaign_name":"Wire campaign","bids_kopecks":{"1001":700},
                "budget_rubles":0,"authorization_reference":"local_test",
                "expires_at":now+chrono::Duration::minutes(10),
                "robot_authorization_expires_at":now+chrono::Duration::hours(2)
            }),
        )
        .await;
        let result = &rpc_body(&prepared)["result"];
        assert_eq!(result["isError"], false, "{result}");
        let prepared = &result["structuredContent"];
        assert_eq!(prepared["result"]["marketplace_write_sent"], false);
        assert!(prepared["result"].get("manifest").is_none());
        let handle = prepared["campaign_handle"].as_str().unwrap();
        assert_eq!(handle.len(), 64);
        let found = call(
            3,
            "wb_promotion_find_campaign",
            json!({"account_id":"wb_one","campaign_name":"Wire campaign"}),
        )
        .await;
        assert_eq!(
            rpc_body(&found)["result"]["structuredContent"]["campaign_handle"],
            handle
        );
        for (id, name, rejection) in [
            (
                4,
                "wb_promotion_create_campaign",
                "CONTROL_DISABLED: WB campaign marketplace writes",
            ),
            (
                5,
                "wb_promotion_set_initial_campaign_bids",
                "CONTROL_DISABLED: WB campaign marketplace writes",
            ),
            (
                6,
                "wb_promotion_start_campaign",
                "CONTROL_DISABLED: WB campaign marketplace writes",
            ),
            (
                7,
                "wb_promotion_fund_campaign",
                "CONTROL_DISABLED: WB campaign marketplace writes",
            ),
            (
                8,
                "wb_promotion_campaign_preflight",
                "CONTROL_WB_CAMPAIGN_preflight_FAILED",
            ),
            (
                9,
                "wb_promotion_reconcile_campaign",
                "CONTROL_WB_CAMPAIGN_reconcile_FAILED",
            ),
            (
                10,
                "wb_promotion_export_campaign_robot",
                "CONTROL_WB_CAMPAIGN_EXPORT_FAILED",
            ),
        ] {
            // Exercise the read tools with an absent manifest to keep all operations local.
            let requested = if matches!(id, 8 | 9) {
                &"a".repeat(64)
            } else {
                handle
            };
            let response = call(
                id,
                name,
                json!({"account_id":"wb_one","campaign_handle":requested}),
            )
            .await;
            assert_eq!(rpc_body(&response)["result"]["isError"], true, "{name}");
            assert!(
                response.raw_body.contains(rejection),
                "{name}: {}",
                response.raw_body
            );
        }
        assert_eq!(
            proxy.accept().unwrap_err().kind(),
            std::io::ErrorKind::WouldBlock
        );
    }
}
