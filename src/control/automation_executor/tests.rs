mod bid_cap_repair;
mod daily_cap_breach;
mod decisions;
mod file_execution;
mod not_sent;
mod pending_actions;
mod postgres_clock;
mod postgres_execution;
mod postgres_recovery;
mod state_files;
mod traffic_frontier;
mod traffic_frontier_v3;

use super::feedback::{
    campaign_drr_basis_points, traffic_frontier_dynamic_cap,
    traffic_frontier_v2_feedback_is_actionable,
};
use super::state::{ExecutionState, read_state_file, save_execution_state_bytes};
use std::{
    collections::BTreeMap,
    str::FromStr,
    sync::atomic::{AtomicU64, Ordering},
    time::{SystemTime, UNIX_EPOCH},
};
use std::{fs, os::unix::fs::PermissionsExt};

use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use chrono::{TimeZone, Utc};
use tokio_postgres::Config;

use super::*;
use crate::{
    control::automation::{
        WbAutomationBidReason, WbAutomationCampaignMetrics, WbAutomationDisableReason,
        WbAutomationHoldReason, WbAutomationObservation, WbAutomationPacingMode,
        WbAutomationPolicy, WbAutomationSkuObservation,
    },
    test_support::{mock_http, wb_budget_response},
    wb::{WbClient, WbCredentials},
};

const TEST_SELLER_SID: &str = "123e4567-e89b-42d3-a456-426614174000";
static FIXTURE_SEQUENCE: AtomicU64 = AtomicU64::new(1);
static POSTGRES_EXECUTOR_TEST_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

struct Fixture {
    root: PathBuf,
    policy: PathBuf,
    registry: PathBuf,
    reader_token: PathBuf,
    writer_token: PathBuf,
}

impl Fixture {
    fn new() -> Self {
        Self::new_for_campaign(39_682_633)
    }

    fn new_for_campaign(campaign_id: u64) -> Self {
        let id = FIXTURE_SEQUENCE.fetch_add(1, Ordering::Relaxed);
        let root = std::env::temp_dir().join(format!(
            "mcp-wb-automation-executor-{}-{id}",
            std::process::id()
        ));
        fs::create_dir(&root).unwrap();
        fs::set_permissions(&root, fs::Permissions::from_mode(0o700)).unwrap();
        let policy = root.join("policy.json");
        let registry = root.join("access.json");
        let reader_token = root.join("reader.token");
        let writer_token = root.join("writer.token");
        let mut test_policy = serde_json::from_slice::<WbAutomationPolicy>(include_bytes!(
            "../../../config/wb-automation-robot.json"
        ))
        .unwrap();
        test_policy.write_enabled = true;
        test_policy.bid_writes_enabled = true;
        test_policy.authorized_at = Utc.with_ymd_and_hms(2026, 8, 24, 7, 0, 0).unwrap();
        test_policy.observe_until = Utc.with_ymd_and_hms(2026, 8, 24, 7, 0, 1).unwrap();
        test_policy.authorization_expires_at = Utc.with_ymd_and_hms(2026, 9, 23, 7, 0, 0).unwrap();
        test_policy.autonomous_pacing = crate::control::automation::WbAutomationPacingMode::Enabled;
        test_policy.target_impressions_per_day = 5_000;
        test_policy.target_orders_per_day = 0;
        test_policy.traffic_frontier_bid_kopecks = None;
        test_policy.traffic_frontier_feedback_timeout_seconds = None;
        test_policy.traffic_frontier_min_feedback_impressions = None;
        test_policy.traffic_frontier_min_feedback_clicks = None;
        test_policy.max_bid_kopecks = 500;
        test_policy.bid_step_percent = 15;
        test_policy.daily_pause_threshold_minor = 25_000;
        test_policy.daily_spend_cap_minor = 30_000;
        test_policy.max_actions_per_day = 2;
        test_policy.cooldown_seconds = 21_600;
        test_policy.campaign_id = campaign_id;
        fs::write(&policy, serde_json::to_vec_pretty(&test_policy).unwrap()).unwrap();
        fs::write(
            &registry,
            serde_json::to_vec(&serde_json::json!({
                "version": 1,
                "actors": [{
                    "id": "manager",
                    "name": "Manager",
                    "role": "manager",
                    "oidc": {"username": "manager"}
                }],
                "accounts": [{
                    "id": "ip_domnyshev_wb",
                    "organization": "Test WB",
                    "marketplace": "wildberries",
                    "seller_client_id": "seller",
                    "manager_id": "manager",
                    "wildberries": {
                        "api_token_env": "UNUSED_WB_TOKEN",
                        "seller_sid": TEST_SELLER_SID
                    }
                }]
            }))
            .unwrap(),
        )
        .unwrap();
        fs::write(&reader_token, wb_token((1_u64 << 6) | (1_u64 << 30))).unwrap();
        fs::write(&writer_token, wb_token(1_u64 << 6)).unwrap();
        fs::set_permissions(&reader_token, fs::Permissions::from_mode(0o600)).unwrap();
        fs::set_permissions(&writer_token, fs::Permissions::from_mode(0o600)).unwrap();
        Self {
            root,
            policy,
            registry,
            reader_token,
            writer_token,
        }
    }

    fn executor(&self, reader_base_url: &str, writer_base_url: &str) -> WbAutomationExecutor {
        let mut executor = WbAutomationExecutor::from_files(
            &self.policy,
            &self.registry,
            &self.reader_token,
            &self.writer_token,
            &self.root,
            false,
            Duration::from_secs(2),
            None,
            "http://127.0.0.1:3128",
        )
        .unwrap();
        let account_id = executor.observer.policy().account_id.clone();
        executor
            .observer
            .replace_client_for_test(WbClient::new_for_test(
                Duration::from_secs(2),
                BTreeMap::from([(
                    account_id,
                    WbCredentials {
                        token: "test-reader".to_owned(),
                    },
                )]),
                reader_base_url,
                reader_base_url,
            ));
        executor.writer =
            WbBidWriteClient::new_for_test(writer_base_url, "test-writer", Duration::from_secs(2));
        executor
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.root);
    }
}

fn wb_token(scope: u64) -> String {
    let expires = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs()
        + 3_600;
    let header = URL_SAFE_NO_PAD.encode(br#"{"alg":"ES256","typ":"JWT"}"#);
    let claims = serde_json::json!({
        "acc": 3,
        "for": "self",
        "t": false,
        "s": scope,
        "exp": expires,
        "sid": TEST_SELLER_SID
    });
    let payload = URL_SAFE_NO_PAD.encode(serde_json::to_vec(&claims).unwrap());
    let signature = URL_SAFE_NO_PAD.encode([0_u8; 64]);
    format!("{header}.{payload}.{signature}")
}

fn campaign_response_for(campaign_id: u64, status: i32, bid: u64) -> serde_json::Value {
    campaign_response_with_bids(campaign_id, status, [bid; 3])
}

use crate::test_support::wb_campaign_v3 as campaign_response_with_bids;

fn minimum_bids_response() -> serde_json::Value {
    serde_json::json!({
        "bids": [
            {"nm_id": 449_627_598_u64, "bids": [{"currency": "RUB", "type": "search", "value": 102}]},
            {"nm_id": 449_627_015_u64, "bids": [{"currency": "RUB", "type": "search", "value": 102}]},
            {"nm_id": 497_424_314_u64, "bids": [{"currency": "RUB", "type": "search", "value": 102}]}
        ]
    })
}

fn reader_server(
    status: i32,
    bid: u64,
    current_date: &str,
    daily_spend_rubles: Option<u64>,
    stock: u64,
) -> (String, std::sync::mpsc::Receiver<String>) {
    reader_server_for(
        39_682_633,
        status,
        bid,
        current_date,
        daily_spend_rubles,
        stock,
    )
}

fn reader_server_for(
    campaign_id: u64,
    status: i32,
    bid: u64,
    current_date: &str,
    daily_spend_rubles: Option<u64>,
    stock: u64,
) -> (String, std::sync::mpsc::Receiver<String>) {
    // The previous business date must carry at least one per-SKU row.
    // Without it the observation has no attribution evidence at all and
    // holds fail-closed, so every write path below would stop being
    // exercised. The row is deliberately low-exposure (few views, no
    // orders) so the engine still reaches its bid-exploration branch.
    let previous_date = current_date
        .parse::<NaiveDate>()
        .expect("fixture current_date")
        .pred_opt()
        .expect("fixture previous_date")
        .format("%Y-%m-%d")
        .to_string();
    let mut stat_rows = vec![serde_json::json!({
        "date": previous_date,
        "nm_id": 449_627_598_u64,
        "views": 10,
        "clicks": 1,
        "sum": 1,
        "orders": 0,
        "sumPrice": 0
    })];
    if let Some(spend) = daily_spend_rubles {
        stat_rows.push(serde_json::json!({
            "date": current_date,
            "nm_id": 449_627_598_u64,
            "views": 10,
            "clicks": 1,
            "sum": spend,
            "orders": 0,
            "sumPrice": 0
        }));
    }
    let advertising_payload = serde_json::json!([{
        "advertId": campaign_id,
        "stats": stat_rows
    }]);
    mock_http(vec![
        (
            200,
            campaign_response_for(campaign_id, status, bid).to_string(),
        ),
        (200, minimum_bids_response().to_string()),
        (200, wb_budget_response(campaign_id, 1_000).to_string()),
        (200, advertising_payload.to_string()),
        (
            200,
            serde_json::json!({"data": {"items": [
                {"nmId": 449_627_598_u64, "warehouseId": 1, "quantity": stock},
                {"nmId": 449_627_015_u64, "warehouseId": 1, "quantity": stock},
                {"nmId": 497_424_314_u64, "warehouseId": 1, "quantity": stock}
            ]}})
            .to_string(),
        ),
    ])
}

fn campaign_level_reader_server_for(
    campaign_id: u64,
    status: i32,
    bids: [u64; 3],
    current_date: &str,
    daily_spend_rubles: u64,
    stock: u64,
) -> (String, std::sync::mpsc::Receiver<String>) {
    let previous_date = current_date
        .parse::<NaiveDate>()
        .expect("fixture current_date")
        .pred_opt()
        .expect("fixture previous_date")
        .format("%Y-%m-%d")
        .to_string();
    let advertising_payload = serde_json::json!([{
        "advertId": campaign_id,
        "stats": [
            {
                "date": previous_date,
                "views": 44,
                "clicks": 2,
                "sum": 2.19,
                "orders": 0,
                "sumPrice": 0
            },
            {
                "date": current_date,
                "views": 1,
                "clicks": 0,
                "sum": daily_spend_rubles,
                "orders": 0,
                "sumPrice": 0
            }
        ]
    }]);
    mock_http(vec![
        (
            200,
            campaign_response_with_bids(campaign_id, status, bids).to_string(),
        ),
        (200, minimum_bids_response().to_string()),
        (200, wb_budget_response(campaign_id, 1_000).to_string()),
        (200, advertising_payload.to_string()),
        (
            200,
            serde_json::json!({"data": {"items": [
                {"nmId": 449_627_598_u64, "warehouseId": 1, "quantity": stock},
                {"nmId": 449_627_015_u64, "warehouseId": 1, "quantity": stock},
                {"nmId": 497_424_314_u64, "warehouseId": 1, "quantity": stock}
            ]}})
            .to_string(),
        ),
    ])
}

fn traffic_frontier_v3_reader_server_for(
    campaign_id: u64,
    bids: [u64; 3],
    current_date: &str,
) -> (String, std::sync::mpsc::Receiver<String>) {
    let advertising_payload = serde_json::json!([{
        "advertId": campaign_id,
        "stats": [{
            "date": current_date,
            "views": 320,
            "clicks": 12,
            "sum": 10,
            "orders": 1,
            "sumPrice": 1_000
        }]
    }]);
    mock_http(vec![
        (
            200,
            campaign_response_with_bids(campaign_id, 9, bids).to_string(),
        ),
        (200, minimum_bids_response().to_string()),
        (200, wb_budget_response(campaign_id, 1_000).to_string()),
        (200, advertising_payload.to_string()),
        (
            200,
            serde_json::json!({"data": {"items": [
                {"nmId": 449_627_598_u64, "warehouseId": 1, "quantity": 10},
                {"nmId": 449_627_015_u64, "warehouseId": 1, "quantity": 10},
                {"nmId": 497_424_314_u64, "warehouseId": 1, "quantity": 10}
            ]}})
            .to_string(),
        ),
    ])
}

fn explicit_exposure_snapshot() -> (WbAutomationPolicy, WbAutomationSnapshot) {
    let mut policy = serde_json::from_slice::<WbAutomationPolicy>(include_bytes!(
        "../../../config/wb-automation-robot.json"
    ))
    .unwrap();
    policy.write_enabled = true;
    policy.bid_writes_enabled = true;
    policy.autonomous_pacing = crate::control::automation::WbAutomationPacingMode::Enabled;
    policy.traffic_frontier_bid_kopecks = None;
    policy.traffic_frontier_feedback_timeout_seconds = None;
    policy.max_bid_kopecks = 500;
    policy.bid_step_percent = 15;
    policy.max_actions_per_day = 2;
    policy.cooldown_seconds = 21_600;
    let observation = WbAutomationObservation {
        observed_at: now(),
        campaign_status: 9,
        paused_by_automation: false,
        budget_remaining_minor: 100_000,
        daily_spend_minor: 234,
        daily_spend_complete: true,
        actions_today: 0,
        last_action_at: None,
        attribution_complete: false,
        campaign_level_metrics: Some(crate::control::automation::WbAutomationCampaignMetrics {
            impressions: 44,
            clicks: 2,
            spend_minor: 219,
            attributed_orders: 0,
            attributed_revenue_minor: 0,
        }),
        current_campaign_metrics: Some(crate::control::automation::WbAutomationCampaignMetrics {
            impressions: 44,
            clicks: 2,
            spend_minor: 219,
            attributed_orders: 0,
            attributed_revenue_minor: 0,
        }),
        skus: policy
            .nm_ids
            .iter()
            .copied()
            .map(|nm_id| WbAutomationSkuObservation {
                nm_id,
                minimum_bid_kopecks: 102,
                current_bid_kopecks: 117,
                sellable_stock: 10,
                impressions: 0,
                clicks: 0,
                spend_minor: 0,
                attributed_orders: 0,
                attributed_revenue_minor: 0,
            })
            .collect(),
    };
    let decision = WbAutomationDecision {
        account_id: policy.account_id.clone(),
        campaign_id: policy.campaign_id,
        observed_at: observation.observed_at,
        action: WbAutomationAction::Hold {
            reason: WbAutomationHoldReason::AttributionIncomplete,
        },
        unresolved_stops: Vec::new(),
    };
    (
        policy,
        WbAutomationSnapshot {
            schema_version: 6,
            policy_sha256: "a".repeat(64),
            previous_business_date: now().date_naive().pred_opt().unwrap(),
            observation,
            decision,
        },
    )
}

fn execution_state(business_date: NaiveDate) -> ExecutionState {
    ExecutionState {
        schema_version: STATE_SCHEMA_VERSION,
        policy_sha256: String::new(),
        account_id: "ip_domnyshev_wb".to_owned(),
        campaign_id: 39_682_633,
        business_date,
        actions_today: 0,
        last_action_at: None,
        paused_for_daily_cap_on: None,
        pending: None,
        incident_class: None,
    }
}

fn now() -> DateTime<Utc> {
    Utc.with_ymd_and_hms(2026, 8, 25, 12, 0, 0).unwrap()
}

fn observation(status: i32, bid: u64) -> WbAutomationObservation {
    WbAutomationObservation {
        observed_at: now(),
        campaign_status: status,
        paused_by_automation: false,
        budget_remaining_minor: 100_000,
        daily_spend_minor: 0,
        daily_spend_complete: true,
        actions_today: 0,
        last_action_at: None,
        attribution_complete: true,
        campaign_level_metrics: None,
        current_campaign_metrics: None,
        skus: vec![WbAutomationSkuObservation {
            nm_id: 1,
            minimum_bid_kopecks: 102,
            current_bid_kopecks: bid,
            sellable_stock: 10,
            impressions: 0,
            clicks: 0,
            spend_minor: 0,
            attributed_orders: 0,
            attributed_revenue_minor: 0,
        }],
    }
}

fn state(pending: PendingAction) -> ExecutionState {
    ExecutionState {
        schema_version: STATE_SCHEMA_VERSION,
        policy_sha256: "a".repeat(64),
        account_id: "account".to_owned(),
        campaign_id: 1,
        business_date: now().date_naive(),
        actions_today: 1,
        last_action_at: Some(now()),
        paused_for_daily_cap_on: None,
        pending: Some(pending),
        incident_class: None,
    }
}

fn traffic_frontier_snapshot() -> (WbAutomationPolicy, WbAutomationSnapshot) {
    let (mut policy, mut snapshot) = explicit_exposure_snapshot();
    policy.autonomous_pacing = WbAutomationPacingMode::TrafficFrontierV2;
    policy.traffic_frontier_bid_kopecks = Some(540);
    policy.traffic_frontier_feedback_timeout_seconds = Some(1_800);
    policy.max_bid_kopecks = 3_000;
    policy.bid_step_percent = 5;
    policy.daily_pause_threshold_minor = 25_000;
    policy.daily_spend_cap_minor = 30_000;
    policy.max_actions_per_day = 50;
    policy.cooldown_seconds = 300;
    snapshot.observation.observed_at = Utc.with_ymd_and_hms(2026, 8, 25, 12, 0, 0).unwrap();
    snapshot.decision.observed_at = snapshot.observation.observed_at;
    snapshot.observation.daily_spend_minor = 234;
    snapshot.observation.current_campaign_metrics = Some(WbAutomationCampaignMetrics {
        impressions: 79,
        clicks: 2,
        spend_minor: 234,
        attributed_orders: 0,
        attributed_revenue_minor: 0,
    });
    snapshot.observation.skus[0].current_bid_kopecks = 134;
    snapshot.observation.skus[1].current_bid_kopecks = 134;
    snapshot.observation.skus[2].current_bid_kopecks = 117;
    (policy, snapshot)
}

fn traffic_frontier_v3_snapshot() -> (WbAutomationPolicy, WbAutomationSnapshot) {
    let (mut policy, mut snapshot) = traffic_frontier_snapshot();
    policy.autonomous_pacing = WbAutomationPacingMode::TrafficFrontierV3;
    policy.target_impressions_per_day = 1_500;
    policy.target_orders_per_day = 3;
    policy.traffic_frontier_feedback_timeout_seconds = Some(3_600);
    policy.traffic_frontier_min_feedback_impressions = Some(200);
    policy.traffic_frontier_min_feedback_clicks = Some(10);
    policy.max_actions_per_day = 12;
    policy.cooldown_seconds = 1_800;
    snapshot.observation.current_campaign_metrics = Some(WbAutomationCampaignMetrics {
        impressions: 320,
        clicks: 12,
        spend_minor: 1_000,
        attributed_orders: 1,
        attributed_revenue_minor: 100_000,
    });
    (policy, snapshot)
}

fn traffic_frontier_v4_snapshot() -> (WbAutomationPolicy, WbAutomationSnapshot) {
    let (mut policy, mut snapshot) = traffic_frontier_v3_snapshot();
    policy.autonomous_pacing = WbAutomationPacingMode::TrafficFrontierV4;
    policy.target_drr_basis_points = 1_500;
    policy.hard_drr_basis_points = 1_500;
    policy.traffic_frontier_bid_kopecks = Some(700);
    policy.traffic_frontier_feedback_timeout_seconds = Some(1_800);
    policy.bid_step_percent = 10;
    policy.max_actions_per_day = 48;
    snapshot.observation.current_campaign_metrics = Some(WbAutomationCampaignMetrics {
        impressions: 14,
        clicks: 0,
        spend_minor: 0,
        attributed_orders: 0,
        attributed_revenue_minor: 0,
    });
    for sku in &mut snapshot.observation.skus {
        sku.current_bid_kopecks = 500;
    }
    (policy, snapshot)
}

fn traffic_frontier_v3_baseline(snapshot: &WbAutomationSnapshot) -> WbAutomationSnapshot {
    let mut baseline = snapshot.clone();
    baseline.observation.observed_at -= ChronoDuration::hours(2);
    baseline.decision.observed_at = baseline.observation.observed_at;
    baseline.observation.current_campaign_metrics = Some(WbAutomationCampaignMetrics {
        impressions: 100,
        clicks: 2,
        spend_minor: 0,
        attributed_orders: 0,
        attributed_revenue_minor: 0,
    });
    baseline
}

fn postgres_legacy(
    executor: &WbAutomationExecutor,
    observed_at: DateTime<Utc>,
    incident_class: Option<&str>,
) -> WbAutomationLegacyStateSeed {
    WbAutomationLegacyStateSeed {
        policy_digest: executor.policy_sha256().to_owned(),
        business_date: wb_automation_business_date(observed_at),
        actions_today: 0,
        last_action_at: None,
        paused_for_daily_cap_on: None,
        incident_class: incident_class.map(str::to_owned),
        legacy_digest: sha256_domain(
            "wb-automation-test-legacy-v1",
            executor.policy_sha256().as_bytes(),
        ),
    }
}

fn test_reader(base_url: &str) -> WbClient {
    WbClient::new_for_test(
        Duration::from_secs(2),
        BTreeMap::from([(
            "ip_domnyshev_wb".to_owned(),
            WbCredentials {
                token: "test-reader".to_owned(),
            },
        )]),
        base_url,
        base_url,
    )
}
