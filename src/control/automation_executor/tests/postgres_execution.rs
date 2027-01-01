use super::*;

#[tokio::test]
#[ignore = "requires disposable WB automation PostgreSQL role"]
async fn automatic_pacing_executes_only_when_typed_policy_enables_it() {
    let database_url = std::env::var("WB_AUTOMATION_TEST_DATABASE_URL")
        .expect("test wrapper must provide the WB automation role");
    let _serial = POSTGRES_EXECUTOR_TEST_LOCK.lock().await;
    let config = Config::from_str(&database_url).unwrap();
    let store = WbAutomationPostgresStore::connect(&config).await.unwrap();
    store.verify_runtime_contract().await.unwrap();
    let observed_at = Utc::now();
    let current_date = postgres_clock::stats_date(observed_at);

    let enabled_campaign = 39_682_721;
    let enabled_fixture = postgres_clock::fixture(enabled_campaign, observed_at);
    let (enabled_reader, _) = campaign_level_reader_server_for(
        enabled_campaign,
        9,
        [117, 117, 117],
        &current_date,
        2,
        10,
    );
    let (enabled_writer, enabled_requests) = mock_http(vec![(200, "{}".to_owned())]);
    let enabled = enabled_fixture.executor(&enabled_reader, &enabled_writer);
    let enabled_legacy = WbAutomationLegacyStateSeed {
        policy_digest: enabled.policy_sha256().to_owned(),
        business_date: wb_automation_business_date(observed_at),
        actions_today: 0,
        last_action_at: None,
        paused_for_daily_cap_on: None,
        incident_class: None,
        legacy_digest: "c".repeat(64),
    };
    let paced = enabled
        .run_once_postgres(&store, &enabled_legacy, observed_at)
        .await
        .unwrap()
        .expect("enabled campaign lock is available");
    assert_eq!(
        paced.outcome,
        WbAutomationExecutionOutcome::WriteSentReconciliationRequired
    );
    assert!(matches!(
        paced.decision.action,
        WbAutomationAction::ChangeBids { ref changes }
            if changes.len() == 1
                && changes[0].reason == WbAutomationBidReason::AutonomousExposurePacing
    ));
    assert!(
        enabled_requests
            .recv_timeout(Duration::from_secs(1))
            .unwrap()
            .starts_with("PATCH /api/advert/v1/bids")
    );

    let disabled_campaign = 39_682_722;
    let disabled_fixture = postgres_clock::fixture(disabled_campaign, observed_at);
    let mut disabled_policy =
        serde_json::from_slice::<WbAutomationPolicy>(&fs::read(&disabled_fixture.policy).unwrap())
            .unwrap();
    disabled_policy.autonomous_pacing = WbAutomationPacingMode::Disabled;
    fs::write(
        &disabled_fixture.policy,
        serde_json::to_vec_pretty(&disabled_policy).unwrap(),
    )
    .unwrap();
    let (disabled_reader, _) = campaign_level_reader_server_for(
        disabled_campaign,
        9,
        [117, 117, 117],
        &current_date,
        2,
        10,
    );
    let (disabled_writer, disabled_requests) = mock_http(Vec::new());
    let disabled = disabled_fixture.executor(&disabled_reader, &disabled_writer);
    let disabled_legacy = WbAutomationLegacyStateSeed {
        policy_digest: disabled.policy_sha256().to_owned(),
        business_date: wb_automation_business_date(observed_at),
        actions_today: 0,
        last_action_at: None,
        paused_for_daily_cap_on: None,
        incident_class: None,
        legacy_digest: "d".repeat(64),
    };
    let held = disabled
        .run_once_postgres(&store, &disabled_legacy, observed_at)
        .await
        .unwrap()
        .expect("disabled campaign lock is available");
    assert_eq!(held.outcome, WbAutomationExecutionOutcome::Observed);
    assert!(matches!(
        held.decision.action,
        WbAutomationAction::Hold {
            reason: WbAutomationHoldReason::AttributionIncomplete
        }
    ));
    assert!(disabled_requests.try_recv().is_err());
}

#[tokio::test]
#[ignore = "requires disposable WB automation PostgreSQL role"]
async fn traffic_frontier_postgres_execution_uses_the_applied_feedback_baseline() {
    let database_url = std::env::var("WB_AUTOMATION_TEST_DATABASE_URL")
        .expect("test wrapper must provide the WB automation role");
    let _serial = POSTGRES_EXECUTOR_TEST_LOCK.lock().await;
    let config = Config::from_str(&database_url).unwrap();
    let store = WbAutomationPostgresStore::connect(&config).await.unwrap();
    store.verify_runtime_contract().await.unwrap();
    let observed_at = postgres_clock::feedback_observation_time(Utc::now());
    let current_date = postgres_clock::stats_date(observed_at);
    let campaign_id = 39_682_723;
    let fixture = postgres_clock::fixture(campaign_id, observed_at);
    let mut policy =
        serde_json::from_slice::<WbAutomationPolicy>(&fs::read(&fixture.policy).unwrap()).unwrap();
    policy.autonomous_pacing = WbAutomationPacingMode::TrafficFrontierV2;
    policy.traffic_frontier_bid_kopecks = Some(540);
    policy.traffic_frontier_feedback_timeout_seconds = Some(7_200);
    policy.max_bid_kopecks = 3_000;
    policy.bid_step_percent = 5;
    policy.max_actions_per_day = 50;
    policy.cooldown_seconds = 300;
    fs::write(&fixture.policy, serde_json::to_vec_pretty(&policy).unwrap()).unwrap();
    let (reader, _) =
        campaign_level_reader_server_for(campaign_id, 9, [117, 117, 117], &current_date, 2, 10);
    let (write_url, write_requests) = mock_http(vec![(200, "{}".to_owned())]);
    let executor = fixture.executor(&reader, &write_url);
    let legacy = WbAutomationLegacyStateSeed {
        policy_digest: executor.policy_sha256().to_owned(),
        business_date: wb_automation_business_date(observed_at),
        actions_today: 0,
        last_action_at: None,
        paused_for_daily_cap_on: None,
        incident_class: None,
        legacy_digest: "e".repeat(64),
    };
    let sent = executor
        .run_once_postgres(&store, &legacy, observed_at)
        .await
        .unwrap()
        .expect("traffic-frontier campaign lock is available");
    assert_eq!(
        sent.outcome,
        WbAutomationExecutionOutcome::WriteSentReconciliationRequired
    );
    assert!(matches!(
        sent.decision.action,
        WbAutomationAction::ChangeBids { ref changes }
            if changes[0].reason == WbAutomationBidReason::TrafficFrontierBootstrap
                && changes[0].nm_id == 449_627_015
                && changes[0].to_bid_kopecks == 540
    ));
    assert!(
        write_requests
            .recv_timeout(Duration::from_secs(1))
            .unwrap()
            .starts_with("PATCH /api/advert/v1/bids")
    );

    let readback_date = postgres_clock::stats_date(observed_at + ChronoDuration::seconds(1));
    let (readback_reader, _) =
        campaign_level_reader_server_for(campaign_id, 9, [117, 540, 117], &readback_date, 2, 10);
    let (readback_url, readback_requests) = mock_http(Vec::new());
    let readback_executor = fixture.executor(&readback_reader, &readback_url);
    let applied = readback_executor
        .run_once_postgres(&store, &legacy, observed_at + ChronoDuration::seconds(1))
        .await
        .unwrap()
        .expect("readback campaign lock is available");
    assert_eq!(applied.outcome, WbAutomationExecutionOutcome::Reconciled);
    assert!(readback_requests.try_recv().is_err());

    let feedback_date = postgres_clock::stats_date(observed_at + ChronoDuration::seconds(301));
    let (feedback_reader, _) =
        campaign_level_reader_server_for(campaign_id, 9, [117, 540, 117], &feedback_date, 2, 10);
    let (feedback_url, feedback_requests) = mock_http(Vec::new());
    let feedback_executor = fixture.executor(&feedback_reader, &feedback_url);
    let held = feedback_executor
        .run_once_postgres(&store, &legacy, observed_at + ChronoDuration::seconds(301))
        .await
        .unwrap()
        .expect("feedback campaign lock is available");
    assert_eq!(held.outcome, WbAutomationExecutionOutcome::Observed);
    assert_eq!(
        held.decision.action,
        WbAutomationAction::Hold {
            reason: WbAutomationHoldReason::TrafficFeedbackPending,
        }
    );
    assert!(feedback_requests.try_recv().is_err());

    let invalid_date = postgres_clock::stats_date(observed_at + ChronoDuration::seconds(302));
    let (invalid_reader, _) =
        campaign_level_reader_server_for(campaign_id, 9, [117, 540, 117], &invalid_date, 2, 10);
    let (invalid_write_url, invalid_write_requests) = mock_http(Vec::new());
    let invalid_executor = fixture.executor(&invalid_reader, &invalid_write_url);
    assert!(
        invalid_executor
            .run_explicit_exposure_increase_once_postgres(
                &store,
                &legacy,
                observed_at + ChronoDuration::seconds(302),
                policy.target_impressions_per_day - 1,
            )
            .await
            .is_err()
    );
    assert!(invalid_write_requests.try_recv().is_err());
}

#[tokio::test]
#[expect(
    clippy::significant_drop_tightening,
    reason = "the PostgreSQL campaign lease is consumed by explicit async release"
)]
#[ignore = "requires disposable WB automation PostgreSQL role"]
async fn postgres_executor_reserves_writes_and_reconciles_from_readback() {
    let database_url = std::env::var("WB_AUTOMATION_TEST_DATABASE_URL")
        .expect("test wrapper must provide the WB automation role");
    let _serial = POSTGRES_EXECUTOR_TEST_LOCK.lock().await;
    let observed_at = Utc::now();
    let fixture = postgres_clock::fixture(39_682_633, observed_at);
    let current_date = postgres_clock::stats_date(observed_at);
    let (reader_url, _) = reader_server(9, 102, &current_date, Some(0), 10);
    let (writer_url, writer_requests) = mock_http(vec![(200, "{}".to_owned())]);
    let mut executor = fixture.executor(&reader_url, &writer_url);
    let config = Config::from_str(&database_url).unwrap();
    let store = WbAutomationPostgresStore::connect(&config).await.unwrap();
    store.verify_runtime_contract().await.unwrap();
    let legacy = WbAutomationLegacyStateSeed {
        policy_digest: executor.policy_sha256().to_owned(),
        business_date: wb_automation_business_date(observed_at),
        actions_today: 0,
        last_action_at: None,
        paused_for_daily_cap_on: None,
        incident_class: None,
        legacy_digest: "f".repeat(64),
    };

    let first = executor
        .run_once_postgres(&store, &legacy, observed_at)
        .await
        .unwrap()
        .expect("campaign lock is available");
    assert_eq!(
        first.outcome,
        WbAutomationExecutionOutcome::WriteSentReconciliationRequired
    );
    assert_eq!(first.state_revision, 2);
    assert!(first.cycle_inserted);
    assert!(first.legacy_imported);
    assert!(
        writer_requests
            .recv_timeout(Duration::from_secs(1))
            .unwrap()
            .starts_with("PATCH /api/advert/v1/bids")
    );

    let readback_date = postgres_clock::stats_date(observed_at + ChronoDuration::minutes(1));
    let (readback_url, _) = reader_server(9, 117, &readback_date, None, 10);
    executor
        .observer
        .replace_client_for_test(WbClient::new_for_test(
            Duration::from_secs(2),
            BTreeMap::from([(
                "ip_domnyshev_wb".to_owned(),
                WbCredentials {
                    token: "test-reader".to_owned(),
                },
            )]),
            &readback_url,
            &readback_url,
        ));
    let reconciled = executor
        .run_once_postgres(&store, &legacy, observed_at + ChronoDuration::minutes(1))
        .await
        .unwrap()
        .expect("campaign lock is available");
    assert_eq!(reconciled.outcome, WbAutomationExecutionOutcome::Reconciled);
    assert_eq!(reconciled.state_revision, 3);
    assert!(!reconciled.legacy_imported);

    let lease = store
        .try_acquire_campaign("ip_domnyshev_wb", 39_682_633)
        .await
        .unwrap()
        .expect("executor released its campaign lock");
    let state = lease.load_state().await.unwrap().unwrap();
    assert_eq!(state.actions_today, 1);
    assert!(state.pending_idempotency_key.is_none());
    assert_eq!(state.revision, 3);
    lease.release().await.unwrap();
}

#[tokio::test]
#[expect(
    clippy::significant_drop_tightening,
    reason = "the PostgreSQL campaign lease is consumed by explicit async release"
)]
#[ignore = "requires disposable WB automation PostgreSQL role"]
async fn explicit_exposure_increase_uses_durable_write_and_exact_readback() {
    let database_url = std::env::var("WB_AUTOMATION_TEST_DATABASE_URL")
        .expect("test wrapper must provide the WB automation role");
    let _serial = POSTGRES_EXECUTOR_TEST_LOCK.lock().await;
    let campaign_id = 39_682_720;
    let observed_at = Utc::now();
    let fixture = postgres_clock::fixture(campaign_id, observed_at);
    let current_date = postgres_clock::stats_date(observed_at);
    let (reader_url, _) =
        campaign_level_reader_server_for(campaign_id, 9, [117, 117, 117], &current_date, 2, 10);
    let (writer_url, writer_requests) = mock_http(vec![(200, "{}".to_owned())]);
    let mut executor = fixture.executor(&reader_url, &writer_url);
    let config = Config::from_str(&database_url).unwrap();
    let store = WbAutomationPostgresStore::connect(&config).await.unwrap();
    store.verify_runtime_contract().await.unwrap();
    let legacy = WbAutomationLegacyStateSeed {
        policy_digest: executor.policy_sha256().to_owned(),
        business_date: wb_automation_business_date(observed_at),
        actions_today: 0,
        last_action_at: None,
        paused_for_daily_cap_on: None,
        incident_class: None,
        legacy_digest: "e".repeat(64),
    };

    let first = executor
        .run_explicit_exposure_increase_once_postgres(&store, &legacy, observed_at, 5_000)
        .await
        .unwrap()
        .expect("campaign lock is available");
    assert_eq!(
        first.outcome,
        WbAutomationExecutionOutcome::WriteSentReconciliationRequired
    );
    assert!(matches!(
        first.decision.action,
        WbAutomationAction::ChangeBids { ref changes }
            if changes == &[WbAutomationBidChange {
                nm_id: 449_627_598,
                from_bid_kopecks: 117,
                to_bid_kopecks: 134,
                reason: WbAutomationBidReason::ExplicitExposureTarget,
            }]
    ));
    let write_request = writer_requests
        .recv_timeout(Duration::from_secs(1))
        .unwrap();
    assert!(write_request.starts_with("PATCH /api/advert/v1/bids"));
    assert!(write_request.contains("\"nm_id\":449627598"));
    assert!(write_request.contains("\"bid_kopecks\":134"));

    let readback_date = postgres_clock::stats_date(observed_at + ChronoDuration::minutes(1));
    let (readback_url, _) =
        campaign_level_reader_server_for(campaign_id, 9, [134, 117, 117], &readback_date, 2, 10);
    executor
        .observer
        .replace_client_for_test(WbClient::new_for_test(
            Duration::from_secs(2),
            BTreeMap::from([(
                "ip_domnyshev_wb".to_owned(),
                WbCredentials {
                    token: "test-reader".to_owned(),
                },
            )]),
            &readback_url,
            &readback_url,
        ));
    let reconciled = executor
        .run_once_postgres(&store, &legacy, observed_at + ChronoDuration::minutes(1))
        .await
        .unwrap()
        .expect("campaign lock is available");
    assert_eq!(reconciled.outcome, WbAutomationExecutionOutcome::Reconciled);

    let lease = store
        .try_acquire_campaign("ip_domnyshev_wb", campaign_id)
        .await
        .unwrap()
        .expect("executor released its campaign lock");
    let state = lease.load_state().await.unwrap().unwrap();
    assert_eq!(state.actions_today, 1);
    assert!(state.pending_idempotency_key.is_none());
    assert_eq!(state.revision, 3);
    lease.release().await.unwrap();
}

#[tokio::test]
#[expect(
    clippy::significant_drop_tightening,
    reason = "the PostgreSQL campaign lease is consumed by explicit async release"
)]
#[ignore = "requires disposable WB automation PostgreSQL role"]
async fn explicit_quota_override_uses_v3_guards_durable_write_and_exact_readback() {
    let database_url = std::env::var("WB_AUTOMATION_TEST_DATABASE_URL")
        .expect("test wrapper must provide the WB automation role");
    let _serial = POSTGRES_EXECUTOR_TEST_LOCK.lock().await;
    let campaign_id = 39_682_726;
    let observed_at = postgres_clock::observation_time();
    let fixture = postgres_clock::fixture(campaign_id, observed_at);
    let mut policy =
        serde_json::from_slice::<WbAutomationPolicy>(&fs::read(&fixture.policy).unwrap()).unwrap();
    policy.autonomous_pacing = WbAutomationPacingMode::TrafficFrontierV3;
    policy.target_impressions_per_day = 1_500;
    policy.target_orders_per_day = 3;
    policy.traffic_frontier_bid_kopecks = Some(540);
    policy.traffic_frontier_feedback_timeout_seconds = Some(3_600);
    policy.traffic_frontier_min_feedback_impressions = Some(200);
    policy.traffic_frontier_min_feedback_clicks = Some(10);
    policy.max_bid_kopecks = 3_000;
    policy.bid_step_percent = 5;
    policy.max_actions_per_day = 12;
    policy.cooldown_seconds = 1_800;
    fs::write(&fixture.policy, serde_json::to_vec_pretty(&policy).unwrap()).unwrap();

    let business_date = wb_automation_business_date(observed_at);
    let current_date = business_date.format("%Y-%m-%d").to_string();
    let (reader_url, _) =
        traffic_frontier_v3_reader_server_for(campaign_id, [117, 134, 117], &current_date);
    let (writer_url, writer_requests) = mock_http(vec![(200, "{}".to_owned())]);
    let mut executor = fixture.executor(&reader_url, &writer_url);
    let config = Config::from_str(&database_url).unwrap();
    let store = WbAutomationPostgresStore::connect(&config).await.unwrap();
    store.verify_runtime_contract().await.unwrap();
    let legacy = WbAutomationLegacyStateSeed {
        policy_digest: executor.policy_sha256().to_owned(),
        business_date,
        actions_today: policy.max_actions_per_day,
        last_action_at: None,
        paused_for_daily_cap_on: None,
        incident_class: None,
        legacy_digest: "a".repeat(64),
    };
    let authorization_reference = "chat/2026-08-28/one-extra-audited-action";

    let first = executor
        .run_explicit_quota_override_once_postgres(
            &store,
            &legacy,
            observed_at,
            authorization_reference,
        )
        .await
        .unwrap()
        .expect("campaign lock is available");
    assert_eq!(
        first.outcome,
        WbAutomationExecutionOutcome::WriteSentReconciliationRequired
    );
    assert!(matches!(
        first.decision.action,
        WbAutomationAction::ChangeBids { ref changes }
            if changes == &[WbAutomationBidChange {
                nm_id: 449_627_598,
                from_bid_kopecks: 117,
                to_bid_kopecks: 540,
                reason: WbAutomationBidReason::TrafficFrontierBootstrap,
            }]
    ));
    let write_request = writer_requests
        .recv_timeout(Duration::from_secs(1))
        .unwrap();
    assert!(write_request.starts_with("PATCH /api/advert/v1/bids"));
    assert!(write_request.contains("\"nm_id\":449627598"));
    assert!(write_request.contains("\"bid_kopecks\":540"));

    let (readback_url, _) =
        traffic_frontier_v3_reader_server_for(campaign_id, [540, 134, 117], &current_date);
    executor
        .observer
        .replace_client_for_test(test_reader(&readback_url));
    let reconciled = executor
        .run_once_postgres(&store, &legacy, observed_at + ChronoDuration::minutes(1))
        .await
        .unwrap()
        .expect("campaign lock is available");
    assert_eq!(reconciled.outcome, WbAutomationExecutionOutcome::Reconciled);

    let lease = store
        .try_acquire_campaign("ip_domnyshev_wb", campaign_id)
        .await
        .unwrap()
        .expect("executor released its campaign lock");
    let state = lease.load_state().await.unwrap().unwrap();
    assert_eq!(state.actions_today, policy.max_actions_per_day + 1);
    assert!(state.pending_idempotency_key.is_none());
    assert_eq!(state.revision, 3);
    lease.release().await.unwrap();
}

#[tokio::test]
#[expect(
    clippy::significant_drop_tightening,
    reason = "the PostgreSQL campaign lease is consumed by explicit async release"
)]
#[ignore = "requires disposable WB automation PostgreSQL role"]
async fn explicit_resume_after_daily_cap_is_durable_and_clears_the_pause() {
    let database_url = std::env::var("WB_AUTOMATION_TEST_DATABASE_URL")
        .expect("test wrapper must provide the WB automation role");
    let _serial = POSTGRES_EXECUTOR_TEST_LOCK.lock().await;
    let campaign_id = 39_682_725;
    let observed_at = Utc::now();
    let fixture = postgres_clock::fixture(campaign_id, observed_at);
    let business_date = wb_automation_business_date(observed_at);
    let current_date = business_date.format("%Y-%m-%d").to_string();
    let paused_on = business_date.pred_opt().unwrap();
    // A paused campaign often has no current-day statistics row. Explicit
    // authorization may break that otherwise permanent evidence deadlock,
    // but only when the durable prior-day pause proves robot ownership.
    let (reader_url, _) = reader_server_for(campaign_id, 11, 200, &current_date, None, 10);
    let (writer_url, writer_requests) = mock_http(vec![(200, "{}".to_owned())]);
    let mut executor = fixture.executor(&reader_url, &writer_url);
    let config = Config::from_str(&database_url).unwrap();
    let store = WbAutomationPostgresStore::connect(&config).await.unwrap();
    store.verify_runtime_contract().await.unwrap();
    let legacy = WbAutomationLegacyStateSeed {
        policy_digest: executor.policy_sha256().to_owned(),
        business_date: paused_on,
        actions_today: 2,
        last_action_at: Some(observed_at - ChronoDuration::hours(12)),
        paused_for_daily_cap_on: Some(paused_on),
        incident_class: None,
        legacy_digest: "f".repeat(64),
    };

    let first = executor
        .run_explicit_resume_after_daily_cap_once_postgres(&store, &legacy, observed_at)
        .await
        .unwrap()
        .expect("campaign lock is available");
    assert_eq!(
        first.outcome,
        WbAutomationExecutionOutcome::WriteSentReconciliationRequired
    );
    assert_eq!(
        first.decision.action,
        WbAutomationAction::ResumeCampaignAfterDailyCap
    );
    assert!(
        writer_requests
            .recv_timeout(Duration::from_secs(1))
            .unwrap()
            .starts_with("GET /adv/v0/start")
    );

    let readback_date = postgres_clock::stats_date(observed_at + ChronoDuration::minutes(1));
    let (readback_url, _) = reader_server_for(campaign_id, 9, 200, &readback_date, Some(0), 10);
    executor
        .observer
        .replace_client_for_test(test_reader(&readback_url));
    let reconciled = executor
        .run_once_postgres(&store, &legacy, observed_at + ChronoDuration::minutes(1))
        .await
        .unwrap()
        .expect("campaign lock is available");
    assert_eq!(reconciled.outcome, WbAutomationExecutionOutcome::Reconciled);

    let lease = store
        .try_acquire_campaign("ip_domnyshev_wb", campaign_id)
        .await
        .unwrap()
        .expect("executor released its campaign lock");
    let state = lease.load_state().await.unwrap().unwrap();
    assert_eq!(state.business_date, business_date);
    assert_eq!(state.actions_today, 1);
    assert!(state.pending_idempotency_key.is_none());
    assert!(state.paused_for_daily_cap_on.is_none());
    assert_eq!(state.revision, 3);
    lease.release().await.unwrap();
}
