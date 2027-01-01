use super::*;

#[tokio::test]
#[ignore = "requires disposable WB automation PostgreSQL role"]
async fn postgres_executor_covers_holds_caps_pauses_and_ambiguous_readback() {
    let database_url = std::env::var("WB_AUTOMATION_TEST_DATABASE_URL")
        .expect("test wrapper must provide the WB automation role");
    let _serial = POSTGRES_EXECUTOR_TEST_LOCK.lock().await;
    let config = Config::from_str(&database_url).unwrap();
    let store = WbAutomationPostgresStore::connect(&config).await.unwrap();
    let observed_at = Utc::now();
    let current_date = postgres_clock::stats_date(observed_at);

    let observed_campaign = 39_682_700;
    let observed_fixture = postgres_clock::fixture(observed_campaign, observed_at);
    let (reader_url, _) = reader_server_for(observed_campaign, 9, 102, &current_date, None, 3);
    let observed_executor = observed_fixture.executor(&reader_url, "http://127.0.0.1:1");
    assert_eq!(observed_executor.policy().campaign_id, observed_campaign);
    let observed_legacy = postgres_legacy(&observed_executor, observed_at, None);
    assert_eq!(
        observed_executor
            .run_once_postgres(&store, &observed_legacy, observed_at)
            .await
            .unwrap()
            .unwrap()
            .outcome,
        WbAutomationExecutionOutcome::Observed
    );

    let cap_campaign = 39_682_701;
    let cap_fixture = postgres_clock::fixture(cap_campaign, observed_at);
    // Not active at the ceiling: nothing left to stop, lock without a write.
    let (cap_url, _) = reader_server_for(cap_campaign, 11, 102, &current_date, Some(300), 10);
    let mut cap_executor = cap_fixture.executor(&cap_url, "http://127.0.0.1:1");
    let cap_legacy = postgres_legacy(&cap_executor, observed_at, None);
    let capped = cap_executor
        .run_once_postgres(&store, &cap_legacy, observed_at)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(capped.outcome, WbAutomationExecutionOutcome::IncidentLocked);
    assert_eq!(capped.state_revision, 2);
    let clean_date = postgres_clock::stats_date(observed_at + ChronoDuration::minutes(1));
    let (clean_url, _) = reader_server_for(cap_campaign, 9, 102, &clean_date, None, 10);
    cap_executor
        .observer
        .replace_client_for_test(test_reader(&clean_url));
    assert_eq!(
        cap_executor
            .run_once_postgres(
                &store,
                &cap_legacy,
                observed_at + ChronoDuration::minutes(1),
            )
            .await
            .unwrap()
            .unwrap()
            .outcome,
        WbAutomationExecutionOutcome::IncidentLocked
    );

    let pause_campaign = 39_682_702;
    let pause_fixture = postgres_clock::fixture(pause_campaign, observed_at);
    let (pause_url, _) = reader_server_for(pause_campaign, 9, 102, &current_date, Some(250), 10);
    let (pause_writer_url, pause_requests) = mock_http(vec![(200, "{}".to_owned())]);
    let mut pause_executor = pause_fixture.executor(&pause_url, &pause_writer_url);
    let pause_legacy = postgres_legacy(&pause_executor, observed_at, None);
    pause_executor
        .run_once_postgres(&store, &pause_legacy, observed_at)
        .await
        .unwrap()
        .unwrap();
    assert!(
        pause_requests
            .recv_timeout(Duration::from_secs(1))
            .unwrap()
            .starts_with("GET /adv/v0/pause")
    );
    let pause_readback_date = postgres_clock::stats_date(observed_at + ChronoDuration::minutes(1));
    let (pause_readback_url, _) =
        reader_server_for(pause_campaign, 11, 102, &pause_readback_date, None, 10);
    pause_executor
        .observer
        .replace_client_for_test(test_reader(&pause_readback_url));
    assert_eq!(
        pause_executor
            .run_once_postgres(
                &store,
                &pause_legacy,
                observed_at + ChronoDuration::minutes(1),
            )
            .await
            .unwrap()
            .unwrap()
            .outcome,
        WbAutomationExecutionOutcome::Reconciled
    );
    let next_day = observed_at + ChronoDuration::days(1);
    let next_date = wb_automation_business_date(next_day)
        .format("%Y-%m-%d")
        .to_string();
    let (resume_url, _) = reader_server_for(pause_campaign, 11, 102, &next_date, None, 10);
    pause_executor
        .observer
        .replace_client_for_test(test_reader(&resume_url));
    let resume = pause_executor
        .run_once_postgres(&store, &pause_legacy, next_day)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(resume.outcome, WbAutomationExecutionOutcome::Observed);
    assert_eq!(resume.state_revision, 3);

    let ambiguous_campaign = 39_682_703;
    let ambiguous_fixture = postgres_clock::fixture(ambiguous_campaign, observed_at);
    let (ambiguous_url, _) =
        reader_server_for(ambiguous_campaign, 9, 102, &current_date, Some(0), 10);
    let (ambiguous_writer_url, _) = mock_http(vec![(500, "{}".to_owned())]);
    let ambiguous_executor = ambiguous_fixture.executor(&ambiguous_url, &ambiguous_writer_url);
    let ambiguous_legacy = postgres_legacy(&ambiguous_executor, observed_at, None);
    let ambiguous = ambiguous_executor
        .run_once_postgres(&store, &ambiguous_legacy, observed_at)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        ambiguous.outcome,
        WbAutomationExecutionOutcome::WriteSentReconciliationRequired
    );
    assert_eq!(ambiguous.state_revision, 3);
}

#[tokio::test]
#[expect(
    clippy::significant_drop_tightening,
    reason = "campaign leases are deliberately held across lock-contention assertions"
)]
#[ignore = "requires disposable WB automation PostgreSQL role"]
async fn postgres_executor_recovers_each_preexisting_pending_state_without_retry() {
    let database_url = std::env::var("WB_AUTOMATION_TEST_DATABASE_URL")
        .expect("test wrapper must provide the WB automation role");
    let _serial = POSTGRES_EXECUTOR_TEST_LOCK.lock().await;
    let config = Config::from_str(&database_url).unwrap();
    let store = WbAutomationPostgresStore::connect(&config).await.unwrap();
    let observed_at = Utc::now();
    let current_date = postgres_clock::stats_date(observed_at);

    let locked_campaign = 39_682_710;
    let locked_fixture = postgres_clock::fixture(locked_campaign, observed_at);
    let (locked_url, _) = reader_server_for(locked_campaign, 9, 102, &current_date, None, 3);
    let locked_executor = locked_fixture.executor(&locked_url, "http://127.0.0.1:1");
    let locked_legacy = postgres_legacy(&locked_executor, observed_at, None);
    let lock_owner = WbAutomationPostgresStore::connect(&config).await.unwrap();
    let held = lock_owner
        .try_acquire_campaign("ip_domnyshev_wb", locked_campaign)
        .await
        .unwrap()
        .unwrap();
    assert!(
        locked_executor
            .run_once_postgres(&store, &locked_legacy, observed_at)
            .await
            .unwrap()
            .is_none()
    );
    held.release().await.unwrap();

    let rollover_campaign = 39_682_711;
    let rollover_fixture = postgres_clock::fixture(rollover_campaign, observed_at);
    let (rollover_url, _) = reader_server_for(rollover_campaign, 9, 102, &current_date, None, 3);
    let rollover_executor = rollover_fixture.executor(&rollover_url, "http://127.0.0.1:1");
    let mut rollover_legacy = postgres_legacy(&rollover_executor, observed_at, None);
    rollover_legacy.business_date = rollover_legacy.business_date.pred_opt().unwrap();
    rollover_legacy.actions_today = 2;
    rollover_legacy.last_action_at = Some(observed_at - ChronoDuration::hours(1));
    assert_eq!(
        rollover_executor
            .run_once_postgres(&store, &rollover_legacy, observed_at)
            .await
            .unwrap()
            .unwrap()
            .outcome,
        WbAutomationExecutionOutcome::Observed
    );

    let cancelled_campaign = 39_682_712;
    let cancelled_fixture = postgres_clock::fixture(cancelled_campaign, observed_at);
    let cancelled_date = postgres_clock::stats_date(observed_at + ChronoDuration::minutes(1));
    let (cancelled_url, _) =
        reader_server_for(cancelled_campaign, 9, 102, &cancelled_date, None, 10);
    let cancelled_executor = cancelled_fixture.executor(&cancelled_url, "http://127.0.0.1:1");
    let cancelled_legacy = postgres_legacy(&cancelled_executor, observed_at, None);
    seed_postgres_bid_action(
        &store,
        &cancelled_executor,
        &cancelled_legacy,
        observed_at,
        false,
    )
    .await;
    let cancelled = cancelled_executor
        .run_once_postgres(
            &store,
            &cancelled_legacy,
            observed_at + ChronoDuration::minutes(1),
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        cancelled.outcome,
        WbAutomationExecutionOutcome::ReservationCancelled
    );
    assert_eq!(cancelled.state_revision, 3);

    let pending_campaign = 39_682_713;
    let pending_fixture = postgres_clock::fixture(pending_campaign, observed_at);
    let pending_date = postgres_clock::stats_date(observed_at + ChronoDuration::minutes(1));
    let (pending_url, _) = reader_server_for(pending_campaign, 9, 102, &pending_date, None, 10);
    let mut pending_executor = pending_fixture.executor(&pending_url, "http://127.0.0.1:1");
    let pending_legacy = postgres_legacy(&pending_executor, observed_at, None);
    seed_postgres_bid_action(
        &store,
        &pending_executor,
        &pending_legacy,
        observed_at,
        true,
    )
    .await;
    let awaiting = pending_executor
        .run_once_postgres(
            &store,
            &pending_legacy,
            observed_at + ChronoDuration::minutes(1),
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        awaiting.outcome,
        WbAutomationExecutionOutcome::AwaitingReadback
    );
    assert_eq!(awaiting.state_revision, 2);
    let still_waiting_date = postgres_clock::stats_date(observed_at + ChronoDuration::minutes(2));
    let (still_waiting_url, _) =
        reader_server_for(pending_campaign, 9, 102, &still_waiting_date, None, 10);
    pending_executor
        .observer
        .replace_client_for_test(test_reader(&still_waiting_url));
    assert_eq!(
        pending_executor
            .run_once_postgres(
                &store,
                &pending_legacy,
                observed_at + ChronoDuration::minutes(2),
            )
            .await
            .unwrap()
            .unwrap()
            .outcome,
        WbAutomationExecutionOutcome::AwaitingReadback
    );
    let stale_date = postgres_clock::stats_date(observed_at + ChronoDuration::minutes(10));
    let (stale_url, _) = reader_server_for(pending_campaign, 9, 102, &stale_date, None, 10);
    pending_executor
        .observer
        .replace_client_for_test(test_reader(&stale_url));
    let incident = pending_executor
        .run_once_postgres(
            &store,
            &pending_legacy,
            observed_at + ChronoDuration::minutes(10),
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        incident.outcome,
        WbAutomationExecutionOutcome::IncidentLocked
    );
    assert_eq!(incident.state_revision, 3);
    let locked_readback_date =
        postgres_clock::stats_date(observed_at + ChronoDuration::seconds(630));
    let (locked_readback_url, _) =
        reader_server_for(pending_campaign, 9, 102, &locked_readback_date, None, 10);
    pending_executor
        .observer
        .replace_client_for_test(test_reader(&locked_readback_url));
    assert_eq!(
        pending_executor
            .run_once_postgres(
                &store,
                &pending_legacy,
                observed_at + ChronoDuration::seconds(630),
            )
            .await
            .unwrap()
            .unwrap()
            .outcome,
        WbAutomationExecutionOutcome::IncidentLocked
    );
    let late_readback_date = postgres_clock::stats_date(observed_at + ChronoDuration::minutes(11));
    let (late_readback_url, _) =
        reader_server_for(pending_campaign, 9, 117, &late_readback_date, None, 10);
    pending_executor
        .observer
        .replace_client_for_test(test_reader(&late_readback_url));
    let recovered = pending_executor
        .run_once_postgres(
            &store,
            &pending_legacy,
            observed_at + ChronoDuration::minutes(11),
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(recovered.outcome, WbAutomationExecutionOutcome::Reconciled);
    assert_eq!(recovered.state_revision, 4);

    let mut wrong_legacy = pending_legacy;
    wrong_legacy.legacy_digest = "0".repeat(64);
    assert!(
        pending_executor
            .run_once_postgres(
                &store,
                &wrong_legacy,
                observed_at + ChronoDuration::minutes(12),
            )
            .await
            .is_err()
    );
}

#[expect(
    clippy::significant_drop_tightening,
    reason = "the helper consumes its campaign lease through explicit async release"
)]
async fn seed_postgres_bid_action(
    store: &WbAutomationPostgresStore,
    executor: &WbAutomationExecutor,
    legacy: &WbAutomationLegacyStateSeed,
    observed_at: DateTime<Utc>,
    write_started: bool,
) {
    let campaign_id = executor.policy().campaign_id;
    let mut lease = store
        .try_acquire_campaign("ip_domnyshev_wb", campaign_id)
        .await
        .unwrap()
        .unwrap();
    lease.initialize_from_legacy(legacy).await.unwrap();
    let cycle_id = sha256_domain(
        "wb-automation-test-cycle-v1",
        campaign_id.to_string().as_bytes(),
    );
    lease
        .persist_shadow_cycle(
            &cycle_id,
            executor.policy_sha256(),
            observed_at,
            wb_automation_business_date(observed_at),
            1,
            "{}",
            "{}",
        )
        .await
        .unwrap();
    let request = PendingActionKind::ChangeBids {
        changes: vec![WbAutomationBidChange {
            nm_id: 449_627_598,
            from_bid_kopecks: 102,
            to_bid_kopecks: 117,
            reason: WbAutomationBidReason::LowExposureExploration,
        }],
    };
    let request_json = serde_json::to_string(&request).unwrap();
    let idempotency_key = sha256_domain(
        "wb-automation-test-action-v1",
        campaign_id.to_string().as_bytes(),
    );
    lease
        .reserve_action(&WbAutomationActionReservation {
            idempotency_key: idempotency_key.clone(),
            cycle_id,
            policy_digest: executor.policy_sha256().to_owned(),
            request_digest: sha256_domain("wb-automation-test-request-v1", request_json.as_bytes()),
            action_kind: WbAutomationDurableActionKind::ChangeBids,
            request_json,
            business_date: wb_automation_business_date(observed_at),
            expected_state_revision: 1,
            max_actions_per_day: 2,
        })
        .await
        .unwrap();
    if write_started {
        lease.mark_write_started(&idempotency_key, 2).await.unwrap();
    }
    lease.release().await.unwrap();
}
