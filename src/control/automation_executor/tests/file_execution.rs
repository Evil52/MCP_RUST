use super::*;

#[tokio::test]
async fn executor_writes_once_reconciles_and_locks_incidents() {
    let fixture = Fixture::new();
    let (reader_url, _) = reader_server(9, 102, "2026-08-25", Some(0), 10);
    let (writer_url, writer_requests) = mock_http(vec![(200, "{}".to_owned())]);
    let mut executor = fixture.executor(&reader_url, &writer_url);
    assert!(format!("{executor:?}").contains("ip_domnyshev_wb"));

    let first = executor.run_once(now()).await.unwrap();
    assert_eq!(
        first.outcome,
        WbAutomationExecutionOutcome::WriteSentReconciliationRequired
    );
    assert!(
        writer_requests
            .recv_timeout(Duration::from_secs(1))
            .unwrap()
            .starts_with("PATCH /api/advert/v1/bids")
    );

    let (reconcile_url, _) = reader_server(9, 117, "2026-08-25", None, 10);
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
            &reconcile_url,
            &reconcile_url,
        ));
    let reconciled = executor
        .run_once(now() + ChronoDuration::minutes(1))
        .await
        .unwrap();
    assert_eq!(reconciled.outcome, WbAutomationExecutionOutcome::Reconciled);

    let mut locked = read_state_file(&fixture.root.join("execution-state.json"))
        .unwrap()
        .unwrap();
    locked.incident_class = Some("manual_test_lock".to_owned());
    save_execution_state(&fixture.root, &locked).unwrap();
    let (locked_url, _) = reader_server(9, 117, "2026-08-25", None, 10);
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
            &locked_url,
            &locked_url,
        ));
    assert_eq!(
        executor
            .run_once(now() + ChronoDuration::minutes(2))
            .await
            .unwrap()
            .outcome,
        WbAutomationExecutionOutcome::IncidentLocked
    );
}

#[tokio::test]
async fn low_stock_at_minimum_is_observed_without_a_write() {
    let fixture = Fixture::new();
    let (reader_url, _) = reader_server(9, 102, "2026-08-25", None, 3);
    let executor = fixture.executor(&reader_url, "http://127.0.0.1:1");
    assert_eq!(
        executor.run_once(now()).await.unwrap().outcome,
        WbAutomationExecutionOutcome::Observed
    );
}

#[tokio::test]
async fn pause_and_resume_pending_actions_use_guarded_status_writes() {
    let fixture = Fixture::new();
    let mut stored = execution_state(now().date_naive());
    stored.policy_sha256 = "unused".to_owned();

    for (kind, expected_path) in [
        (
            PendingActionKind::PauseCampaignForDailyCap,
            "GET /adv/v0/pause?id=39682633",
        ),
        (
            PendingActionKind::ResumeCampaignAfterDailyCap,
            "GET /adv/v0/start?id=39682633",
        ),
    ] {
        let pending = PendingAction {
            reserved_at: now(),
            kind,
        };
        stored.pending = Some(pending.clone());
        save_execution_state(&fixture.root, &stored).unwrap();
        let (writer_url, requests) = mock_http(vec![(200, "{}".to_owned())]);
        let executor = fixture.executor("http://127.0.0.1:1", &writer_url);
        executor.send_pending(&pending).await.unwrap();
        assert!(
            requests
                .recv_timeout(Duration::from_secs(1))
                .unwrap()
                .starts_with(expected_path)
        );
    }

    let pending = PendingAction {
        reserved_at: now(),
        kind: PendingActionKind::PauseCampaignForDailyCap,
    };
    stored.pending = Some(pending.clone());
    save_execution_state(&fixture.root, &stored).unwrap();
    let executor = fixture.executor("http://127.0.0.1:1", "http://127.0.0.1:1");
    assert!(executor.send_pending(&pending).await.is_err());
}

/// Spend below the ceiling still follows the ordinary soft-pause path.
#[tokio::test]
async fn spend_below_the_daily_cap_still_pauses_rather_than_locking() {
    let fixture = Fixture::new();
    let (reader_url, _) = reader_server(9, 102, "2026-08-25", Some(250), 10);
    let (writer_url, writer_requests) = mock_http(vec![(200, "{}".to_owned())]);
    let executor = fixture.executor(&reader_url, &writer_url);

    let receipt = executor.run_once(now()).await.unwrap();

    assert_eq!(
        receipt.outcome,
        WbAutomationExecutionOutcome::WriteSentReconciliationRequired
    );
    assert!(
        writer_requests
            .recv_timeout(Duration::from_secs(1))
            .unwrap()
            .starts_with("GET /adv/v0/pause")
    );
    let state = read_state_file(&fixture.root.join("execution-state.json"))
        .unwrap()
        .unwrap();
    assert!(state.incident_class.is_none());
}

#[tokio::test]
async fn action_counter_overflow_fails_before_any_write() {
    let fixture = Fixture::new();
    let (reader_url, _) = reader_server(9, 102, "2026-08-25", Some(250), 10);
    let executor = fixture.executor(&reader_url, "http://127.0.0.1:1");
    let mut stored = execution_state(now().date_naive());
    stored.policy_sha256 = executor.observer.policy_sha256().to_owned();
    stored.actions_today = u32::MAX;
    save_execution_state(&fixture.root, &stored).unwrap();
    assert!(executor.run_once(now()).await.is_err());
}

#[tokio::test]
async fn executor_rejects_invalid_inputs_and_resets_a_previous_business_day() {
    let invalid_fixture = Fixture::new();
    let mut invalid_policy = serde_json::from_slice::<serde_json::Value>(include_bytes!(
        "../../../../config/wb-automation-robot.json"
    ))
    .unwrap();
    invalid_policy["allow_budget_top_up"] = serde_json::Value::Bool(true);
    fs::write(
        &invalid_fixture.policy,
        serde_json::to_vec(&invalid_policy).unwrap(),
    )
    .unwrap();
    assert!(
        WbAutomationExecutor::from_files(
            &invalid_fixture.policy,
            &invalid_fixture.registry,
            &invalid_fixture.reader_token,
            &invalid_fixture.writer_token,
            &invalid_fixture.root,
            false,
            Duration::from_secs(2),
            None,
            "http://127.0.0.1:3128",
        )
        .is_err()
    );

    let mismatch_fixture = Fixture::new();
    let (unused_reader, _) = reader_server(9, 102, "2026-08-25", None, 3);
    let mismatch_executor = mismatch_fixture.executor(&unused_reader, "http://127.0.0.1:1");
    let mut mismatch = execution_state(now().date_naive());
    mismatch.policy_sha256 = "wrong".to_owned();
    save_execution_state(&mismatch_fixture.root, &mismatch).unwrap();
    assert!(mismatch_executor.run_once(now()).await.is_err());

    let reset_fixture = Fixture::new();
    let (reader_url, _) = reader_server(9, 102, "2026-08-25", None, 3);
    let reset_executor = reset_fixture.executor(&reader_url, "http://127.0.0.1:1");
    let mut previous = execution_state(now().date_naive().pred_opt().unwrap());
    previous.policy_sha256 = reset_executor.observer.policy_sha256().to_owned();
    previous.actions_today = u32::MAX;
    previous.paused_for_daily_cap_on = Some(previous.business_date);
    save_execution_state(&reset_fixture.root, &previous).unwrap();
    assert_eq!(
        reset_executor.run_once(now()).await.unwrap().outcome,
        WbAutomationExecutionOutcome::Observed
    );
    let reset = read_state_file(&reset_fixture.root.join("execution-state.json"))
        .unwrap()
        .unwrap();
    assert_eq!(reset.business_date, now().date_naive());
    assert_eq!(reset.actions_today, 0);
}
