use super::*;

#[test]
fn durable_payloads_are_typed_visible_and_domain_separated() {
    let change = WbAutomationBidChange {
        nm_id: 1,
        from_bid_kopecks: 100,
        to_bid_kopecks: 115,
        reason: WbAutomationBidReason::LowExposureExploration,
    };
    let request = PendingActionKind::ChangeBids {
        changes: vec![change],
    };
    let mut action = WbAutomationDurableAction {
        idempotency_key: "1".repeat(64),
        cycle_id: "2".repeat(64),
        policy_digest: "3".repeat(64),
        request_digest: "4".repeat(64),
        action_kind: WbAutomationDurableActionKind::ChangeBids,
        request_json: serde_json::to_string(&request).unwrap(),
        status: WbAutomationDurableActionStatus::AwaitingReadback,
        reserved_at: now(),
        write_started_at: Some(now()),
        resolved_at: None,
        readback_cycle_id: None,
        last_error_class: None,
    };
    let pending = pending_from_durable_action(&action).unwrap();
    assert_eq!(pending.kind, request);
    assert!(pending_is_visible(&observation(9, 115), &pending));
    assert!(!pending_is_visible(&observation(9, 114), &pending));
    assert_eq!(
        durable_action_kind(&pending.kind),
        WbAutomationDurableActionKind::ChangeBids
    );

    let pause = PendingAction {
        reserved_at: now(),
        kind: PendingActionKind::PauseCampaignForDailyCap,
    };
    assert!(pending_is_visible(&observation(11, 100), &pause));
    assert!(!pending_is_visible(&observation(9, 100), &pause));
    assert_eq!(
        durable_action_kind(&pause.kind),
        WbAutomationDurableActionKind::PauseCampaignForDailyCap
    );
    assert_eq!(
        durable_pause_date(&pause),
        Some(wb_automation_business_date(now()))
    );
    let resume = PendingAction {
        reserved_at: now(),
        kind: PendingActionKind::ResumeCampaignAfterDailyCap,
    };
    assert!(pending_is_visible(&observation(9, 100), &resume));
    assert_eq!(
        durable_action_kind(&resume.kind),
        WbAutomationDurableActionKind::ResumeCampaignAfterDailyCap
    );
    assert_eq!(durable_pause_date(&resume), None);
    assert_eq!(durable_pause_date(&pending), None);
    assert_eq!(
        classify_postgres_write(&Ok(())).unwrap(),
        PostgresWriteResult::Sent
    );
    assert!(
        classify_postgres_write(&Err(WbGuardedWriteError::Permit(
            crate::control::automation_postgres::WbAutomationPostgresError::StateChanged,
        )))
        .is_err()
    );
    assert_eq!(
        classify_postgres_write(&Err(WbGuardedWriteError::Write(
            crate::control::wb::WbWriteError::InvalidRequest("coverage"),
        )))
        .unwrap(),
        PostgresWriteResult::NotSent
    );

    action.action_kind = WbAutomationDurableActionKind::PauseCampaignForDailyCap;
    assert!(pending_from_durable_action(&action).is_err());
    action.request_json = "{".to_owned();
    assert!(pending_from_durable_action(&action).is_err());
    assert_ne!(
        sha256_domain("wb-automation-cycle-v1", b"same"),
        sha256_domain("wb-automation-action-v1", b"same")
    );

    let decision = WbAutomationDecision {
        account_id: "account".to_owned(),
        campaign_id: 1,
        observed_at: now(),
        action: WbAutomationAction::Hold {
            reason: WbAutomationHoldReason::NoMaterialChange,
        },
        unresolved_stops: Vec::new(),
    };
    let receipt = postgres_receipt(
        decision,
        WbAutomationExecutionOutcome::Observed,
        "5".repeat(64),
        true,
        false,
        7,
    );
    assert_eq!(receipt.state_revision, 7);
    assert!(receipt.cycle_inserted);
}

#[test]
fn explicit_exposure_increase_is_single_step_and_preserves_stronger_guards() {
    let (policy, snapshot) = explicit_exposure_snapshot();
    let decision =
        explicit_exposure_increase_decision(&policy, &snapshot, policy.target_impressions_per_day)
            .unwrap();
    assert!(matches!(
        decision.action,
        WbAutomationAction::ChangeBids { ref changes }
            if changes == &[WbAutomationBidChange {
                nm_id: 449_627_598,
                from_bid_kopecks: 117,
                to_bid_kopecks: 134,
                reason: WbAutomationBidReason::ExplicitExposureTarget,
            }]
    ));

    assert!(
        explicit_exposure_increase_decision(
            &policy,
            &snapshot,
            policy.target_impressions_per_day - 1,
        )
        .is_err()
    );

    let mut guarded = snapshot.clone();
    guarded.decision.action = WbAutomationAction::Hold {
        reason: WbAutomationHoldReason::CooldownActive,
    };
    assert!(
        explicit_exposure_increase_decision(&policy, &guarded, policy.target_impressions_per_day,)
            .is_err()
    );

    let mut delivered = snapshot;
    delivered
        .observation
        .campaign_level_metrics
        .as_mut()
        .unwrap()
        .impressions = policy.low_exposure_max_impressions;
    assert!(
        explicit_exposure_increase_decision(
            &policy,
            &delivered,
            policy.target_impressions_per_day,
        )
        .is_err()
    );
}

#[test]
fn explicit_resume_requires_owned_pause_stock_budget_and_bid_corridor() {
    let (policy, mut snapshot) = explicit_exposure_snapshot();
    snapshot.observation.campaign_status = 11;
    snapshot.observation.paused_by_automation = true;
    snapshot.observation.daily_spend_complete = false;
    snapshot.decision.action = WbAutomationAction::Hold {
        reason: WbAutomationHoldReason::SpendDataIncomplete,
    };
    assert_eq!(
        explicit_resume_after_daily_cap_decision(&policy, &snapshot)
            .unwrap()
            .action,
        WbAutomationAction::ResumeCampaignAfterDailyCap
    );

    let mut no_stock = snapshot.clone();
    for sku in &mut no_stock.observation.skus {
        sku.sellable_stock = policy.min_sellable_stock;
    }
    assert!(explicit_resume_after_daily_cap_decision(&policy, &no_stock).is_err());

    let mut exhausted = snapshot.clone();
    exhausted.observation.budget_remaining_minor = 0;
    exhausted.decision.action = WbAutomationAction::Hold {
        reason: WbAutomationHoldReason::BudgetExhausted,
    };
    assert!(explicit_resume_after_daily_cap_decision(&policy, &exhausted).is_err());

    let mut outside_corridor = snapshot;
    outside_corridor.observation.skus[0].current_bid_kopecks = policy.max_bid_kopecks + 1;
    assert!(explicit_resume_after_daily_cap_decision(&policy, &outside_corridor).is_err());
}

#[test]
fn autonomous_pacing_uses_target_and_campaign_efficiency_guards() {
    let (policy, snapshot) = explicit_exposure_snapshot();
    let decision = autonomous_exposure_pacing_decision(&policy, &snapshot)
        .unwrap()
        .expect("campaign below target has a bounded pacing step");
    assert!(matches!(
        decision.action,
        WbAutomationAction::ChangeBids { ref changes }
            if changes == &[WbAutomationBidChange {
                nm_id: 449_627_598,
                from_bid_kopecks: 117,
                to_bid_kopecks: 134,
                reason: WbAutomationBidReason::AutonomousExposurePacing,
            }]
    ));

    let mut delivered = snapshot.clone();
    delivered
        .observation
        .campaign_level_metrics
        .as_mut()
        .unwrap()
        .impressions = policy.target_impressions_per_day;
    assert_eq!(
        autonomous_exposure_pacing_decision(&policy, &delivered).unwrap(),
        None
    );

    let mut no_orders = snapshot.clone();
    no_orders
        .observation
        .campaign_level_metrics
        .as_mut()
        .unwrap()
        .clicks = policy.no_order_reduce_clicks;
    assert_eq!(
        autonomous_exposure_pacing_decision(&policy, &no_orders).unwrap(),
        None
    );

    let mut expensive = snapshot.clone();
    let metrics = expensive
        .observation
        .campaign_level_metrics
        .as_mut()
        .unwrap();
    metrics.attributed_orders = 1;
    metrics.attributed_revenue_minor = 1_000;
    metrics.spend_minor = 200;
    assert_eq!(
        autonomous_exposure_pacing_decision(&policy, &expensive).unwrap(),
        None
    );

    let mut guarded = snapshot;
    guarded.decision.action = WbAutomationAction::Hold {
        reason: WbAutomationHoldReason::CooldownActive,
    };
    assert_eq!(
        autonomous_exposure_pacing_decision(&policy, &guarded).unwrap(),
        None
    );

    let (policy, mut missing_metrics) = explicit_exposure_snapshot();
    missing_metrics.observation.campaign_level_metrics = None;
    assert_eq!(
        autonomous_exposure_pacing_decision(&policy, &missing_metrics).unwrap(),
        None
    );

    let (policy, mut no_candidate) = explicit_exposure_snapshot();
    for sku in &mut no_candidate.observation.skus {
        sku.current_bid_kopecks = policy.max_bid_kopecks;
    }
    assert_eq!(
        autonomous_exposure_pacing_decision(&policy, &no_candidate).unwrap(),
        None
    );
}
