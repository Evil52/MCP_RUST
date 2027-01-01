use super::*;

#[test]
fn readback_reconciles_exact_bid_and_daily_pause_states() {
    let pending = PendingAction {
        reserved_at: now() - ChronoDuration::minutes(10),
        kind: PendingActionKind::ChangeBids {
            changes: vec![WbAutomationBidChange {
                nm_id: 1,
                from_bid_kopecks: 100,
                to_bid_kopecks: 115,
                reason: WbAutomationBidReason::LowExposureExploration,
            }],
        },
    };
    let mut applied = state(pending.clone());
    assert_eq!(
        reconcile_pending(&observation(9, 115), &mut applied, &pending),
        WbAutomationExecutionOutcome::Reconciled
    );
    assert!(applied.pending.is_none());

    let pause = PendingAction {
        reserved_at: now() - ChronoDuration::minutes(10),
        kind: PendingActionKind::PauseCampaignForDailyCap,
    };
    let mut paused = state(pause.clone());
    assert_eq!(
        reconcile_pending(&observation(11, 115), &mut paused, &pause),
        WbAutomationExecutionOutcome::Reconciled
    );
    assert_eq!(paused.paused_for_daily_cap_on, Some(now().date_naive()));
}

#[test]
fn ambiguous_write_waits_then_locks_without_retry() {
    let pending = PendingAction {
        reserved_at: now() - ChronoDuration::minutes(1),
        kind: PendingActionKind::ResumeCampaignAfterDailyCap,
    };
    let mut waiting = state(pending.clone());
    assert_eq!(
        reconcile_pending(&observation(11, 100), &mut waiting, &pending),
        WbAutomationExecutionOutcome::AwaitingReadback
    );
    waiting.pending.as_mut().unwrap().reserved_at = now() - ChronoDuration::minutes(10);
    let stale = waiting.pending.clone().unwrap();
    assert_eq!(
        reconcile_pending(&observation(11, 100), &mut waiting, &stale),
        WbAutomationExecutionOutcome::IncidentLocked
    );
    assert_eq!(
        waiting.incident_class.as_deref(),
        Some("write_not_reconciled")
    );
}

#[test]
fn decisions_reserve_exact_pending_actions_or_hold() {
    let observed = observation(9, 200);
    let at = now();
    assert!(
        pending_from_decision(
            &WbAutomationAction::Hold {
                reason: WbAutomationHoldReason::NoMaterialChange
            },
            &observed,
            102,
            at
        )
        .is_none()
    );

    let change = WbAutomationBidChange {
        nm_id: 1,
        from_bid_kopecks: 200,
        to_bid_kopecks: 170,
        reason: WbAutomationBidReason::TargetDrrExceeded,
    };
    assert!(matches!(
        pending_from_decision(
            &WbAutomationAction::ChangeBids {
                changes: vec![change.clone()]
            },
            &observed,
            102,
            at
        )
        .unwrap()
        .kind,
        PendingActionKind::ChangeBids { .. }
    ));
    assert!(
        pending_from_decision(
            &WbAutomationAction::ChangeBids {
                changes: vec![change.clone(), change],
            },
            &observed,
            102,
            at,
        )
        .is_none(),
        "the executor independently refuses multi-SKU decisions"
    );
    // Defence in depth. The decision engine no longer emits a stop for a
    // SKU already at the floor, so this guard is unreachable through
    // `run_once`; it stays because reserving a write that changes nothing
    // would burn an action from the daily quota for no effect.
    assert!(
        pending_from_decision(
            &WbAutomationAction::DisableSku {
                nm_id: 1,
                reason: WbAutomationDisableReason::LowStock,
            },
            &observation(9, 102),
            102,
            at,
        )
        .is_none(),
        "a stop on an already floored SKU reserves no write"
    );

    for (reason, expected) in [
        (
            WbAutomationDisableReason::LowStock,
            WbAutomationBidReason::LowStockGuard,
        ),
        (
            WbAutomationDisableReason::NoOrdersHardStop,
            WbAutomationBidReason::NoOrdersHardStop,
        ),
        (
            WbAutomationDisableReason::HardDrrExceeded,
            WbAutomationBidReason::HardDrrExceeded,
        ),
    ] {
        let pending = pending_from_decision(
            &WbAutomationAction::DisableSku { nm_id: 1, reason },
            &observed,
            102,
            at,
        )
        .unwrap();
        assert!(matches!(
            pending.kind,
            PendingActionKind::ChangeBids { ref changes }
                if changes[0].reason == expected && changes[0].to_bid_kopecks == 102
        ));
    }
    let mut dynamic_floor = observation(9, 200);
    dynamic_floor.skus[0].minimum_bid_kopecks = 180;
    let pending = pending_from_decision(
        &WbAutomationAction::DisableSku {
            nm_id: 1,
            reason: WbAutomationDisableReason::LowStock,
        },
        &dynamic_floor,
        102,
        at,
    )
    .unwrap();
    assert!(matches!(
        pending.kind,
        PendingActionKind::ChangeBids { ref changes }
            if changes[0].to_bid_kopecks == 180
    ));
    dynamic_floor.skus[0].current_bid_kopecks = 180;
    assert!(
        pending_from_decision(
            &WbAutomationAction::DisableSku {
                nm_id: 1,
                reason: WbAutomationDisableReason::LowStock,
            },
            &dynamic_floor,
            102,
            at,
        )
        .is_none()
    );
    assert!(
        pending_from_decision(
            &WbAutomationAction::DisableSku {
                nm_id: 1,
                reason: WbAutomationDisableReason::LowStock
            },
            &observation(9, 102),
            102,
            at
        )
        .is_none()
    );
    assert!(
        pending_from_decision(
            &WbAutomationAction::DisableSku {
                nm_id: 2,
                reason: WbAutomationDisableReason::LowStock
            },
            &observed,
            102,
            at
        )
        .is_none()
    );
    assert!(matches!(
        pending_from_decision(
            &WbAutomationAction::PauseCampaignForDailyCap,
            &observed,
            102,
            at
        )
        .unwrap()
        .kind,
        PendingActionKind::PauseCampaignForDailyCap
    ));
    assert!(matches!(
        pending_from_decision(
            &WbAutomationAction::ResumeCampaignAfterDailyCap,
            &observed,
            102,
            at
        )
        .unwrap()
        .kind,
        PendingActionKind::ResumeCampaignAfterDailyCap
    ));
}

#[test]
fn resume_readback_clears_daily_pause_and_missing_sku_is_not_visible() {
    let pending = PendingAction {
        reserved_at: now() - ChronoDuration::minutes(10),
        kind: PendingActionKind::ResumeCampaignAfterDailyCap,
    };
    let mut resumed = state(pending.clone());
    resumed.paused_for_daily_cap_on = Some(now().date_naive());
    assert_eq!(
        reconcile_pending(&observation(9, 100), &mut resumed, &pending),
        WbAutomationExecutionOutcome::Reconciled
    );
    assert!(resumed.paused_for_daily_cap_on.is_none());
    assert!(!bid_change_is_visible(
        &observation(9, 100),
        &WbAutomationBidChange {
            nm_id: 2,
            from_bid_kopecks: 100,
            to_bid_kopecks: 115,
            reason: WbAutomationBidReason::LowExposureExploration,
        }
    ));
}
