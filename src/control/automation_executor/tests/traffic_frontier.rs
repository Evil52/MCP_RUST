use super::*;

#[test]
fn traffic_frontier_bootstraps_to_the_reviewed_entry_bid() {
    let (policy, snapshot) = traffic_frontier_snapshot();
    let decision = traffic_frontier_pacing_decision(&policy, &snapshot, None)
        .unwrap()
        .expect("under-paced traffic enters the reviewed frontier");
    assert!(matches!(
        decision.action,
        WbAutomationAction::ChangeBids { ref changes }
            if changes == &[WbAutomationBidChange {
                nm_id: 497_424_314,
                from_bid_kopecks: 117,
                to_bid_kopecks: 540,
                reason: WbAutomationBidReason::TrafficFrontierBootstrap,
            }]
    ));
}

#[test]
fn traffic_frontier_ten_uses_the_reviewed_budget_and_entry() {
    let (mut policy, snapshot) = traffic_frontier_snapshot();
    policy.traffic_frontier_bid_kopecks = Some(1_000);
    policy.daily_pause_threshold_minor = 45_000;
    policy.daily_spend_cap_minor = 50_000;
    let decision = traffic_frontier_pacing_decision(&policy, &snapshot, None)
        .unwrap()
        .expect("under-paced traffic enters the reviewed ten-ruble frontier");
    assert!(matches!(
        decision.action,
        WbAutomationAction::ChangeBids { ref changes }
            if changes == &[WbAutomationBidChange {
                nm_id: 497_424_314,
                from_bid_kopecks: 117,
                to_bid_kopecks: 1_000,
                reason: WbAutomationBidReason::TrafficFrontierBootstrap,
            }]
    ));
    assert_eq!(
        traffic_frontier_dynamic_cap(
            &policy,
            &snapshot,
            snapshot
                .observation
                .current_campaign_metrics
                .as_ref()
                .unwrap(),
        )
        .unwrap(),
        1_666
    );
}

#[test]
fn traffic_frontier_waits_for_fresh_feedback_or_the_probe_timeout() {
    let (policy, mut snapshot) = traffic_frontier_snapshot();
    snapshot.observation.last_action_at =
        Some(snapshot.observation.observed_at - ChronoDuration::minutes(10));
    let mut baseline = snapshot.clone();
    baseline.observation.observed_at -= ChronoDuration::minutes(10);
    let held = traffic_frontier_pacing_decision(&policy, &snapshot, Some(&baseline))
        .unwrap()
        .expect("unchanged counters produce an explicit feedback hold");
    assert_eq!(
        held.action,
        WbAutomationAction::Hold {
            reason: WbAutomationHoldReason::TrafficFeedbackPending,
        }
    );

    snapshot
        .observation
        .current_campaign_metrics
        .as_mut()
        .unwrap()
        .impressions += 1;
    let fresh = traffic_frontier_pacing_decision(&policy, &snapshot, Some(&baseline))
        .unwrap()
        .expect("fresh delivery feedback permits the next bounded action");
    assert!(matches!(
        fresh.action,
        WbAutomationAction::ChangeBids { .. }
    ));

    let (_, mut timed_out) = traffic_frontier_snapshot();
    timed_out.observation.last_action_at =
        Some(timed_out.observation.observed_at - ChronoDuration::minutes(31));
    assert!(matches!(
        traffic_frontier_pacing_decision(&policy, &timed_out, Some(&baseline))
            .unwrap()
            .expect("probe timeout permits another observation-driven step")
            .action,
        WbAutomationAction::ChangeBids { .. }
    ));
}

#[test]
fn traffic_frontier_v3_never_lets_timeout_replace_the_minimum_sample() {
    let (policy, mut snapshot) = traffic_frontier_v3_snapshot();
    snapshot.observation.last_action_at =
        Some(snapshot.observation.observed_at - ChronoDuration::hours(2));
    let mut baseline = traffic_frontier_v3_baseline(&snapshot);
    snapshot.observation.current_campaign_metrics = Some(WbAutomationCampaignMetrics {
        impressions: 299,
        clicks: 11,
        spend_minor: 900,
        attributed_orders: 1,
        attributed_revenue_minor: 100_000,
    });
    baseline.observation.current_campaign_metrics = Some(WbAutomationCampaignMetrics {
        impressions: 100,
        clicks: 2,
        spend_minor: 0,
        attributed_orders: 0,
        attributed_revenue_minor: 0,
    });

    let decision = traffic_frontier_pacing_decision(&policy, &snapshot, Some(&baseline))
        .unwrap()
        .expect("v3 records an explicit sample hold");
    assert_eq!(
        decision.action,
        WbAutomationAction::Hold {
            reason: WbAutomationHoldReason::TrafficFeedbackPending,
        }
    );
}

#[test]
fn traffic_frontier_v4_bootstraps_zero_cost_traffic_before_the_full_sample() {
    let (policy, snapshot) = traffic_frontier_v4_snapshot();
    let decision = traffic_frontier_pacing_decision(&policy, &snapshot, None)
        .unwrap()
        .expect("zero-cost CPC delivery permits one bounded frontier probe");
    assert!(matches!(
        decision.action,
        WbAutomationAction::ChangeBids { ref changes }
            if changes == &[WbAutomationBidChange {
                nm_id: 449_627_015,
                from_bid_kopecks: 500,
                to_bid_kopecks: 700,
                reason: WbAutomationBidReason::TrafficFrontierBootstrap,
            }]
    ));
}

#[test]
fn traffic_frontier_v4_waits_for_cooldown_and_never_probes_paid_feedback() {
    let (policy, mut snapshot) = traffic_frontier_v4_snapshot();
    snapshot.observation.last_action_at =
        Some(snapshot.observation.observed_at - ChronoDuration::minutes(10));
    let baseline = snapshot.clone();
    let held = traffic_frontier_pacing_decision(&policy, &snapshot, Some(&baseline))
        .unwrap()
        .expect("an early zero-cost probe remains held by feedback timeout");
    assert_eq!(
        held.action,
        WbAutomationAction::Hold {
            reason: WbAutomationHoldReason::TrafficFeedbackPending,
        }
    );

    snapshot.observation.last_action_at =
        Some(snapshot.observation.observed_at - ChronoDuration::minutes(31));
    snapshot
        .observation
        .current_campaign_metrics
        .as_mut()
        .unwrap()
        .clicks = 1;
    snapshot
        .observation
        .current_campaign_metrics
        .as_mut()
        .unwrap()
        .spend_minor = 500;
    let paid = traffic_frontier_pacing_decision(&policy, &snapshot, Some(&baseline))
        .unwrap()
        .expect("paid feedback below the sample fails closed");
    assert_eq!(
        paid.action,
        WbAutomationAction::Hold {
            reason: WbAutomationHoldReason::TrafficFeedbackPending,
        }
    );
}

#[test]
fn explicit_quota_override_preserves_v3_feedback_and_cooldown_guards() {
    let (policy, mut snapshot) = traffic_frontier_v3_snapshot();
    let baseline = traffic_frontier_v3_baseline(&snapshot);
    snapshot.observation.actions_today = policy.max_actions_per_day;
    snapshot.observation.last_action_at =
        Some(snapshot.observation.observed_at - ChronoDuration::minutes(31));
    snapshot.decision.action = WbAutomationAction::Hold {
        reason: WbAutomationHoldReason::ActionQuotaExhausted,
    };

    assert!(matches!(
        explicit_quota_override_decision(&policy, &snapshot, Some(&baseline))
            .unwrap()
            .expect("one audited override reuses the v3 marginal decision")
            .action,
        WbAutomationAction::ChangeBids { ref changes }
            if changes.len() == 1
                && changes[0].reason == WbAutomationBidReason::TrafficFrontierBootstrap
    ));

    let mut cooling_down = snapshot.clone();
    cooling_down.observation.last_action_at =
        Some(cooling_down.observation.observed_at - ChronoDuration::minutes(1));
    assert!(explicit_quota_override_decision(&policy, &cooling_down, Some(&baseline)).is_err());

    let mut not_exhausted = snapshot.clone();
    not_exhausted.observation.actions_today = policy.max_actions_per_day - 1;
    assert!(explicit_quota_override_decision(&policy, &not_exhausted, Some(&baseline)).is_err());

    let mut wrong_hold = snapshot.clone();
    wrong_hold.decision.action = WbAutomationAction::Hold {
        reason: WbAutomationHoldReason::AttributionIncomplete,
    };
    assert!(explicit_quota_override_decision(&policy, &wrong_hold, Some(&baseline)).is_err());

    let mut not_v3 = policy.clone();
    not_v3.autonomous_pacing = WbAutomationPacingMode::TrafficFrontierV2;
    assert!(explicit_quota_override_decision(&not_v3, &snapshot, Some(&baseline)).is_err());

    let mut target_reached = snapshot;
    target_reached.observation.current_campaign_metrics = Some(WbAutomationCampaignMetrics {
        impressions: 1_500,
        clicks: 20,
        spend_minor: 2_000,
        attributed_orders: policy.target_orders_per_day,
        attributed_revenue_minor: 200_000,
    });
    assert_eq!(
        explicit_quota_override_decision(&policy, &target_reached, Some(&baseline)).unwrap(),
        None
    );
}

#[test]
fn traffic_frontier_v3_holds_an_impression_sample_without_orders() {
    let (policy, mut snapshot) = traffic_frontier_v3_snapshot();
    let baseline = traffic_frontier_v3_baseline(&snapshot);
    snapshot.observation.current_campaign_metrics = Some(WbAutomationCampaignMetrics {
        impressions: 300,
        clicks: 8,
        spend_minor: 1_000,
        attributed_orders: 0,
        attributed_revenue_minor: 0,
    });

    assert_eq!(
        traffic_frontier_pacing_decision(&policy, &snapshot, Some(&baseline))
            .unwrap()
            .unwrap()
            .action,
        WbAutomationAction::Hold {
            reason: WbAutomationHoldReason::TrafficFeedbackPending,
        }
    );
}

#[test]
fn traffic_frontier_v3_reduces_on_marginal_clicks_without_orders() {
    let (policy, mut snapshot) = traffic_frontier_v3_snapshot();
    for sku in &mut snapshot.observation.skus {
        sku.current_bid_kopecks = 1_000;
    }
    let mut baseline = traffic_frontier_v3_baseline(&snapshot);
    baseline.observation.current_campaign_metrics = Some(WbAutomationCampaignMetrics {
        impressions: 100,
        clicks: 2,
        spend_minor: 1_000,
        attributed_orders: 1,
        attributed_revenue_minor: 100_000,
    });
    snapshot.observation.current_campaign_metrics = Some(WbAutomationCampaignMetrics {
        impressions: 220,
        clicks: 12,
        spend_minor: 3_000,
        attributed_orders: 1,
        attributed_revenue_minor: 100_000,
    });

    assert!(matches!(
        traffic_frontier_pacing_decision(&policy, &snapshot, Some(&baseline))
            .unwrap()
            .expect("ten marginal clicks without an order reduce one bid")
            .action,
        WbAutomationAction::ChangeBids { ref changes }
            if changes.len() == 1
                && changes[0].reason == WbAutomationBidReason::NoOrdersAfterClicks
    ));
}

#[test]
fn traffic_frontier_v3_uses_marginal_drr_and_fails_closed_on_regression() {
    let (policy, mut snapshot) = traffic_frontier_v3_snapshot();
    for sku in &mut snapshot.observation.skus {
        sku.current_bid_kopecks = 1_000;
    }
    let mut baseline = traffic_frontier_v3_baseline(&snapshot);
    baseline.observation.current_campaign_metrics = Some(WbAutomationCampaignMetrics {
        impressions: 1_000,
        clicks: 40,
        spend_minor: 10_000,
        attributed_orders: 4,
        attributed_revenue_minor: 200_000,
    });
    snapshot.observation.current_campaign_metrics = Some(WbAutomationCampaignMetrics {
        impressions: 1_200,
        clicks: 50,
        spend_minor: 30_000,
        attributed_orders: 5,
        attributed_revenue_minor: 250_000,
    });
    assert!(matches!(
        traffic_frontier_pacing_decision(&policy, &snapshot, Some(&baseline))
            .unwrap()
            .expect("forty-percent marginal DRR reduces one bid")
            .action,
        WbAutomationAction::ChangeBids { ref changes }
            if changes[0].reason == WbAutomationBidReason::HardDrrExceeded
    ));

    snapshot
        .observation
        .current_campaign_metrics
        .as_mut()
        .unwrap()
        .impressions = 999;
    assert!(matches!(
        traffic_frontier_pacing_decision(&policy, &snapshot, Some(&baseline))
            .unwrap()
            .expect("regressed counters hold fail closed")
            .action,
        WbAutomationAction::Hold {
            reason: WbAutomationHoldReason::TrafficFeedbackPending
        }
    ));
}

#[test]
fn traffic_frontier_retreats_on_bad_economics_or_fast_spend() {
    let (policy, mut expensive) = traffic_frontier_snapshot();
    for sku in &mut expensive.observation.skus {
        sku.current_bid_kopecks = 540;
    }
    expensive.observation.current_campaign_metrics = Some(WbAutomationCampaignMetrics {
        impressions: 1_000,
        clicks: 30,
        spend_minor: 3_000,
        attributed_orders: 1,
        attributed_revenue_minor: 10_000,
    });
    let decision = traffic_frontier_pacing_decision(&policy, &expensive, None)
        .unwrap()
        .expect("target DRR breach retreats from the frontier");
    assert!(matches!(
        decision.action,
        WbAutomationAction::ChangeBids { ref changes }
            if changes[0].to_bid_kopecks == 513
                && changes[0].reason == WbAutomationBidReason::HardDrrExceeded
    ));

    let (_, mut over_pace) = traffic_frontier_snapshot();
    for sku in &mut over_pace.observation.skus {
        sku.current_bid_kopecks = 540;
    }
    over_pace.observation.current_campaign_metrics = Some(WbAutomationCampaignMetrics {
        impressions: 1_000,
        clicks: 10,
        spend_minor: 24_000,
        attributed_orders: 2,
        attributed_revenue_minor: 200_000,
    });
    assert!(matches!(
        traffic_frontier_pacing_decision(&policy, &over_pace, None)
            .unwrap()
            .expect("spend above its time curve reduces the highest bid")
            .action,
        WbAutomationAction::ChangeBids { ref changes }
            if changes[0].reason
                == WbAutomationBidReason::TrafficFrontierRetentionDecrease
    ));
}

#[test]
fn traffic_frontier_caps_exploration_and_requires_current_metrics() {
    let (policy, mut snapshot) = traffic_frontier_snapshot();
    for sku in &mut snapshot.observation.skus {
        sku.current_bid_kopecks = 990;
    }
    let decision = traffic_frontier_pacing_decision(&policy, &snapshot, None)
        .unwrap()
        .expect("exploration cap still permits one five-percent step");
    assert!(matches!(
        decision.action,
        WbAutomationAction::ChangeBids { ref changes }
            if changes[0].to_bid_kopecks == 1_000
    ));

    snapshot.observation.current_campaign_metrics = None;
    assert_eq!(
        traffic_frontier_pacing_decision(&policy, &snapshot, None)
            .unwrap()
            .unwrap()
            .action,
        WbAutomationAction::Hold {
            reason: WbAutomationHoldReason::TrafficFeedbackPending,
        }
    );
}

#[test]
fn traffic_frontier_covers_feedback_pacing_and_fail_closed_edges() {
    let (policy, snapshot) = traffic_frontier_snapshot();

    let mut stronger_guard = snapshot.clone();
    stronger_guard.decision.action = WbAutomationAction::Hold {
        reason: WbAutomationHoldReason::CooldownActive,
    };
    assert_eq!(
        traffic_frontier_pacing_decision(&policy, &stronger_guard, None).unwrap(),
        None
    );

    let mut no_orders = snapshot.clone();
    no_orders.observation.current_campaign_metrics = Some(WbAutomationCampaignMetrics {
        impressions: 100,
        clicks: 30,
        spend_minor: 3_000,
        attributed_orders: 0,
        attributed_revenue_minor: 0,
    });
    assert!(matches!(
        traffic_frontier_pacing_decision(&policy, &no_orders, None)
            .unwrap()
            .expect("mature no-order traffic retreats")
            .action,
        WbAutomationAction::ChangeBids { ref changes }
            if changes[0].reason == WbAutomationBidReason::NoOrdersAfterClicks
    ));

    let mut target_drr = snapshot.clone();
    target_drr.observation.current_campaign_metrics = Some(WbAutomationCampaignMetrics {
        impressions: 100,
        clicks: 10,
        spend_minor: 2_000,
        attributed_orders: 1,
        attributed_revenue_minor: 10_000,
    });
    assert!(matches!(
        traffic_frontier_pacing_decision(&policy, &target_drr, None)
            .unwrap()
            .expect("target DRR breach retreats")
            .action,
        WbAutomationAction::ChangeBids { ref changes }
            if changes[0].reason == WbAutomationBidReason::TargetDrrExceeded
    ));

    let mut on_pace = snapshot.clone();
    on_pace.observation.current_campaign_metrics = Some(WbAutomationCampaignMetrics {
        impressions: 5_000,
        clicks: 10,
        spend_minor: 13_000,
        attributed_orders: 2,
        attributed_revenue_minor: 100_000,
    });
    assert_eq!(
        traffic_frontier_pacing_decision(&policy, &on_pace, None).unwrap(),
        None
    );

    let mut exhausted_headroom = snapshot.clone();
    exhausted_headroom.observation.daily_spend_minor = 24_800;
    assert_eq!(
        traffic_frontier_pacing_decision(&policy, &exhausted_headroom, None).unwrap(),
        None
    );

    let mut no_candidate = snapshot.clone();
    for sku in &mut no_candidate.observation.skus {
        sku.sellable_stock = policy.min_sellable_stock;
    }
    assert_eq!(
        traffic_frontier_pacing_decision(&policy, &no_candidate, None).unwrap(),
        None
    );

    let mut ordered = snapshot.clone();
    ordered.observation.current_campaign_metrics = Some(WbAutomationCampaignMetrics {
        impressions: 79,
        clicks: 2,
        spend_minor: 234,
        attributed_orders: 1,
        attributed_revenue_minor: 10_000,
    });
    assert!(matches!(
        traffic_frontier_pacing_decision(&policy, &ordered, None)
            .unwrap()
            .expect("ordered traffic uses the target-DRR CPC cap")
            .action,
        WbAutomationAction::ChangeBids { .. }
    ));

    let mut feedback = snapshot.clone();
    feedback.observation.last_action_at =
        Some(feedback.observation.observed_at - ChronoDuration::minutes(10));
    assert!(
        !traffic_frontier_v2_feedback_is_actionable(
            &policy,
            &feedback,
            feedback
                .observation
                .current_campaign_metrics
                .as_ref()
                .unwrap(),
            None,
        )
        .unwrap()
    );

    let mut previous_day = feedback.clone();
    previous_day.observation.observed_at -= ChronoDuration::days(1);
    assert!(
        traffic_frontier_v2_feedback_is_actionable(
            &policy,
            &feedback,
            feedback
                .observation
                .current_campaign_metrics
                .as_ref()
                .unwrap(),
            Some(&previous_day),
        )
        .unwrap()
    );

    let mut missing_baseline = feedback.clone();
    missing_baseline.observation.current_campaign_metrics = None;
    assert!(
        !traffic_frontier_v2_feedback_is_actionable(
            &policy,
            &feedback,
            feedback
                .observation
                .current_campaign_metrics
                .as_ref()
                .unwrap(),
            Some(&missing_baseline),
        )
        .unwrap()
    );

    let mut regressed = feedback.clone();
    regressed
        .observation
        .current_campaign_metrics
        .as_mut()
        .unwrap()
        .impressions += 1;
    assert!(
        !traffic_frontier_v2_feedback_is_actionable(
            &policy,
            &feedback,
            feedback
                .observation
                .current_campaign_metrics
                .as_ref()
                .unwrap(),
            Some(&regressed),
        )
        .unwrap()
    );

    let mut missing_timeout = policy.clone();
    missing_timeout.traffic_frontier_feedback_timeout_seconds = None;
    assert!(
        traffic_frontier_v2_feedback_is_actionable(
            &missing_timeout,
            &feedback,
            feedback
                .observation
                .current_campaign_metrics
                .as_ref()
                .unwrap(),
            None,
        )
        .is_err()
    );
    assert!(traffic_frontier_pacing_decision(&missing_timeout, &feedback, None).is_err());

    let mut missing_frontier = policy.clone();
    missing_frontier.traffic_frontier_bid_kopecks = None;
    assert!(traffic_frontier_pacing_decision(&missing_frontier, &snapshot, None).is_err());

    let mut invalid_exploration = policy;
    invalid_exploration.no_order_reduce_clicks = 0;
    assert!(
        traffic_frontier_dynamic_cap(
            &invalid_exploration,
            &snapshot,
            snapshot
                .observation
                .current_campaign_metrics
                .as_ref()
                .unwrap(),
        )
        .is_err()
    );
    assert!(
        campaign_drr_basis_points(&WbAutomationCampaignMetrics {
            impressions: u64::MAX,
            clicks: u64::MAX,
            spend_minor: u64::MAX,
            attributed_orders: 1,
            attributed_revenue_minor: 1,
        })
        .is_err()
    );
}
