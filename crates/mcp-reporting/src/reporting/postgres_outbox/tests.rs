use chrono::{TimeZone, Utc};

use std::collections::BTreeSet;

use super::{
    COLLECTION_COMPLETION_WINDOW, Duration, GENERATION_RETRY_BASE_SECONDS,
    GENERATION_SOURCE_SETTLE_DELAY, GenerationStatus, PostgresOutboxError, exactly_one,
    parse_generation_status, parse_kind, permanent_error_text, transient_error_text,
    validate_attempt_times, validate_mail_activation_state,
};
use crate::reporting::{
    ReportKind, due_deliveries,
    outbox::{DeliveryErrorClass, DeliveryRecord},
};

/// Wall-clock cost of spending the whole generation retry budget.
///
/// `generatable_batches` keeps a batch only while it has fewer than five
/// recorded failures, and every failure schedules the next attempt one
/// doubling further out, so 60 s, 120 s, 240 s and 480 s separate the first
/// attempt from the last one the budget allows.
fn exhausted_generation_ladder() -> Duration {
    assert!(
        (GENERATION_RETRY_BASE_SECONDS - 60.0).abs() < f64::EPSILON,
        "the ladder below is written out for the shipped 60-second base delay"
    );
    Duration::seconds(60 + 120 + 240 + 480)
}

#[test]
fn database_text_mappings_and_row_counts_fail_closed() {
    assert_eq!(parse_kind("morning").unwrap(), ReportKind::Morning);
    assert_eq!(parse_kind("evening").unwrap(), ReportKind::Evening);
    assert_eq!(parse_kind("unknown"), Err(PostgresOutboxError::Unavailable));
    for (value, expected) in [
        ("planned", GenerationStatus::Planned),
        ("generating", GenerationStatus::Generating),
        ("ready", GenerationStatus::Ready),
    ] {
        assert_eq!(parse_generation_status(value), Ok(expected));
    }
    assert_eq!(
        parse_generation_status("sent"),
        Err(PostgresOutboxError::Unavailable)
    );
    assert_eq!(exactly_one(1), Ok(()));
    for changed in [0, 2] {
        assert_eq!(exactly_one(changed), Err(PostgresOutboxError::Conflict));
    }
    for (class, expected) in [
        (DeliveryErrorClass::RateLimited, "rate_limited"),
        (
            DeliveryErrorClass::ProviderUnavailable,
            "provider_unavailable",
        ),
        (DeliveryErrorClass::Transport, "transport"),
    ] {
        assert_eq!(transient_error_text(class).unwrap(), expected);
    }
    for class in [
        DeliveryErrorClass::Authentication,
        DeliveryErrorClass::InvalidRecipient,
        DeliveryErrorClass::InvalidArtifact,
        DeliveryErrorClass::InvalidRouting,
        DeliveryErrorClass::ProviderRejected,
    ] {
        assert_eq!(
            transient_error_text(class),
            Err(PostgresOutboxError::InvalidDelivery)
        );
    }
    for (class, expected) in [
        (DeliveryErrorClass::Authentication, "authentication"),
        (DeliveryErrorClass::InvalidRecipient, "invalid_recipient"),
        (DeliveryErrorClass::InvalidArtifact, "invalid_artifact"),
        (DeliveryErrorClass::InvalidRouting, "invalid_routing"),
        (DeliveryErrorClass::ProviderRejected, "provider_rejected"),
    ] {
        assert_eq!(permanent_error_text(class).unwrap(), expected);
    }
    for class in [
        DeliveryErrorClass::RateLimited,
        DeliveryErrorClass::ProviderUnavailable,
        DeliveryErrorClass::Transport,
    ] {
        assert_eq!(
            permanent_error_text(class),
            Err(PostgresOutboxError::InvalidDelivery)
        );
    }
    let start = Utc.with_ymd_and_hms(2026, 8, 16, 3, 0, 0).unwrap();
    assert_eq!(validate_attempt_times(start, start), Ok(()));
    assert_eq!(
        validate_attempt_times(start, start - chrono::Duration::seconds(1)),
        Err(PostgresOutboxError::InvalidDelivery)
    );
}

#[test]
fn mail_activation_requires_recent_unambiguous_canary_proof() {
    let now = chrono::DateTime::parse_from_rfc3339("2026-08-19T12:00:00Z")
        .unwrap()
        .with_timezone(&Utc);
    assert_eq!(
        validate_mail_activation_state(1, Some(now), now),
        Err(PostgresOutboxError::AmbiguousDelivery)
    );
    assert_eq!(
        validate_mail_activation_state(0, None, now),
        Err(PostgresOutboxError::CanaryMissing)
    );
    assert_eq!(
        validate_mail_activation_state(0, Some(now - chrono::Duration::hours(25)), now),
        Err(PostgresOutboxError::CanaryMissing)
    );
    assert_eq!(
        validate_mail_activation_state(0, Some(now + chrono::Duration::seconds(1)), now),
        Err(PostgresOutboxError::CanaryMissing)
    );
    assert_eq!(
        validate_mail_activation_state(0, Some(now), chrono::DateTime::<Utc>::MIN_UTC),
        Err(PostgresOutboxError::InvalidDelivery)
    );
    assert_eq!(
        validate_mail_activation_state(0, Some(now), now)
            .unwrap()
            .canary_sent_at,
        now
    );
}

#[test]
fn generation_waits_for_exactly_the_collector_completion_window() {
    // Two modules encode one invariant: the collector may publish into a
    // cutoff for the whole completion window, and generation must not read
    // that cutoff until it closes. Binding the constants here makes
    // widening one of them a test failure rather than a silent source of
    // half-published reports.
    assert_eq!(GENERATION_SOURCE_SETTLE_DELAY, COLLECTION_COMPLETION_WINDOW);
}

#[test]
fn the_settle_delay_leaves_the_whole_retry_budget_inside_every_deadline() {
    let ladder = exhausted_generation_ladder();
    let sent = BTreeSet::new();
    // 03:00 UTC is the 08:00 EKB morning boundary. 12:00 UTC is the 17:00
    // EKB evening boundary, where empty coverage also queues the recovered
    // morning occurrence: scheduled at the evening boundary, inheriting the
    // evening deadline. Together they are every shape `due_deliveries` can
    // produce, and the recovered one is what would break first if either
    // window grew.
    for (hour, expected) in [
        (3_u32, vec![ReportKind::Morning]),
        (12, vec![ReportKind::Morning, ReportKind::Evening]),
    ] {
        let now = Utc.with_ymd_and_hms(2026, 8, 16, hour, 0, 0).unwrap();
        let deliveries = due_deliveries(now, "pilot_owner", 1, &sent).unwrap();
        assert_eq!(
            deliveries
                .iter()
                .map(|delivery| delivery.covered_keys[0].kind)
                .collect::<Vec<_>>(),
            expected
        );
        for delivery in deliveries {
            let scheduled_for = delivery.scheduled_for;
            let kind = delivery.covered_keys[0].kind;
            let deadline = DeliveryRecord::planned(delivery)
                .unwrap()
                .deadline_at()
                .unwrap();
            let first_attempt = scheduled_for + GENERATION_SOURCE_SETTLE_DELAY;
            assert!(
                first_attempt < deadline,
                "{kind:?} scheduled at {scheduled_for} cannot become generatable \
                 before its {deadline} deadline"
            );
            assert!(
                first_attempt + ladder < deadline,
                "{kind:?} scheduled at {scheduled_for} cannot spend its generation \
                 retry budget before its {deadline} deadline"
            );
        }
    }
}
