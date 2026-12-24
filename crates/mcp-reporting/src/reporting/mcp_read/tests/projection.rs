use super::*;

#[test]
fn history_range_uses_exact_yekaterinburg_day_boundaries() {
    let from = NaiveDate::from_ymd_opt(2026, 8, 20).unwrap();
    let to = NaiveDate::from_ymd_opt(2026, 8, 22).unwrap();
    let range = history_range(Some(from), Some(to)).unwrap();
    assert_eq!(range.from, from);
    assert_eq!(range.to, to);
    assert_eq!(
        range.utc_start,
        Utc.with_ymd_and_hms(2026, 8, 19, 19, 0, 0).unwrap()
    );
    assert_eq!(
        range.utc_end,
        Utc.with_ymd_and_hms(2026, 8, 22, 19, 0, 0).unwrap()
    );
    assert!(matches!(
        history_range(Some(to), Some(from)),
        Err(ReportingReadError::InvalidRequest)
    ));
    assert!(matches!(
        history_range(
            Some(NaiveDate::from_ymd_opt(2025, 1, 1).unwrap()),
            Some(NaiveDate::from_ymd_opt(2026, 1, 2).unwrap())
        ),
        Err(ReportingReadError::InvalidRequest)
    ));
    assert!(matches!(
        history_range(Some(NaiveDate::MAX), Some(NaiveDate::MAX)),
        Err(ReportingReadError::InvalidRequest)
    ));
    let defaults = history_range(None, None).unwrap();
    assert_eq!(
        defaults.to.signed_duration_since(defaults.from).num_days(),
        29
    );
}

#[test]
fn only_the_restricted_tcp_reader_configuration_is_accepted() {
    let valid: Config = "postgresql://position_reader:secret@127.0.0.1/ofk"
        .parse()
        .unwrap();
    assert_eq!(validate_reader_database(&valid), Ok(()));

    for invalid in [
        "postgresql://report_worker:secret@127.0.0.1/ofk",
        "postgresql://position_reader@127.0.0.1/ofk",
        "host=/tmp user=position_reader password=secret dbname=ofk",
    ] {
        let config: Config = invalid.parse().unwrap();
        assert_eq!(
            validate_reader_database(&config),
            Err(ReportingReadError::InvalidRequest)
        );
    }
}

#[test]
fn ready_report_dto_cannot_serialize_routing_or_provider_secrets() {
    let report = ReadyReportsResult {
        reports: vec![ReadyReportItem {
            batch_id: "rb_0000000000000001".to_owned(),
            report_version: 1,
            local_date: "2026-08-20".to_owned(),
            kind: ReadyReportKind::Morning,
            state: ReadyReportState::Ready,
            artifact_ready: true,
            sent: false,
            delayed: false,
            scheduled_for: "2026-08-20T03:00:00.000000Z".to_owned(),
            deadline_at: "2026-08-20T09:00:00.000000Z".to_owned(),
            state_changed_at: "2026-08-20T03:00:01.000000Z".to_owned(),
            sent_at: None,
        }],
    };
    let json = serde_json::to_string(&report).unwrap();
    for forbidden in [
        "recipient",
        "email",
        "provider",
        "object_path",
        "hash",
        "error",
    ] {
        assert!(!json.contains(forbidden));
    }
}

#[test]
fn ready_report_schedule_accepts_normal_and_recovered_morning_windows() {
    let date = NaiveDate::from_ymd_opt(2026, 8, 20).unwrap();
    let utc = |hour| Utc.with_ymd_and_hms(2026, 8, 20, hour, 0, 0).unwrap();

    assert!(report_schedule_matches(
        date,
        ReadyReportKind::Morning,
        utc(3),
        utc(9)
    ));
    assert!(report_schedule_matches(
        date,
        ReadyReportKind::Morning,
        utc(12),
        utc(18)
    ));
    assert!(report_schedule_matches(
        date,
        ReadyReportKind::Evening,
        utc(12),
        utc(18)
    ));
    assert!(!report_schedule_matches(
        date,
        ReadyReportKind::Evening,
        utc(3),
        utc(9)
    ));
}

fn descriptor(
    account: &AccountScope,
    snapshot_id: i64,
    source: SnapshotSource,
    status: SnapshotStatus,
    age: Duration,
) -> SnapshotDescriptor {
    let cutoff = Utc.with_ymd_and_hms(2026, 8, 20, 3, 0, 0).unwrap();
    let source_as_of = cutoff - age;
    let (period_start, period_end) = if matches!(
        source,
        SnapshotSource::Sales | SnapshotSource::Advertising | SnapshotSource::Finance
    ) {
        (cutoff - Duration::days(1), cutoff)
    } else {
        (source_as_of, source_as_of)
    };
    SnapshotDescriptor::new(
        snapshot_id,
        account.account_id().to_owned(),
        account.marketplace(),
        source,
        cutoff,
        source_as_of,
        period_start,
        period_end,
        1,
        status == SnapshotStatus::Succeeded,
        status,
    )
    .unwrap()
}

#[test]
fn pure_contract_parsers_reject_unknown_or_impossible_values() {
    assert_eq!(parse_marketplace("ozon"), Ok(Marketplace::Ozon));
    assert_eq!(
        parse_marketplace("wildberries"),
        Ok(Marketplace::Wildberries)
    );
    assert_eq!(
        parse_marketplace("other"),
        Err(ReportingReadError::InvalidPublishedData)
    );
    assert_eq!(marketplace_str(Marketplace::Ozon), "ozon");
    assert_eq!(marketplace_str(Marketplace::Wildberries), "wildberries");

    for (raw, source) in [
        ("sales", SnapshotSource::Sales),
        ("advertising", SnapshotSource::Advertising),
        ("finance", SnapshotSource::Finance),
        ("stocks", SnapshotSource::Stocks),
        ("prices", SnapshotSource::Prices),
    ] {
        assert_eq!(parse_source(raw), Ok(source));
    }
    assert_eq!(
        parse_source("other"),
        Err(ReportingReadError::InvalidPublishedData)
    );

    for (raw, state) in [
        ("running", CollectionState::Running),
        ("succeeded", CollectionState::Succeeded),
        ("partial", CollectionState::Partial),
        ("failed", CollectionState::Failed),
    ] {
        assert_eq!(parse_collection_status(raw), Ok(state));
    }
    assert_eq!(
        parse_collection_status("unknown"),
        Err(ReportingReadError::InvalidPublishedData)
    );
    assert_eq!(
        parse_published_collection_status("succeeded"),
        Ok(CollectionState::Succeeded)
    );
    assert_eq!(
        parse_published_collection_status("partial"),
        Ok(CollectionState::Partial)
    );
    assert_eq!(
        parse_published_collection_status("running"),
        Err(ReportingReadError::InvalidPublishedData)
    );
    assert_eq!(
        parse_published_collection_status("unknown"),
        Err(ReportingReadError::InvalidPublishedData)
    );
    assert_eq!(
        parse_snapshot_status("succeeded"),
        Ok(SnapshotStatus::Succeeded)
    );
    assert_eq!(
        parse_snapshot_status("partial"),
        Ok(SnapshotStatus::Partial)
    );
    assert_eq!(
        parse_snapshot_status("failed"),
        Err(ReportingReadError::InvalidPublishedData)
    );

    for (raw, category) in [
        ("sale", FinanceCategory::Sale),
        ("commission", FinanceCategory::Commission),
        ("acquiring", FinanceCategory::Acquiring),
        ("logistics", FinanceCategory::Logistics),
        ("storage", FinanceCategory::Storage),
        ("paid_acceptance", FinanceCategory::PaidAcceptance),
        ("compensation", FinanceCategory::Compensation),
        ("marketplace_discount", FinanceCategory::MarketplaceDiscount),
        ("advertising", FinanceCategory::Advertising),
        ("other", FinanceCategory::Other),
    ] {
        assert_eq!(parse_finance_category(raw), Ok(category));
    }
    assert_eq!(
        parse_finance_category("unknown"),
        Err(ReportingReadError::InvalidPublishedData)
    );
    assert_eq!(parse_report_kind("morning"), Ok(ReadyReportKind::Morning));
    assert_eq!(parse_report_kind("evening"), Ok(ReadyReportKind::Evening));
    assert_eq!(
        parse_report_kind("weekly"),
        Err(ReportingReadError::InvalidPublishedData)
    );
    assert_eq!(parse_report_state("ready"), Ok(ReadyReportState::Ready));
    assert_eq!(parse_report_state("sent"), Ok(ReadyReportState::Sent));
    assert_eq!(
        parse_report_state("sending"),
        Err(ReportingReadError::InvalidPublishedData)
    );
}

#[test]
fn numeric_and_identifier_contracts_are_bounded() {
    assert_eq!(nonnegative_i64(0), Ok(0));
    assert_eq!(
        nonnegative_i64(-1),
        Err(ReportingReadError::InvalidPublishedData)
    );
    assert_eq!(positive_i64(1), Ok(1));
    assert_eq!(
        positive_i64(0),
        Err(ReportingReadError::InvalidPublishedData)
    );
    assert_eq!(nonnegative_optional_i64(None), Ok(None));
    assert_eq!(nonnegative_optional_i64(Some(2)), Ok(Some(2)));
    assert_eq!(
        nonnegative_optional_i64(Some(-1)),
        Err(ReportingReadError::InvalidPublishedData)
    );
    assert_eq!(nonnegative_i32(0), Ok(0));
    assert_eq!(
        nonnegative_i32(-1),
        Err(ReportingReadError::InvalidPublishedData)
    );
    assert_eq!(positive_i32(1), Ok(1));
    assert_eq!(
        positive_i32(0),
        Err(ReportingReadError::InvalidPublishedData)
    );
    assert_eq!(nonnegative_optional_i32(None), Ok(None));
    assert_eq!(nonnegative_optional_i32(Some(2)), Ok(Some(2)));
    assert_eq!(
        nonnegative_optional_i32(Some(-1)),
        Err(ReportingReadError::InvalidPublishedData)
    );
    assert_eq!(valid_http_status(400), Ok(400));
    assert_eq!(valid_http_status(599), Ok(599));
    assert_eq!(
        valid_http_status(399),
        Err(ReportingReadError::InvalidPublishedData)
    );
    assert_eq!(
        valid_http_status(600),
        Err(ReportingReadError::InvalidPublishedData)
    );
    assert_eq!(validate_currency("RUB"), Ok(()));
    assert_eq!(
        validate_currency("USD"),
        Err(ReportingReadError::InvalidPublishedData)
    );
    assert_eq!(validate_collector_version("collector-1.2_test"), Ok(()));
    for invalid in ["", "bad/version", &"x".repeat(65)] {
        assert_eq!(
            validate_collector_version(invalid),
            Err(ReportingReadError::InvalidPublishedData)
        );
    }
    assert!(valid_error_class("http_429"));
    assert!(!valid_error_class(""));
    assert!(!valid_error_class("HTTP_429"));
    assert!(!valid_error_class("bad-class"));
    assert!(!valid_error_class(&"x".repeat(65)));
    assert!(valid_identifier("store_1-test"));
    assert!(!valid_identifier(""));
    assert!(!valid_identifier("bad/id"));
    assert!(!valid_identifier(&"x".repeat(129)));
    assert!(valid_warehouse_id("fbo.msk:1-test"));
    assert!(!valid_warehouse_id(""));
    assert!(!valid_warehouse_id("bad/id"));
    assert!(!valid_warehouse_id(&"x".repeat(129)));
    assert_eq!(validate_fact_query_size(MAX_FACT_ROWS), Ok(()));
    assert_eq!(
        validate_fact_query_size(MAX_FACT_ROWS + 1),
        Err(ReportingReadError::InvalidPublishedData)
    );
    assert_eq!(
        timestamp_string(Utc.with_ymd_and_hms(2026, 8, 20, 3, 0, 0).unwrap()),
        "2026-08-20T08:00:00.000000+05:00"
    );
}

#[test]
fn typed_collection_contracts_cover_every_lifecycle_and_checkpoint_shape() {
    let cutoff = Utc.with_ymd_and_hms(2026, 8, 20, 3, 0, 0).unwrap();
    let started_at = cutoff - Duration::minutes(2);
    let finished_at = cutoff - Duration::minutes(1);
    let base = CollectionLifecycle {
        status: CollectionState::Succeeded,
        pagination_complete: true,
        cutoff,
        source_as_of: cutoff - Duration::minutes(30),
        started_at,
        finished_at: Some(finished_at),
        error_class: None,
        http_status: None,
    };
    assert_eq!(validate_collection_lifecycle(base), Ok(()));
    assert_eq!(
        validate_collection_lifecycle(CollectionLifecycle {
            status: CollectionState::Running,
            pagination_complete: false,
            finished_at: None,
            ..base
        }),
        Ok(())
    );
    assert_eq!(
        validate_collection_lifecycle(CollectionLifecycle {
            status: CollectionState::Partial,
            pagination_complete: false,
            ..base
        }),
        Ok(())
    );
    assert_eq!(
        validate_collection_lifecycle(CollectionLifecycle {
            status: CollectionState::Failed,
            pagination_complete: false,
            error_class: Some("http_429"),
            http_status: Some(429),
            ..base
        }),
        Ok(())
    );
    for invalid in [
        CollectionLifecycle {
            source_as_of: cutoff + Duration::hours(25),
            ..base
        },
        CollectionLifecycle {
            pagination_complete: false,
            ..base
        },
        CollectionLifecycle {
            status: CollectionState::Failed,
            error_class: Some("INVALID"),
            ..base
        },
    ] {
        assert_eq!(
            validate_collection_lifecycle(invalid),
            Err(ReportingReadError::InvalidPublishedData)
        );
    }

    let empty = PublishedCheckpointParts {
        current_cutoff: cutoff,
        cutoff: None,
        source_as_of: None,
        status: None,
        row_count: None,
    };
    assert_eq!(published_checkpoint(empty), Ok(None));
    let valid = PublishedCheckpointParts {
        current_cutoff: cutoff,
        cutoff: Some(cutoff - Duration::hours(1)),
        source_as_of: Some(cutoff - Duration::hours(2)),
        status: Some("succeeded"),
        row_count: Some(10),
    };
    assert_eq!(published_checkpoint(valid).unwrap().unwrap().row_count, 10);
    assert_eq!(
        published_checkpoint(PublishedCheckpointParts {
            cutoff: Some(cutoff + Duration::seconds(1)),
            ..valid
        }),
        Err(ReportingReadError::InvalidPublishedData)
    );
    assert_eq!(
        published_checkpoint(PublishedCheckpointParts {
            cutoff: None,
            ..valid
        }),
        Err(ReportingReadError::InvalidPublishedData)
    );
    assert_eq!(validate_runtime_contract(true), Ok(()));
    assert_eq!(
        validate_runtime_contract(false),
        Err(ReportingReadError::Unavailable)
    );
    assert_eq!(validate_descriptor_cutoff(cutoff, cutoff), Ok(()));
    assert_eq!(
        validate_descriptor_cutoff(cutoff, cutoff + Duration::seconds(1)),
        Err(ReportingReadError::InvalidPublishedData)
    );

    let account = account();
    assert_eq!(
        validate_scope(account.account_id(), Marketplace::Ozon, &account),
        Ok(())
    );
    assert_eq!(
        validate_scope("another_store", Marketplace::Ozon, &account),
        Err(ReportingReadError::InvalidPublishedData)
    );
}

#[test]
fn typed_metric_and_fact_contracts_reject_corrupt_published_rows() {
    assert_eq!(validate_expected_fact_rows(MAX_FACT_ROWS), Ok(()));
    assert_eq!(
        validate_expected_fact_rows(MAX_FACT_ROWS + 1),
        Err(ReportingReadError::InvalidRequest)
    );
    assert_eq!(metric_fact_count(SnapshotSource::Sales, 2, 3), Ok(2));
    assert_eq!(metric_fact_count(SnapshotSource::Advertising, 2, 3), Ok(3));
    for source in [
        SnapshotSource::Finance,
        SnapshotSource::Stocks,
        SnapshotSource::Prices,
    ] {
        assert_eq!(
            metric_fact_count(source, 2, 3),
            Err(ReportingReadError::InvalidPublishedData)
        );
    }
    assert_eq!(validate_snapshot_fact_count(1, 1), Ok(()));
    assert_eq!(
        validate_snapshot_fact_count(0, 1),
        Err(ReportingReadError::InvalidPublishedData)
    );

    let account = account();
    let sales = descriptor(
        &account,
        1,
        SnapshotSource::Sales,
        SnapshotStatus::Succeeded,
        Duration::minutes(30),
    );
    let advertising = descriptor(
        &account,
        2,
        SnapshotSource::Advertising,
        SnapshotStatus::Succeeded,
        Duration::minutes(30),
    );
    let duplicate_sales = descriptor(
        &account,
        3,
        SnapshotSource::Sales,
        SnapshotStatus::Succeeded,
        Duration::minutes(30),
    );
    let finance = descriptor(
        &account,
        4,
        SnapshotSource::Finance,
        SnapshotStatus::Succeeded,
        Duration::minutes(30),
    );
    let mut ids = MetricSourceIds::new();
    assert_eq!(insert_metric_source_id(&mut ids, &sales), Ok(()));
    assert_eq!(insert_metric_source_id(&mut ids, &advertising), Ok(()));
    assert_eq!(complete_metric_pair(ids[&sales.cutoff_at()]), Some((1, 2)));
    assert_eq!(
        insert_metric_source_id(&mut ids, &duplicate_sales),
        Err(ReportingReadError::InvalidPublishedData)
    );
    assert_eq!(
        insert_metric_source_id(&mut MetricSourceIds::new(), &finance),
        Err(ReportingReadError::InvalidPublishedData)
    );
    assert_eq!(complete_metric_pair((Some(1), None)), None);

    assert_eq!(validate_advertising_counts(10, 10), Ok(()));
    assert_eq!(
        validate_advertising_counts(10, 11),
        Err(ReportingReadError::InvalidPublishedData)
    );
    assert_eq!(validate_finance_identity(Some(7), 7, 2, 1), Ok(()));
    assert_eq!(validate_finance_identity(None, 0, 1, 0), Ok(()));
    for invalid in [
        validate_finance_identity(Some(0), 0, 1, 0),
        validate_finance_identity(Some(7), 8, 1, 0),
        validate_finance_identity(Some(7), 7, 1, 2),
        validate_finance_identity(Some(u64::MAX), 1, 1, 0),
    ] {
        assert_eq!(invalid, Err(ReportingReadError::InvalidPublishedData));
    }
    assert_eq!(validate_warehouse_id("fbo-msk:1"), Ok(()));
    assert_eq!(
        validate_warehouse_id("bad/warehouse"),
        Err(ReportingReadError::InvalidPublishedData)
    );
    assert_eq!(validate_price_relation(100, None), Ok(()));
    assert_eq!(validate_price_relation(100, Some(120)), Ok(()));
    assert_eq!(
        validate_price_relation(100, Some(99)),
        Err(ReportingReadError::InvalidPublishedData)
    );

    let provenance = FactProvenance {
        snapshot_id: sales.snapshot_id(),
        source: sales.source(),
        account_id: sales.account_id(),
        marketplace: sales.marketplace(),
        cutoff_at: sales.cutoff_at(),
        source_as_of: sales.source_as_of(),
        status: sales.status(),
        pagination_complete: sales.pagination_complete(),
    };
    assert_eq!(
        validate_fact_provenance(provenance, &sales, SnapshotSource::Sales),
        Ok(())
    );
    assert_eq!(
        validate_fact_provenance(
            FactProvenance {
                pagination_complete: false,
                ..provenance
            },
            &sales,
            SnapshotSource::Sales,
        ),
        Err(ReportingReadError::InvalidPublishedData)
    );
}

#[test]
fn typed_ready_report_contract_rejects_invalid_identity_timing_and_state() {
    let date = NaiveDate::from_ymd_opt(2026, 8, 20).unwrap();
    let scheduled_for = Utc.with_ymd_and_hms(2026, 8, 20, 3, 0, 0).unwrap();
    let deadline_at = Utc.with_ymd_and_hms(2026, 8, 20, 9, 0, 0).unwrap();
    let created_at = scheduled_for - Duration::minutes(1);
    let updated_at = scheduled_for + Duration::minutes(1);
    let ready = ReadyReportContract {
        local_date: date,
        kind: ReadyReportKind::Morning,
        scheduled_for,
        deadline_at,
        state: ReadyReportState::Ready,
        created_at,
        updated_at,
        sent_at: None,
    };
    assert_eq!(validate_recipient_id("manager_1"), Ok(()));
    assert_eq!(
        validate_recipient_id("manager/1"),
        Err(ReportingReadError::InvalidPublishedData)
    );
    assert_eq!(validate_ready_report_contract(ready), Ok(()));
    assert_eq!(
        validate_ready_report_contract(ReadyReportContract {
            state: ReadyReportState::Sent,
            sent_at: Some(updated_at),
            ..ready
        }),
        Ok(())
    );
    for invalid in [
        ReadyReportContract {
            updated_at: created_at - Duration::seconds(1),
            ..ready
        },
        ReadyReportContract {
            deadline_at: scheduled_for - Duration::seconds(1),
            ..ready
        },
        ReadyReportContract {
            scheduled_for: scheduled_for + Duration::minutes(1),
            ..ready
        },
        ReadyReportContract {
            sent_at: Some(updated_at),
            ..ready
        },
        ReadyReportContract {
            state: ReadyReportState::Sent,
            ..ready
        },
        ReadyReportContract {
            local_date: NaiveDate::MIN,
            ..ready
        },
    ] {
        assert_eq!(
            validate_ready_report_contract(invalid),
            Err(ReportingReadError::InvalidPublishedData)
        );
    }
}

#[test]
fn descriptor_completeness_is_account_scoped_and_duplicate_safe() {
    let account = account();
    let cutoff = Utc.with_ymd_and_hms(2026, 8, 20, 3, 0, 0).unwrap();
    let descriptors = SnapshotSource::required_for(Marketplace::Ozon)
        .iter()
        .enumerate()
        .map(|(index, source)| {
            descriptor(
                &account,
                i64::try_from(index + 1).unwrap(),
                *source,
                SnapshotStatus::Succeeded,
                Duration::minutes(30),
            )
        })
        .collect::<Vec<_>>();
    let complete = completeness_from_descriptors(&account, cutoff, &descriptors).unwrap();
    assert_eq!(complete.state, DataState::Complete);
    assert!(complete.recommendations_allowed);
    assert!(complete.sources.iter().all(|source| source.available));
    assert_eq!(
        state_for_descriptors(&account, &descriptors),
        Ok(DataState::Complete)
    );

    let partial = completeness_from_descriptors(&account, cutoff, &descriptors[..2]).unwrap();
    assert_eq!(partial.state, DataState::Partial);
    assert!(!partial.recommendations_allowed);
    assert!(partial.sources.iter().any(|source| !source.available));
    assert_eq!(
        state_for_descriptors(&account, &descriptors[..2]),
        Ok(DataState::Partial)
    );
    assert_eq!(
        state_for_descriptors(&account, &[]),
        Ok(DataState::Unavailable)
    );

    let unavailable = completeness_from_descriptors(&account, cutoff, &[]).unwrap();
    assert_eq!(unavailable.state, DataState::Unavailable);
    assert!(unavailable.cutoff_at.is_some());

    let mut duplicate = descriptors.clone();
    duplicate.push(descriptors[0].clone());
    assert_eq!(
        completeness_from_descriptors(&account, cutoff, &duplicate),
        Err(ReportingReadError::InvalidPublishedData)
    );
    assert_eq!(
        state_for_descriptors(&account, &duplicate),
        Err(ReportingReadError::InvalidPublishedData)
    );

    let other = AccountScope::new("store_2".to_owned(), Marketplace::Ozon).unwrap();
    let wrong_scope = vec![descriptor(
        &other,
        99,
        SnapshotSource::Sales,
        SnapshotStatus::Succeeded,
        Duration::minutes(30),
    )];
    assert_eq!(
        completeness_from_descriptors(&account, cutoff, &wrong_scope),
        Err(ReportingReadError::InvalidPublishedData)
    );
    assert_eq!(
        state_for_descriptors(&account, &wrong_scope),
        Err(ReportingReadError::InvalidPublishedData)
    );

    let mut degraded = descriptors;
    degraded[0] = descriptor(
        &account,
        1,
        SnapshotSource::Sales,
        SnapshotStatus::Partial,
        Duration::minutes(30),
    );
    let degraded = completeness_from_descriptors(&account, cutoff, &degraded).unwrap();
    assert_eq!(degraded.state, DataState::Partial);
    assert!(!degraded.recommendations_allowed);
    assert_eq!(
        state_from_quality(SnapshotQuality::Complete),
        DataState::Complete
    );
    for quality in [
        SnapshotQuality::Partial,
        SnapshotQuality::Stale,
        SnapshotQuality::Critical,
    ] {
        assert_eq!(state_from_quality(quality), DataState::Partial);
    }
}

#[test]
fn public_projection_conversions_cover_every_supported_variant() {
    assert_eq!(
        ReportingMarketplace::from(Marketplace::Ozon),
        ReportingMarketplace::Ozon
    );
    assert_eq!(
        ReportingMarketplace::from(Marketplace::Wildberries),
        ReportingMarketplace::Wildberries
    );
    for source in SnapshotSource::required_for(Marketplace::Ozon) {
        let _ = ReportingSource::from(*source);
    }
    assert_eq!(
        CollectionState::from(SnapshotStatus::Succeeded),
        CollectionState::Succeeded
    );
    assert_eq!(
        CollectionState::from(SnapshotStatus::Partial),
        CollectionState::Partial
    );
    for quality in [
        SnapshotQuality::Complete,
        SnapshotQuality::Partial,
        SnapshotQuality::Stale,
        SnapshotQuality::Critical,
    ] {
        let _ = DataQuality::from(quality);
    }
    let summary = calculate_kpis(
        &[SalesMetricInput {
            ordered_units: 3,
            operational_gmv_minor: 30_000,
            cancelled_units: Some(1),
            returned_units: Some(0),
        }],
        &[AdvertisingMetricInput {
            impressions: 100,
            clicks: 10,
            spend_minor: 1_000,
            attributed_orders: 2,
            attributed_revenue_minor: 10_000,
        }],
    )
    .unwrap();
    let projected = KpiValues::from(summary);
    assert_eq!(projected.ordered_units, 3);
    assert_eq!(projected.ctr_bps, Some(1_000));

    for (index, kind) in [
        ProblemKind::AdvertisedWithoutStock,
        ProblemKind::Stockout,
        ProblemKind::LowStockCover,
        ProblemKind::SpendWithoutOrders,
        ProblemKind::HighDrr,
    ]
    .into_iter()
    .enumerate()
    {
        for severity in [Severity::Yellow, Severity::Red] {
            let action = ManagerAction::from(PriorityProblem {
                account_id: "store_1".to_owned(),
                sku: u64::try_from(index + 1).unwrap(),
                kind,
                severity,
                observed: 10,
                threshold: 5,
                impact_minor: 1_000,
            });
            assert_eq!(
                action.severity,
                if severity == Severity::Yellow {
                    ActionSeverity::Yellow
                } else {
                    ActionSeverity::Red
                }
            );
        }
    }
}
