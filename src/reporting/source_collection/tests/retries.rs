use super::*;
use crate::config::{StoreCredentials, StoreId};
use crate::ozon::OzonClient;
use crate::reporting::postgres_collector::CollectionClaim;
use axum::{Router, http::StatusCode, routing::post};
use mcp_transport::test_support::Ledger;
use std::collections::BTreeMap;

async fn accrual_failure(status: StatusCode, header: &'static str, by_day: bool) -> SourceFailure {
    let fail = move || async move { (status, [("retry-after", header)], "private upstream body") };
    let types = if by_day {
        post(|| async { r#"{"accrual_types":[]}"# })
    } else {
        post(fail)
    };
    let router = Router::new()
        .route("/v1/finance/accrual/types", types)
        .route("/v1/finance/accrual/by-day", post(fail));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let origin = format!("http://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    let ledger = Arc::new(Ledger::default());
    let client = OzonClient::new_for_test(
        origin,
        std::time::Duration::from_secs(2),
        BTreeMap::from([(
            StoreId::from("accrual"),
            StoreCredentials {
                client_id: "fixture".into(),
                api_key: "fixture".into(),
            },
        )]),
    )
    .unwrap()
    .with_budget(ledger.budget());
    let source = OzonReportSource::new(
        OzonClientReportTransport::new(client, StoreId::from("accrual")).with_durable_retry(),
    );
    let date = chrono::NaiveDate::from_ymd_opt(2026, 10, 12).unwrap();
    let error = source.collect_finance_pages(date, date).await.unwrap_err();
    server.abort();
    assert!(server.await.unwrap_err().is_cancelled());
    ledger.assert_counts(if by_day { 2 } else { 1 }, 0);
    assert!(!format!("{error:?}").contains("private upstream body"));
    error.failure()
}

#[tokio::test]
async fn accrual_checkpoint_retains_the_original_vendor_delay_and_error_class() {
    for by_day in [false, true] {
        for (status, code) in [
            (StatusCode::TOO_MANY_REQUESTS, "rate_limited"),
            (StatusCode::SERVICE_UNAVAILABLE, "upstream_server_error"),
        ] {
            for (header, expected) in [
                ("15", Some(15)),
                ("60", Some(60)),
                ("86401", Some(86401)),
                ("invalid", None),
            ] {
                let failure = accrual_failure(status, header, by_day).await;
                assert_eq!(failure.code, code);
                assert_eq!(
                    failure.retry_after, expected,
                    "{status}, {header}, by_day={by_day}"
                );
            }
        }
    }
}

#[tokio::test]
#[ignore = "requires isolated position PostgreSQL"]
async fn accrual_checkpoint_stops_automatic_retries_when_503_exceeds_one_day() {
    let _database = DATABASE.lock().await;
    let fixture = Fixture::new(
        &std::env::var("POSITION_REPOSITORY_TEST_ADMIN_URL").unwrap(),
        &std::env::var("REPORT_SNAPSHOT_TEST_COLLECTOR_URL").unwrap(),
    )
    .await;
    let now = DateTime::from_timestamp_micros(Utc::now().timestamp_micros()).unwrap();
    let plan = fixture.config.collection_plan();
    fixture
        .writer
        .enqueue_source_jobs(plan, now, now - Duration::days(1), now)
        .await
        .unwrap();
    fixture.select(&plan[0].account_id, "finance", now).await;
    let claim = fixture.claim().await;
    let failure = accrual_failure(StatusCode::SERVICE_UNAVAILABLE, "86401", true).await;
    complete_quantum(&fixture.writer, &claim, Err(failure))
        .await
        .unwrap();
    let (status, code, _) = fixture.state(&claim).await;
    assert_eq!(code.as_deref(), Some("upstream_server_error"));
    assert_eq!(status, "failed");
}

fn retry_claim(marketplace: Marketplace, source: SnapshotSource) -> SourceJobClaim {
    SourceJobClaim::for_test(
        CollectionClaim::for_test(
            "retry-fixture",
            marketplace,
            Utc::now() + Duration::minutes(1),
        ),
        source,
    )
}

#[test]
fn cluster_server_retries_grow_within_the_inventory_window_and_honor_vendor_delay() {
    let mut claim = retry_claim(Marketplace::Ozon, SnapshotSource::ClusterStocks);
    let mut failure = SourceFailure::from("upstream_server_error");
    for (attempt, seconds) in [5, 10, 20, 40, 80].into_iter().enumerate() {
        claim.consecutive_failures = u32::try_from(attempt).unwrap();
        assert_eq!(source_retry_delay(&claim, failure), seconds);
    }
    claim.consecutive_failures = u32::MAX;
    assert_eq!(source_retry_delay(&claim, failure), 80);
    failure.retry_after = Some(600);
    assert_eq!(source_retry_delay(&claim, failure), 600);
    failure.retry_after = Some(u64::MAX);
    assert_eq!(
        source_retry_delay(&claim, failure),
        i32::MAX.cast_unsigned()
    );
}

#[test]
fn short_cluster_retry_excludes_unknown_throttling_other_sources_and_wb() {
    let mut claim = retry_claim(Marketplace::Ozon, SnapshotSource::ClusterStocks);
    for code in [
        "rate_limited",
        "timeout",
        "network_error",
        "local_overloaded",
    ] {
        assert_eq!(source_retry_delay(&claim, SourceFailure::from(code)), 65);
    }
    for source in [
        SnapshotSource::Stocks,
        SnapshotSource::Sales,
        SnapshotSource::Prices,
        SnapshotSource::Advertising,
        SnapshotSource::Finance,
        SnapshotSource::PostingMovement,
    ] {
        claim.source = source;
        assert_eq!(
            source_retry_delay(&claim, SourceFailure::from("upstream_server_error")),
            65
        );
    }
    let mut wb = retry_claim(Marketplace::Wildberries, SnapshotSource::Stocks);
    wb.consecutive_failures = 4;
    assert_eq!(
        source_retry_delay(&wb, SourceFailure::from("upstream_server_error")),
        900
    );
}

#[test]
fn known_cluster_cooldowns_keep_the_reported_floor_without_an_extra_minute() {
    let claim = retry_claim(Marketplace::Ozon, SnapshotSource::ClusterStocks);
    for (seconds, expected) in [(1, 5), (60, 60), (600, 600)] {
        let failure = SourceFailure {
            code: "rate_limited",
            retry_after: Some(seconds),
        };
        assert_eq!(source_retry_delay(&claim, failure), expected);
        let stocks = retry_claim(Marketplace::Ozon, SnapshotSource::Stocks);
        assert_eq!(source_retry_delay(&stocks, failure), expected.max(65));
    }
}

#[tokio::test]
async fn persisted_cluster_retries_keep_pages_and_cannot_shorten_departure_gates() {
    let (Ok(admin_url), Ok(collector_url)) = (
        std::env::var("POSITION_REPOSITORY_TEST_ADMIN_URL"),
        std::env::var("REPORT_SNAPSHOT_TEST_COLLECTOR_URL"),
    ) else {
        return;
    };
    let _database = DATABASE.lock().await;
    let mut fixture = Fixture::new(&admin_url, &collector_url).await;
    fixture.config =
        Fixture::config_with_replenishment(&fixture.root, &collector_url, "scheduled", true);
    let target = fixture.config.collection_plan()[0].clone();
    let cutoff = DateTime::from_timestamp_micros(Utc::now().timestamp_micros()).unwrap();
    fixture
        .writer
        .enqueue_replenishment_jobs(
            std::slice::from_ref(&target),
            cutoff,
            cutoff - Duration::days(1),
            cutoff,
        )
        .await
        .unwrap();
    fixture
        .select(&target.account_id, "cluster_stocks", cutoff)
        .await;
    let claim = fixture
        .writer
        .claim_source_job_with_replenishment(std::slice::from_ref(&target), "retry-test", true)
        .await
        .unwrap()
        .unwrap();
    fixture
        .seed(&claim, json!(["retained-page"]), json!([]))
        .await;
    let before: DateTime<Utc> = fixture
        .admin
        .query_one("SELECT clock_timestamp()", &[])
        .await
        .unwrap()
        .get(0);
    complete_quantum(
        &fixture.writer,
        &claim,
        Err(SourceFailure::from("upstream_server_error")),
    )
    .await
    .unwrap();
    let row = fixture.admin.query_one("SELECT next_attempt_at,first_observed_at,deadline_at,completed_pages FROM daily_reporting.source_collection_jobs WHERE account_id=$1 AND source='cluster_stocks' AND cutoff_at=$2", &[&target.account_id,&cutoff]).await.unwrap();
    let next: DateTime<Utc> = row.get(0);
    let observed: DateTime<Utc> = row.get(1);
    let deadline: DateTime<Utc> = row.get(2);
    assert!(next >= before + Duration::seconds(5) && next < before + Duration::seconds(20));
    assert_eq!(row.get::<_, i32>(3), 1);
    assert_eq!(
        fixture.state(&claim).await,
        ("ready".into(), Some("upstream_server_error".into()), 1)
    );

    fixture
        .select(&target.account_id, "cluster_stocks", cutoff)
        .await;
    let claim = fixture
        .writer
        .claim_source_job_with_replenishment(std::slice::from_ref(&target), "retry-test", true)
        .await
        .unwrap()
        .unwrap();
    fixture.admin.execute("UPDATE daily_reporting.source_collection_departures SET next_allowed_at=clock_timestamp()+interval '120 seconds' WHERE account_id=$1 AND source='cluster_stocks'", &[&target.account_id]).await.unwrap();
    complete_quantum(
        &fixture.writer,
        &claim,
        Err(SourceFailure {
            code: "rate_limited",
            retry_after: Some(70),
        }),
    )
    .await
    .unwrap();
    let row = fixture.admin.query_one("SELECT extract(epoch from next_attempt_at-clock_timestamp())::float8,first_observed_at,deadline_at,completed_pages FROM daily_reporting.source_collection_jobs WHERE account_id=$1 AND source='cluster_stocks' AND cutoff_at=$2", &[&target.account_id,&cutoff]).await.unwrap();
    assert!(row.get::<_, f64>(0) > 100.0);
    assert_eq!(row.get::<_, DateTime<Utc>>(1), observed);
    assert_eq!(row.get::<_, DateTime<Utc>>(2), deadline);
    assert_eq!(row.get::<_, i32>(3), 1);
}
