use super::super::postgres::collection_status_item;
use super::*;

#[tokio::test]
async fn absent_configuration_is_the_explicit_disabled_mode() {
    let reader = ReportingReader::connect_optional(None).await.unwrap();
    assert!(!reader.is_enabled());
    assert_eq!(reader.probe().await, Ok(()));
    assert_eq!(
        format!("{reader:?}"),
        "ReportingReader { enabled: false, .. }"
    );
}

/// The reader is the MCP surface a manager queries directly, so a database
/// that disappears mid-session must surface as `Unavailable` on every tool
/// rather than as an empty result set that reads like "there is no data".
/// Aborting the connection task reproduces a severed socket or a backend
/// restart while the client handle is still alive.
#[tokio::test]
async fn every_read_reports_unavailable_when_the_database_is_gone() {
    verify_every_read_reports_unavailable_when_the_database_is_gone(None).await;
    verify_every_read_reports_unavailable_when_the_database_is_gone(
        std::env::var("POSITION_REPOSITORY_TEST_READER_URL").ok(),
    )
    .await;
}

async fn verify_every_read_reports_unavailable_when_the_database_is_gone(
    reader_url: Option<String>,
) {
    let Some(reader_url) = reader_url else {
        return;
    };
    let (client, connection) = Config::from_str(&reader_url)
        .unwrap()
        .connect(tokio_postgres::NoTls)
        .await
        .unwrap();
    let connection_task = tokio::spawn(connection);
    let repository = PostgresReportingRepository::from_client(client);
    // Prove the repository is genuinely healthy first, so the assertions
    // below cannot pass because the fixture was broken all along.
    repository.verify_runtime_contract().await.unwrap();
    assert_eq!(repository.probe().await, Ok(()));

    connection_task.abort();
    let _ = connection_task.await;

    let account = account();
    assert_eq!(
        repository.verify_runtime_contract().await,
        Err(ReportingReadError::Unavailable)
    );
    assert_eq!(
        repository.probe().await,
        Err(ReportingReadError::Unavailable)
    );
    assert_eq!(
        repository.collection_status(&account, 10).await.err(),
        Some(ReportingReadError::Unavailable)
    );
    assert_eq!(
        repository.data_completeness(&account, None).await.err(),
        Some(ReportingReadError::Unavailable)
    );
    assert_eq!(
        repository
            .metrics_history(&account, None, None, 10)
            .await
            .err(),
        Some(ReportingReadError::Unavailable)
    );
    let date = NaiveDate::from_ymd_opt(2026, 8, 20).unwrap();
    assert_eq!(
        repository
            .sales_analytics_impl(
                &account,
                SalesAnalyticsQuery {
                    date_from: date,
                    date_to: date,
                    group_by: SalesAnalyticsGroup::Day,
                    sort_by: SalesAnalyticsSort::Dimension,
                    direction: SalesAnalyticsDirection::Asc,
                    limit: 10,
                    offset: 0,
                },
            )
            .await
            .err(),
        Some(ReportingReadError::Unavailable)
    );
    assert_eq!(
        repository.manager_actions(&account, None).await.err(),
        Some(ReportingReadError::Unavailable)
    );
    assert_eq!(
        repository.ready_reports(10).await.err(),
        Some(ReportingReadError::Unavailable)
    );
}

#[tokio::test]
async fn postgres_row_decoders_propagate_published_contract_failures() {
    verify_postgres_row_decoders_propagate_published_contract_failures(None).await;
    verify_postgres_row_decoders_propagate_published_contract_failures(
        std::env::var("POSITION_REPOSITORY_TEST_READER_URL").ok(),
    )
    .await;
}

async fn verify_postgres_row_decoders_propagate_published_contract_failures(
    reader_url: Option<String>,
) {
    let Some(reader_url) = reader_url else {
        return;
    };
    let (client, connection) = Config::from_str(&reader_url)
        .unwrap()
        .connect(tokio_postgres::NoTls)
        .await
        .unwrap();
    let connection_task = tokio::spawn(connection);
    let account = account();

    let invalid_lifecycle = client
        .query_one(
            "SELECT 1::bigint, 'store_1'::text, 'ozon'::text, 'sales'::text, \
                    '2026-08-20 03:00:00Z'::timestamptz, \
                    '2026-08-20 02:30:00Z'::timestamptz, \
                    'succeeded'::text, true, 1::integer, 'collector-1'::text, \
                    '2026-08-20 02:58:00Z'::timestamptz, NULL::timestamptz, \
                    NULL::text, NULL::smallint, NULL::timestamptz, \
                    NULL::timestamptz, NULL::text, NULL::integer",
            &[],
        )
        .await
        .unwrap();
    assert_eq!(
        collection_status_item(&invalid_lifecycle, &account),
        Err(ReportingReadError::InvalidPublishedData)
    );

    let invalid_checkpoint = client
        .query_one(
            "SELECT 2::bigint, 'store_1'::text, 'ozon'::text, 'sales'::text, \
                    '2026-08-20 03:00:00Z'::timestamptz, \
                    '2026-08-20 02:30:00Z'::timestamptz, \
                    'succeeded'::text, true, 1::integer, 'collector-1'::text, \
                    '2026-08-20 02:58:00Z'::timestamptz, \
                    '2026-08-20 02:59:00Z'::timestamptz, NULL::text, \
                    NULL::smallint, '2026-08-20 02:00:00Z'::timestamptz, \
                    NULL::timestamptz, NULL::text, NULL::integer",
            &[],
        )
        .await
        .unwrap();
    assert_eq!(
        collection_status_item(&invalid_checkpoint, &account),
        Err(ReportingReadError::InvalidPublishedData)
    );

    let invalid_report_schedule = client
        .query_one(
            "SELECT 1::bigint, 'manager_1'::text, 1::integer, \
                    '2026-08-20'::date, 'morning'::text, \
                    '2026-08-20 03:01:00Z'::timestamptz, \
                    '2026-08-20 09:00:00Z'::timestamptz, 'ready'::text, \
                    false, '2026-08-20 03:00:00Z'::timestamptz, \
                    '2026-08-20 03:02:00Z'::timestamptz, NULL::timestamptz",
            &[],
        )
        .await
        .unwrap();
    assert_eq!(
        ready_report_item(&invalid_report_schedule),
        Err(ReportingReadError::InvalidPublishedData)
    );
    let day_row = client
        .query_one(
            "SELECT '2026-08-20'::date, NULL::bigint, '1'::text, '2'::text",
            &[],
        )
        .await
        .unwrap();
    assert!(sales_analytics_row(&day_row, SalesAnalyticsGroup::Day).is_ok());
    let sku_row = client
        .query_one("SELECT NULL::date, 1001::bigint, '1'::text, '2'::text", &[])
        .await
        .unwrap();
    assert!(sales_analytics_row(&sku_row, SalesAnalyticsGroup::Sku).is_ok());
    let invalid_dimensions = client
        .query_one(
            "SELECT '2026-08-20'::date, 1001::bigint, '1'::text, '2'::text",
            &[],
        )
        .await
        .unwrap();
    assert_eq!(
        sales_analytics_row(&invalid_dimensions, SalesAnalyticsGroup::Day),
        Err(ReportingReadError::InvalidPublishedData)
    );
    drop(client);
    connection_task
        .await
        .expect("reader connection task must join")
        .expect("reader connection must close cleanly");
}
