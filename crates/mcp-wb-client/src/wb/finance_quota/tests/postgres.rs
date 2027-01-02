use super::*;
use chrono::NaiveDate;
use mcp_transport::marketplace_quota::SharedQuota;
use mcp_transport::test_support::Ledger;
use std::sync::Arc;

fn credentials(seller: u32, revision: u32) -> String {
    credential_with_scope(seller, revision, (1 << 30) | (1 << 13))
}

fn credential_with_scope(seller: u32, revision: u32, scope: u64) -> String {
    encode(
        &Header::default(),
        &json!({
            "acc":3, "s": scope,
            "exp":4_102_444_800_i64,
            "t":false, "for":"self",
            "sid":format!("{seller:08x}-0123-4123-a123-123456789abc"),
            "revision":revision
        }),
        &EncodingKey::from_secret(b"synthetic-test-secret"),
    )
    .unwrap()
}

fn database() -> SharedQuota {
    let url = std::env::var("REPORT_SNAPSHOT_TEST_COLLECTOR_URL").unwrap();
    SharedQuota::from_database_url(&url)
}

fn date() -> NaiveDate {
    NaiveDate::from_ymd_opt(2026, 1, 1).unwrap()
}

#[tokio::test]
#[ignore = "requires the isolated reporting PostgreSQL fixture"]
async fn second_page_after_restart_observes_one_minute_after_each_personal_success() {
    const CHILD: &str = "MCP_TEST_WB_PROBE_STATUS";
    const TEST: &str = "wb::finance_quota::tests::postgres::second_page_after_restart_observes_one_minute_after_each_personal_success";
    if let Ok(status) = std::env::var(CHILD) {
        let key = credentials(status.parse().unwrap(), 1);
        let restarted = client("http://127.0.0.1:1", &key).with_shared_quota(database());
        let error = restarted
            .financial_report_page("account", date(), date(), 1, 7)
            .await
            .unwrap_err();
        let WbError::LocalRateLimited { retry_after } = error else {
            panic!("expected shared quota cooldown");
        };
        assert!(
            (Duration::from_secs(50)..=PERSONAL_INTERVAL).contains(&retry_after),
            "{retry_after:?}"
        );
        return;
    }
    for (status, body) in [(200, r#"[{"rrdId":7}]"#), (204, "")] {
        let (base, requests) = mock_http(vec![(status, body.to_owned())]);
        let key = credentials(u32::from(status), 1);
        let first = client(&base, &key).with_shared_quota(database());
        let page = first
            .financial_report_page("account", date(), date(), 1, 0)
            .await
            .unwrap();
        assert_eq!(page.is_some(), status == 200);
        assert!(requests.recv().unwrap().contains("\"rrdId\":0"));
        drop(first);

        let child = std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact", TEST, "--ignored", "--test-threads=1"])
            .env(CHILD, status.to_string())
            .output()
            .unwrap();
        let report = String::from_utf8_lossy(&child.stdout);
        assert!(
            child.status.success() && report.contains("1 passed"),
            "{report}"
        );
        assert!(requests.try_recv().is_err());
    }
}

fn finance_response(status: u16, retry_after: u64) -> (String, std::thread::JoinHandle<()>) {
    use std::{io::Write, net::TcpListener};
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let server = std::thread::spawn(move || {
        let (mut stream, _) = listener.accept().unwrap();
        let _request = crate::test_support::read_request(&stream);
        write!(stream, "HTTP/1.1 {status} Fixture\r\nRetry-After: {retry_after}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n").unwrap();
    });
    (base, server)
}

#[tokio::test]
#[ignore = "requires the isolated reporting PostgreSQL fixture"]
async fn successful_probe_keeps_longer_retry_after_across_rotation_and_rechecks_access() {
    let (base, server) = finance_response(204, 7200);
    let first = client(&base, &credentials(303, 1)).with_shared_quota(database());
    assert!(
        first
            .financial_report_page("account", date(), date(), 1, 0)
            .await
            .unwrap()
            .is_none()
    );
    server.join().unwrap();
    let revoked =
        client(&base, &credential_with_scope(303, 2, 1 << 30)).with_shared_quota(database());
    assert!(matches!(
        revoked
            .financial_report_page("account", date(), date(), 1, 7)
            .await,
        Err(WbError::InvalidArguments {
            field: "wb_category"
        })
    ));
    let rotated = client(&base, &credentials(303, 3)).with_shared_quota(database());
    for candidate in [&rotated, &first] {
        let error = candidate
            .financial_report_page("alias", date(), date(), 1, 7)
            .await
            .unwrap_err();
        let WbError::LocalRateLimited { retry_after } = error else {
            panic!("expected shared provider cooldown");
        };
        assert!(
            (Duration::from_secs(7190)..=Duration::from_hours(2)).contains(&retry_after),
            "{retry_after:?}"
        );
    }
    assert_eq!(
        rotated
            .financial_report_min_interval("account")
            .await
            .unwrap(),
        Duration::from_hours(12)
    );
}

#[tokio::test]
#[ignore = "requires the isolated reporting PostgreSQL fixture"]
async fn independent_writers_and_unmetered_departure_send_once_and_refund_once() {
    let (base, requests) = mock_http(vec![(204, String::new())]);
    let key = credentials(304, 1);
    let (slow, resume) = Ledger::paused();
    let competing = Arc::new(Ledger::default());
    let quota = database();
    let budget = slow.budget();
    let first = client(&base, &key)
        .with_shared_quota(quota.clone())
        .with_budget(budget.clone());
    let second = client(&base, &key)
        .with_shared_quota(database())
        .with_budget(competing.budget());
    let unmetered = client(&base, &key).with_shared_quota(database());
    let mut attempt = Box::pin(first.financial_report_page("account", date(), date(), 1, 0));
    tokio::select! {
        () = slow.recorded() => {}
        _ = &mut attempt => panic!("departure completed while the ledger was blocked"),
    }
    // Both readiness paths stay usable while the first writer is stalled.
    quota.preflight().await.unwrap();
    assert!(budget.preflight().await);
    assert!(matches!(
        second
            .financial_report_page("alias", date(), date(), 1, 7)
            .await,
        Err(WbError::LocalRateLimited { .. })
    ));
    competing.assert_counts(0, 0);
    assert!(
        unmetered
            .financial_report_page("account", date(), date(), 1, 42)
            .await
            .unwrap()
            .is_none()
    );
    resume.send(()).unwrap();
    assert!(matches!(
        attempt.await,
        Err(WbError::LocalRateLimited { .. })
    ));
    slow.assert_counts(1, 1);
    competing.assert_counts(0, 0);
    assert!(requests.recv().unwrap().contains("\"rrdId\":42"));
    assert!(requests.try_recv().is_err());
}

#[tokio::test]
#[ignore = "requires the isolated reporting PostgreSQL fixture"]
async fn finance_never_turns_a_two_day_retry_after_into_a_one_day_departure() {
    for status in [204, 429] {
        let (base, server) = finance_response(status, 172_800);
        let key = credentials(1000 + u32::from(status), 1);
        let first = client(&base, &key).with_shared_quota(database());
        let response = first
            .financial_report_page("account", date(), date(), 1, 0)
            .await;
        assert_eq!(response.is_ok(), status == 204);
        server.join().unwrap();
        let restarted = client(&base, &key).with_shared_quota(database());
        for reader in [&restarted, &first] {
            let error = reader
                .financial_report_page("account", date(), date(), 1, 7)
                .await
                .unwrap_err();
            let WbError::LocalRateLimited { retry_after } = error else {
                panic!("expected provider cooldown");
            };
            assert!(
                (Duration::from_secs(172_790)..=Duration::from_hours(48)).contains(&retry_after),
                "{retry_after:?}"
            );
        }
    }
}

#[tokio::test]
#[ignore = "requires the isolated reporting PostgreSQL fixture"]
async fn outlier_finance_delay_blocks_both_gates_without_overflowing_the_clock() {
    let (base, server) = finance_response(204, u64::MAX);
    let key = credentials(1305, 1);
    let first = client(&base, &key).with_shared_quota(database());
    assert!(
        first
            .financial_report_page("account", date(), date(), 1, 0)
            .await
            .unwrap()
            .is_none()
    );
    server.join().unwrap();
    // PostgreSQL infinity reports a bounded recheck, never permission to send.
    let restarted = client(&base, &key).with_shared_quota(database());
    for candidate in [&first, &restarted] {
        assert!(matches!(
            candidate.financial_report_page("alias", date(), date(), 1, 7).await,
            Err(WbError::LocalRateLimited { retry_after }) if retry_after == Duration::from_hours(24)
        ));
    }
}

#[tokio::test]
#[ignore = "requires the isolated reporting PostgreSQL fixture"]
async fn an_unsuccessful_or_malformed_probe_keeps_the_shared_twelve_hour_reservation() {
    for (status, body) in [(403, "{}"), (202, "[]"), (200, "[")] {
        let (base, requests) = mock_http(vec![(status, body.to_owned())]);
        let key = credentials(2000 + u32::from(status), 1);
        let first = client(&base, &key).with_shared_quota(database());
        assert!(
            first
                .financial_report_page("account", date(), date(), 1, 0)
                .await
                .is_err()
        );
        assert!(requests.recv().is_ok());
        drop(first);
        let restarted = client(&base, &key).with_shared_quota(database());
        assert!(matches!(
            restarted.financial_report_page("alias", date(), date(), 1, 0).await,
            Err(WbError::LocalRateLimited { retry_after })
                if (Duration::from_secs(43190)..=Duration::from_hours(12)).contains(&retry_after)
        ));
        assert!(requests.try_recv().is_err());
    }
}
