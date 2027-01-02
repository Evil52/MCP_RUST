//! Exercise the public quota and meter boundary against real transaction failures.

use super::*;
use crate::test_support::Ledger;
use tokio_postgres::{Client, NoTls};

const INTERVAL: Duration = Duration::from_secs(60);

async fn fixture() -> (Client, SharedQuota) {
    let admin = std::env::var("POSITION_REPOSITORY_TEST_ADMIN_URL").unwrap();
    let url = std::env::var("POSITION_REPOSITORY_TEST_COLLECTOR_URL").unwrap();
    let (client, connection) = tokio_postgres::connect(&admin, NoTls).await.unwrap();
    drop(tokio::spawn(connection));
    (client, SharedQuota::from_database_url(&url))
}

#[tokio::test]
#[ignore = "requires the isolated reporting PostgreSQL fixture"]
async fn definite_pre_commit_error_reverses_the_charge_once_and_releases_the_writer() {
    let (admin, quota) = fixture().await;
    let ledger = Arc::new(Ledger::default());
    let budget = ledger.budget();
    let key = QuotaKey::ozon_seller("pre-commit-refusal", "api").unwrap();
    // The initial hold and its release are valid. Only try_acquire in the
    // settlement savepoint fails, before a COMMIT can reach the server.
    admin
        .batch_execute(&format!(
            "ALTER TABLE marketplace_quota.departures ADD CONSTRAINT refuse_departure
         CHECK (key <> '{}' OR next_allowed_at = '-infinity') NOT VALID",
            key.as_str()
        ))
        .await
        .unwrap();
    let attempt = quota
        .admit_metered(&[(&key, INTERVAL)], budget.charge("ozon", "a", "/test"))
        .await;
    admin
        .batch_execute("ALTER TABLE marketplace_quota.departures DROP CONSTRAINT refuse_departure")
        .await
        .unwrap();
    assert_eq!(attempt, Err(QuotaError::Unavailable));
    ledger.assert_counts(1, 1);
    let next = QuotaKey::ozon_seller("after-refusal", "api").unwrap();
    assert_eq!(
        quota
            .admit_metered(&[(&next, INTERVAL)], budget.charge("ozon", "a", "/test"))
            .await,
        Ok(true)
    );
    ledger.assert_counts(2, 1);
}

async fn blocked_by_fixture(admin: &Client, query: &str) {
    timeout(Duration::from_secs(4), async {
        loop {
            let waiting: bool = admin
                .query_one(
                    "SELECT EXISTS(SELECT FROM pg_stat_activity
                 WHERE application_name = 'marketplace-quota' AND query LIKE $1
                   AND pg_backend_pid() = ANY(pg_blocking_pids(pid)))",
                    &[&query],
                )
                .await
                .unwrap()
                .get(0);
            if waiting {
                break;
            }
            // Refresh the activity snapshot even when the fixture holds a row lock.
            admin
                .batch_execute("SELECT pg_stat_clear_snapshot()")
                .await
                .unwrap();
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("settlement did not reach the fixture lock");
}

#[tokio::test]
#[ignore = "requires the isolated reporting PostgreSQL fixture"]
async fn cancelling_during_release_keeps_the_charge_and_the_connection_recovers() {
    let (admin, quota) = fixture().await;
    let (ledger, resume) = Ledger::paused();
    let budget = ledger.budget();
    let key = QuotaKey::ozon_seller("cancel-release", "api").unwrap();
    let slots = [(&key, INTERVAL)];
    let mut attempt = Box::pin(quota.admit_metered(&slots, budget.charge("ozon", "a", "/test")));
    tokio::select! {
        () = ledger.recorded() => {}
        _ = &mut attempt => panic!("unexpected admission before persistence"),
    }
    admin.batch_execute("BEGIN").await.unwrap();
    admin
        .query_one(
            "SELECT FROM marketplace_quota.departures WHERE key = $1 FOR UPDATE",
            &[&key.as_str()],
        )
        .await
        .unwrap();
    resume.send(()).unwrap();
    tokio::select! {
        () = blocked_by_fixture(&admin, "%release_hold%") => {}
        _ = &mut attempt => panic!("settlement bypassed a locked row"),
    }
    drop(attempt);
    admin.batch_execute("ROLLBACK").await.unwrap();
    ledger.assert_counts(1, 0);
    // The metered hold may remain, but cancellation cannot publish a departure.
    quota.admit(&key, INTERVAL).await.unwrap();
    let next = QuotaKey::ozon_seller("after-cancel-release", "api").unwrap();
    assert_eq!(
        quota
            .admit_metered(&[(&next, INTERVAL)], budget.charge("ozon", "a", "/test"))
            .await,
        Ok(true)
    );
    ledger.assert_counts(2, 0);
}

#[tokio::test]
#[ignore = "requires the isolated reporting PostgreSQL fixture"]
async fn lost_commit_acknowledgement_retains_the_charge_and_no_dispatch_permit() {
    use tokio::{
        io::copy_bidirectional,
        net::{TcpListener, TcpStream},
        sync::oneshot,
    };
    let (admin, observer) = fixture().await;
    let key = QuotaKey::ozon_seller("commit-unconfirmed", "api").unwrap();
    // Stall the outer COMMIT, after the savepoint and all departure writes.
    admin
        .batch_execute(&format!(
            "CREATE FUNCTION marketplace_quota.wait_for_test_commit() RETURNS trigger
         LANGUAGE plpgsql AS $$ BEGIN
           PERFORM pg_advisory_xact_lock(601722);
           RETURN NEW;
         END $$;
         CREATE CONSTRAINT TRIGGER wait_for_test_commit
           AFTER UPDATE ON marketplace_quota.departures DEFERRABLE INITIALLY DEFERRED
           FOR EACH ROW WHEN (NEW.key = '{}' AND NEW.next_allowed_at > OLD.next_allowed_at)
           EXECUTE FUNCTION marketplace_quota.wait_for_test_commit();
         SELECT pg_advisory_lock(601722);",
            key.as_str()
        ))
        .await
        .unwrap();

    // A loopback link drops only the acknowledgement. It keeps the database
    // side open until PostgreSQL has completed the transaction.
    let url = std::env::var("POSITION_REPOSITORY_TEST_COLLECTOR_URL").unwrap();
    let port = Config::from_str(&url).unwrap().get_ports()[0];
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let (disconnect, disconnected) = oneshot::channel();
    let local_address = format!("127.0.0.1:{port}");
    assert!(url.contains(&local_address));
    let quota = SharedQuota::from_database_url(
        &url.replace(&local_address, &listener.local_addr().unwrap().to_string()),
    );
    let link = tokio::spawn(async move {
        let (mut client, _) = listener.accept().await.unwrap();
        let mut db = TcpStream::connect(local_address).await.unwrap();
        tokio::select! {
            _ = copy_bidirectional(&mut client, &mut db) => panic!("fixture disconnected prematurely"),
            result = disconnected => result.unwrap(),
        }
        drop(client);
        db.readable().await.unwrap();
    });
    let ledger = Arc::new(Ledger::default());
    let budget = ledger.budget();
    let slots = [(&key, INTERVAL)];
    let mut attempt = Box::pin(quota.admit_metered(&slots, budget.charge("ozon", "a", "/test")));
    tokio::select! {
        () = blocked_by_fixture(&admin, "COMMIT%") => {}
        _ = &mut attempt => panic!("departure did not await COMMIT"),
    }
    disconnect.send(()).unwrap();
    let result = attempt.await;
    admin
        .batch_execute("SELECT pg_advisory_unlock(601722)")
        .await
        .unwrap();
    timeout(OPERATION_TIMEOUT, link).await.unwrap().unwrap();
    admin
        .batch_execute("DROP FUNCTION marketplace_quota.wait_for_test_commit() CASCADE")
        .await
        .unwrap();
    assert_eq!(result, Err(QuotaError::Unavailable));
    ledger.assert_counts(1, 0);
    assert!(matches!(
        observer.admit(&key, INTERVAL).await,
        Err(QuotaError::Limited { .. })
    ));
    let next = QuotaKey::ozon_seller("after-unconfirmed", "api").unwrap();
    assert_eq!(
        observer
            .admit_metered(&[(&next, INTERVAL)], budget.charge("ozon", "a", "/test"))
            .await,
        Ok(true)
    );
    ledger.assert_counts(2, 0);
}

#[tokio::test]
#[ignore = "requires the isolated reporting PostgreSQL fixture"]
async fn probe_never_shortens_another_departure_or_bypasses_the_role_contract() {
    let (_, quota) = fixture().await;
    let ledger = Arc::new(Ledger::default());
    let budget = ledger.budget();
    let charge = || budget.charge("wb", "account", "/test");
    let provisional = Duration::from_hours(12);
    let first = QuotaKey::wb(
        &wb_token("22f98606-8c82-4257-a850-912a30988299", "first"),
        "finance",
    )
    .unwrap();
    let second = QuotaKey::wb(
        &wb_token("aa648c01-4f3e-4461-a4c5-929413e0a93a", "second"),
        "finance",
    )
    .unwrap();
    let (receipt, ticket) = quota
        .prepare_probe(&first, "initial", provisional, INTERVAL, charge())
        .await
        .unwrap()
        .unwrap();
    drop(receipt);
    let url = std::env::var("REPORT_REFRESH_TEST_REQUESTER_URL").unwrap();
    let ordinary = SharedQuota::from_database_url(&url);
    ordinary.preflight().await.unwrap();
    let (receipt, ordinary_ticket) = ordinary
        .prepare_probe(&second, "unverified", provisional, INTERVAL, charge())
        .await
        .unwrap()
        .unwrap();
    drop(receipt);
    assert!(ordinary_ticket.is_none());
    assert_eq!(
        quota.confirm_probe(&second, ticket.unwrap()).await,
        Err(QuotaError::Unavailable)
    );
    for key in [&first, &second] {
        assert!(matches!(
            quota.admit(key, INTERVAL).await,
            Err(QuotaError::Limited { retry_after }) if retry_after > Duration::from_hours(11)
        ));
    }
    ledger.assert_counts(2, 0);
}
