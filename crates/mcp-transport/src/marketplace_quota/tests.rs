use super::*;

fn wb_token(sid: &str, signature: &str) -> String {
    let payload =
        URL_SAFE_NO_PAD.encode(serde_json::to_vec(&serde_json::json!({"sid": sid})).unwrap());
    format!("header.{payload}.{signature}")
}

#[test]
fn vendor_bucket_and_identity_are_separate_and_opaque() {
    let seller = QuotaKey::ozon_seller("123", "api").unwrap();
    assert_eq!(seller, QuotaKey::ozon_seller("123", "api").unwrap());
    assert_ne!(seller, QuotaKey::ozon_performance("123", "api").unwrap());
    assert_ne!(seller, QuotaKey::ozon_seller("124", "api").unwrap());
    assert_ne!(seller, QuotaKey::ozon_seller("123", "analytics").unwrap());
    assert_eq!(seller.0.len(), 64);
    assert_eq!(format!("{seller:?}"), "QuotaKey(<opaque>)");
    for (identity, bucket) in [
        ("", "api"),
        ("123", ""),
        ("123", "bad/path"),
        (" 123", "api"),
    ] {
        assert_eq!(
            QuotaKey::ozon_seller(identity, bucket),
            Err(QuotaError::InvalidIdentity)
        );
    }
}

#[test]
fn token_rotation_and_different_tokens_share_seller_quota() {
    let sid = "11111111-1111-4111-8111-111111111111";
    let first = QuotaKey::wb(&wb_token(sid, "signature1"), "analytics").unwrap();
    let rotated = QuotaKey::wb(&wb_token(sid, "signature2"), "analytics").unwrap();
    assert_eq!(first, rotated);
    assert_eq!(
        QuotaKey::wb_service("not-a-service-id", "analytics"),
        Err(QuotaError::InvalidIdentity)
    );
    assert_ne!(
        first,
        QuotaKey::wb(
            &wb_token("22222222-2222-4222-8222-222222222222", "signature"),
            "analytics"
        )
        .unwrap()
    );
    for token in [
        "opaque".to_owned(),
        "a.b.c.d".to_owned(),
        "a.invalid!.c".to_owned(),
        wb_token("not-a-sid", "sig"),
        wb_token("00000000-0000-0000-0000-000000000000", "sig"),
        wb_token(sid, ""),
        wb_token(sid, &"s".repeat(16_384)),
    ] {
        assert_eq!(
            QuotaKey::wb(&token, "analytics"),
            Err(QuotaError::InvalidIdentity)
        );
    }
}

#[tokio::test]
async fn only_absent_optional_configuration_can_disable_coordination() {
    use std::env::VarError::NotPresent;
    let disabled = SharedQuota::from_settings(Err(NotPresent), &Err(NotPresent));
    assert!(!disabled.is_enabled());
    assert!(disabled.preflight().await.is_ok());
    let key = QuotaKey::ozon_seller("123", "api").unwrap();
    assert!(disabled.admit(&key, Duration::ZERO).await.is_ok());
    assert!(disabled.defer(&key, Duration::ZERO).await.is_ok());
    for gate in [
        SharedQuota::from_settings(Err(NotPresent), &Ok("true".into())),
        SharedQuota::from_settings(Err(NotPresent), &Ok("invalid".into())),
        SharedQuota::from_database_url(""),
        SharedQuota::from_database_url("postgresql://position_admin:secret@localhost/db"),
        SharedQuota::from_database_url("postgresql://position_reader:secret@localhost/db"),
    ] {
        assert!(gate.is_enabled());
        assert_eq!(gate.preflight().await, Err(QuotaError::Unavailable));
        assert_eq!(
            gate.admit(&key, Duration::from_secs(1)).await,
            Err(QuotaError::Unavailable)
        );
        assert_eq!(
            gate.defer(&key, Duration::from_secs(1)).await,
            Err(QuotaError::Unavailable)
        );
        assert!(!format!("{gate:?}").contains("secret"));
    }
}

#[test]
fn invalid_wait_cannot_be_confused_with_an_available_slot() {
    assert_eq!(check_wait(-1), Err(QuotaError::Unavailable));
    assert_eq!(check_wait(0), Ok(()));
    assert_eq!(
        check_wait(1),
        Err(QuotaError::Limited {
            retry_after: Duration::from_millis(1)
        })
    );
}

#[test]
fn delays_round_up_and_reject_unbounded_or_zero_values() {
    assert_eq!(bounded_millis(Duration::from_nanos(1)), Ok(1));
    assert_eq!(bounded_millis(Duration::from_micros(1001)), Ok(2));
    assert_eq!(bounded_millis(Duration::from_hours(24)), Ok(86_400_000));
    assert_eq!(bounded_millis(Duration::ZERO), Err(QuotaError::Unavailable));
    assert_eq!(bounded_millis(Duration::MAX), Err(QuotaError::Unavailable));
}

#[test]
fn cooldowns_round_up_and_cap_untrusted_vendor_delays_at_one_day() {
    assert_eq!(cooldown_millis(Duration::ZERO), 1);
    assert_eq!(cooldown_millis(Duration::from_micros(1001)), 2);
    assert_eq!(cooldown_millis(Duration::from_hours(2)), 7_200_000);
    assert_eq!(cooldown_millis(Duration::from_hours(24)), 86_400_000);
    assert_eq!(cooldown_millis(Duration::from_hours(48)), 86_400_000);
    assert_eq!(cooldown_millis(Duration::MAX), 86_400_000);
    assert!(QuotaKey::ozon_performance("123-456@advertising.performance.ozon.ru", "api").is_ok());
}

#[tokio::test]
async fn capped_cooldowns_are_counted_before_reaching_the_database() {
    let before = CAPPED_COOLDOWNS.load(Ordering::Relaxed);
    let unreachable =
        SharedQuota::from_database_url("postgresql://report_collector:secret@127.0.0.1:1/db");
    let key = QuotaKey::ozon_seller("123", "api").unwrap();
    assert_eq!(
        unreachable.defer(&key, Duration::from_hours(48)).await,
        Err(QuotaError::Unavailable)
    );
    assert!(CAPPED_COOLDOWNS.load(Ordering::Relaxed) > before);
    let metrics = prometheus_metrics();
    assert!(metrics.contains("# TYPE mcp_marketplace_quota_capped_cooldowns_total counter\n"));
    let value = metrics
        .lines()
        .find_map(|line| line.strip_prefix("mcp_marketplace_quota_capped_cooldowns_total "))
        .expect("the counter is always exported");
    assert!(value.parse::<u64>().unwrap() > before);
}

mod metered {
    use super::*;
    use crate::meter::{Admission, Budget};

    #[derive(Default)]
    struct Counter(AtomicU64);

    impl Admission for Counter {
        fn admit(&self, _: &str, _: &str, _: &str) -> bool {
            self.0.fetch_add(1, Ordering::Relaxed);
            true
        }
    }

    fn database() -> SharedQuota {
        let url = std::env::var("POSITION_REPOSITORY_TEST_COLLECTOR_URL").unwrap();
        SharedQuota::from_database_url(&url)
    }

    const LONG: Duration = Duration::from_secs(60);

    async fn session(quota: &SharedQuota) -> &SupervisedClient {
        quota
            .database()
            .expect("valid configuration")
            .expect("database enabled")
            .connection()
            .await
            .expect("test session")
    }

    #[tokio::test]
    #[ignore = "requires the isolated reporting PostgreSQL fixture"]
    async fn busy_quota_session_times_out_before_charging_and_recovers() {
        let quota = database();
        let key = QuotaKey::ozon_seller("busy-session", "api").expect("valid identity");
        let counter = Arc::new(Counter::default());
        let budget = Budget::new(Arc::clone(&counter) as Arc<dyn Admission>);
        let slots = [(&key, LONG)];
        let charge = || budget.charge("ozon", "a", "/test");
        let held = session(&quota)
            .await
            .acquire()
            .await
            .expect("exclusive session");
        // Freeze time only after real PostgreSQL I/O has completed.
        tokio::time::pause();
        let start = Instant::now();
        let (probe, admit, defer, metered) = tokio::join!(
            quota.preflight(),
            quota.admit(&key, LONG),
            quota.defer(&key, LONG),
            quota.admit_metered(&slots, charge())
        );
        drop(held);
        assert!(start.elapsed() >= OPERATION_TIMEOUT);
        tokio::time::resume();
        for result in [probe, admit, defer] {
            assert_eq!(result, Err(QuotaError::Unavailable));
        }
        assert_eq!(metered, Err(QuotaError::Unavailable));
        assert_eq!(counter.0.load(Ordering::Relaxed), 0);
        assert_eq!(quota.admit_metered(&slots, charge()).await, Ok(true));
        assert_eq!(counter.0.load(Ordering::Relaxed), 1);
    }

    #[tokio::test]
    #[ignore = "requires the isolated reporting PostgreSQL fixture"]
    async fn read_only_quota_session_cannot_charge_or_publish_a_departure() {
        let quota = database();
        session(&quota)
            .await
            .acquire()
            .await
            .expect("exclusive session")
            .batch_execute("SET default_transaction_read_only = on")
            .await
            .expect("make only this test session read-only");
        let key = QuotaKey::ozon_seller("read-only-session", "api").expect("valid identity");
        let counter = Arc::new(Counter::default());
        let budget = Budget::new(Arc::clone(&counter) as Arc<dyn Admission>);
        assert_eq!(quota.admit(&key, LONG).await, Err(QuotaError::Unavailable));
        assert_eq!(quota.defer(&key, LONG).await, Err(QuotaError::Unavailable));
        assert_eq!(
            quota
                .admit_metered(&[(&key, LONG)], budget.charge("ozon", "a", "/test"))
                .await,
            Err(QuotaError::Unavailable)
        );
        assert_eq!(counter.0.load(Ordering::Relaxed), 0);
        assert_eq!(database().admit(&key, LONG).await, Ok(()));
    }

    #[tokio::test]
    async fn local_policy_still_admits_and_releases_the_writer_without_shared_quota() {
        use std::env::VarError::NotPresent;

        let quota = SharedQuota::from_settings(Err(NotPresent), &Err(NotPresent));
        let counter = Arc::new(Counter::default());
        let budget = Budget::new(Arc::clone(&counter) as Arc<dyn Admission>);
        assert!(budget.preflight().await);
        assert_eq!(counter.0.load(Ordering::Relaxed), 0);
        let charge = || budget.charge("ozon", "private-account", "/test");
        let cancelled = quota
            .prepare_metered(&[], charge())
            .await
            .expect("shared quota is disabled")
            .expect("stateless policy allows the request")
            .cancel_before_send()
            .await;
        assert!(cancelled);
        assert_eq!(
            timeout(OPERATION_TIMEOUT, quota.admit_metered(&[], charge())).await,
            Ok(Ok(true))
        );
        assert_eq!(counter.0.load(Ordering::Relaxed), 2);
    }

    #[tokio::test]
    async fn broken_backend_refuses_before_charging() {
        let counter = Arc::new(Counter::default());
        let budget = Budget::new(Arc::clone(&counter) as Arc<dyn Admission>);
        let key = QuotaKey::ozon_seller("backend-failure", "api").unwrap();
        let quota = SharedQuota::from_database_url("invalid");
        assert_eq!(
            quota
                .admit_metered(&[(&key, LONG)], budget.charge("ozon", "a", "/test"))
                .await,
            Err(QuotaError::Unavailable)
        );
        assert_eq!(counter.0.load(Ordering::Relaxed), 0);
    }

    #[tokio::test]
    #[ignore = "requires the isolated reporting PostgreSQL fixture"]
    async fn independent_workers_charge_only_the_winner_and_roll_back_partial_admission() {
        let a = database();
        let b = database();
        let counter = Arc::new(Counter::default());
        let budget = Budget::new(Arc::clone(&counter) as Arc<dyn Admission>);
        let key = QuotaKey::ozon_seller("metered-worker-race", "api").unwrap();
        let general = [(&key, LONG)];
        let charge = || budget.charge("ozon", "a", "/test");
        let results: [_; 2] = tokio::join!(
            a.admit_metered(&general, charge()),
            b.admit_metered(&general, charge())
        )
        .into();
        assert!(results.contains(&Ok(true)));
        assert!(
            results
                .iter()
                .any(|r| matches!(r, Err(QuotaError::Limited { .. })))
        );
        let specific = QuotaKey::ozon_seller("metered-worker-race", "analytics").unwrap();
        let slots = [(&specific, LONG), (&key, LONG)];
        assert!(matches!(
            a.admit_metered(&slots, charge()).await,
            Err(QuotaError::Limited { .. })
        ));
        b.admit(&specific, LONG).await.unwrap();
        assert_eq!(counter.0.load(Ordering::Relaxed), 1);
        assert_eq!(
            b.admit_metered(&[], charge()).await,
            Err(QuotaError::Unavailable)
        );
        let other = QuotaKey::ozon_seller("metered-independent", "api").unwrap();
        let both = [
            (&other, LONG),
            (
                &QuotaKey::ozon_seller("metered-independent", "analytics").unwrap(),
                LONG,
            ),
        ];
        assert_eq!(b.admit_metered(&both, charge()).await, Ok(true));
        for (used, _) in both {
            assert!(matches!(
                a.admit(used, LONG).await,
                Err(QuotaError::Limited { .. })
            ));
        }
        assert_eq!(counter.0.load(Ordering::Relaxed), 2);
    }

    #[tokio::test]
    #[ignore = "requires the isolated reporting PostgreSQL fixture"]
    async fn cancelled_durable_reservation_is_not_refunded_but_never_publishes_a_departure() {
        use std::sync::mpsc;
        use tokio::sync::Notify;
        struct Pending {
            recorded: Notify,
            release: std::sync::Mutex<mpsc::Receiver<()>>,
            done: Notify,
        }
        impl Admission for Pending {
            fn admit(&self, _: &str, _: &str, _: &str) -> bool {
                self.recorded.notify_one();
                self.release
                    .lock()
                    .unwrap()
                    .recv_timeout(Duration::from_secs(5))
                    .unwrap();
                self.done.notify_one();
                true
            }
        }
        let (send, recv) = mpsc::channel();
        let pending = Arc::new(Pending {
            recorded: Notify::new(),
            release: std::sync::Mutex::new(recv),
            done: Notify::new(),
        });
        let budget = Budget::new(Arc::clone(&pending) as Arc<dyn Admission>);
        let a = database();
        let b = database();
        let key = QuotaKey::ozon_performance("pending-cancellation", "api").unwrap();
        let slots = [(&key, LONG)];
        let mut attempt =
            Box::pin(a.admit_metered(&slots, budget.charge("performance", "a", "/test")));
        tokio::select! {
            ()=pending.recorded.notified()=>{},
            res=&mut attempt=>panic!("reservation ended before release: {res:?}"),
        }
        drop(attempt);
        send.send(()).unwrap();
        timeout(OPERATION_TIMEOUT, pending.done.notified())
            .await
            .unwrap();
        b.admit(&key, LONG).await.unwrap();
        assert!(matches!(
            a.admit(&key, LONG).await,
            Err(QuotaError::Limited { .. })
        ));
    }
}

#[test]
fn wb_quota_key_accepts_json_escaped_sid() {
    use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};

    let header = URL_SAFE_NO_PAD.encode(r#"{"alg":"HS256"}"#);
    let plain = URL_SAFE_NO_PAD.encode(r#"{"sid":"550e8400-e29b-41d4-a716-446655440000"}"#);
    let escaped = URL_SAFE_NO_PAD.encode(r#"{"sid":"550e8400\u002de29b-41d4-a716-446655440000"}"#);
    let plain_token = format!("{header}.{plain}.sig");
    let escaped_token = format!("{header}.{escaped}.sig");

    let expected = QuotaKey::wb(&plain_token, "wb_prices").unwrap();
    let actual = QuotaKey::wb(&escaped_token, "wb_prices").unwrap();
    assert_eq!(actual, expected);

    // Payloads exceeding the 2 KiB stack decode buffer must fall back to heap decoding.
    let pad = "x".repeat(2_100);
    let large_payload = URL_SAFE_NO_PAD.encode(format!(
        r#"{{"sid":"550e8400-e29b-41d4-a716-446655440000","pad":"{pad}"}}"#
    ));
    let large_token = format!("{header}.{large_payload}.sig");
    assert_eq!(QuotaKey::wb(&large_token, "wb_prices").unwrap(), expected);
}

mod postgres;
